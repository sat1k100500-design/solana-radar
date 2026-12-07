const { db, getSettings, addLog } = require('./db');
const { BLACKLIST_MINTS, KNOWN_CEX_WALLETS, CHAIN_META, normalizeChain, normalizeAddress } = require('./config');
const {
  getDexCandidateMints,
  getGeckoPools,
  getGeckoPoolTrades,
  getDexTokensBatch,
  getHeliusWalletSwaps,
  getHeliusWalletFunding,
  getHeliusTopHolders
} = require('./providers');

const WSOL_MINT = 'So11111111111111111111111111111111111111112';

/**
 * Filter MEV/Wash trades from a pool's recent trades list.
 * Any wallet doing both buy & sell within <= 5 blocks, or > 25 swaps in a single 300-trade window, is treated as bot/wash.
 */
function analyzePoolTrades(rawTrades) {
  const byWallet = new Map();
  for (const t of rawTrades) {
    if (!byWallet.has(t.wallet)) byWallet.set(t.wallet, []);
    byWallet.get(t.wallet).push(t);
  }

  const washWallets = new Set();
  const hftWallets = new Set();

  for (const [wallet, list] of byWallet.entries()) {
    if (list.length >= 25) {
      hftWallets.add(wallet);
      washWallets.add(wallet);
      continue;
    }
    const buys = list.filter((x) => x.kind === 'buy');
    const sells = list.filter((x) => x.kind === 'sell');
    if (buys.length && sells.length) {
      let isWash = false;
      for (const b of buys) {
        for (const s of sells) {
          if (Math.abs(b.blockNumber - s.blockNumber) <= 5) {
            isWash = true;
            break;
          }
        }
        if (isWash) break;
      }
      if (isWash) washWallets.add(wallet);
    }
  }

  let washFilteredCount = 0;
  const organicTrades = [];

  for (const t of rawTrades) {
    if (washWallets.has(t.wallet) || t.volumeUsd < 15) {
      washFilteredCount++;
      continue;
    }
    organicTrades.push(t);
  }

  let buyVolUsd = 0;
  let sellVolUsd = 0;
  const uniqueBuyers = new Set();
  const uniqueSellers = new Set();
  let buyCount = 0;

  for (const t of organicTrades) {
    if (t.kind === 'buy') {
      buyVolUsd += t.volumeUsd;
      uniqueBuyers.add(t.wallet);
      buyCount++;
    } else {
      sellVolUsd += t.volumeUsd;
      uniqueSellers.add(t.wallet);
    }
  }

  const totalOrgVol = buyVolUsd + sellVolUsd;
  const cvdPct = totalOrgVol > 0 ? (buyVolUsd / totalOrgVol) * 100 : 50;
  const avgBuyUsd = buyCount > 0 ? buyVolUsd / buyCount : 0;

  return {
    organicTrades,
    washWallets,
    hftWallets,
    washFilteredCount,
    buyVolUsd,
    sellVolUsd,
    cvdPct: Number(cvdPct.toFixed(1)),
    uniqueBuyers: uniqueBuyers.size,
    uniqueSellers: uniqueSellers.size,
    avgBuyUsd: Number(avgBuyUsd.toFixed(1))
  };
}

/**
 * Persist organic trades (>= $75) into wallet_trades so our local SQLite DB builds a cross-token wallet graph
 * even when no API key is configured.
 */
function recordOrganicTrades(tokenMeta, analyzed, chain = 'solana') {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];
  const { mint, symbol, poolAddress, mcap } = tokenMeta;

  const insertTrade = db.prepare(`
    INSERT OR IGNORE INTO wallet_trades
    (wallet, mint, symbol, pool_address, kind, usd_value, sol_value, price_usd, mcap_at_trade, block_number, tx_hash, ts, chain)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);

  const banBot = db.prepare(`
    INSERT INTO wallets (address, label, role, tier, source, is_banned, ban_reason, created_at, last_seen_at, chain)
    VALUES (?, ?, 'Bot/MEV', 'BANNED', 'auto', 1, ?, ?, ?, ?)
    ON CONFLICT(address) DO UPDATE SET
      is_banned = CASE WHEN wallets.is_manual = 1 THEN wallets.is_banned ELSE 1 END,
      tier = CASE WHEN wallets.is_manual = 1 THEN wallets.tier ELSE 'BANNED' END,
      ban_reason = CASE WHEN wallets.is_manual = 1 THEN wallets.ban_reason ELSE excluded.ban_reason END,
      chain = COALESCE(wallets.chain, excluded.chain)
  `);

  const now = Date.now();
  for (const botAddr of analyzed.hftWallets) {
    const cleanBot = normalizeAddress(botAddr, c);
    banBot.run(cleanBot, `Bot ${cleanBot.slice(0, 6)}..${cleanBot.slice(-4)}`, 'HFT/Volume bot (>=25 swaps/window)', now, now, c);
  }

  let saved = 0;
  for (const t of analyzed.organicTrades) {
    if (t.volumeUsd < 75) continue;
    const cleanWallet = normalizeAddress(t.wallet, c);
    const nativeEst = Number((t.volumeUsd / meta.approxNativeUsd).toFixed(3));
    const res = insertTrade.run(
      cleanWallet,
      normalizeAddress(mint, c),
      symbol || '',
      normalizeAddress(poolAddress || '', c),
      t.kind,
      Number(t.volumeUsd.toFixed(2)),
      nativeEst,
      t.priceUsd || 0,
      mcap || 0,
      t.blockNumber || 0,
      t.txHash || `${cleanWallet}:${t.blockNumber}:${t.kind}:${Math.round(t.volumeUsd)}`,
      t.ts || now,
      c
    );
    if (res.changes > 0) saved++;
  }
  return saved;
}

/**
 * Rebuild wallet scores & tiers from accumulated cross-token trades (keyless discovery),
 * cross-referenced against our own signal_journal 2x+/3x+/RUG outcomes so Tier-S/A
 * reflects proven early winners (not just high-frequency apers).
 * Preserves Helius-audited stats and manual wallets.
 */
function recalculateKeylessWallets(chain = 'solana') {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];
  const cutoff = Date.now() - 14 * 24 * 3600 * 1000;
  const rows = db.prepare(`
    SELECT
      wt.wallet,
      COUNT(DISTINCT wt.mint) AS tokens_hit,
      SUM(CASE WHEN wt.kind = 'buy' THEN wt.usd_value ELSE 0 END) AS total_buy_usd,
      SUM(CASE WHEN wt.kind = 'sell' THEN wt.usd_value ELSE 0 END) AS total_sell_usd,
      SUM(CASE WHEN wt.kind = 'buy' THEN 1 ELSE 0 END) AS buy_cnt,
      SUM(CASE WHEN wt.kind = 'sell' THEN 1 ELSE 0 END) AS sell_cnt,
      AVG(CASE WHEN wt.kind = 'buy' THEN wt.usd_value END) AS avg_buy_usd,
      MAX(wt.ts) AS last_ts,
      (SELECT symbol FROM wallet_trades w2 WHERE w2.wallet = wt.wallet AND COALESCE(w2.chain, 'solana') = ? AND w2.kind = 'buy' ORDER BY w2.ts DESC LIMIT 1) AS last_sym,
      (SELECT mint FROM wallet_trades w2 WHERE w2.wallet = wt.wallet AND COALESCE(w2.chain, 'solana') = ? AND w2.kind = 'buy' ORDER BY w2.ts DESC LIMIT 1) AS last_mint
    FROM wallet_trades wt
    WHERE wt.ts >= ? AND COALESCE(wt.chain, 'solana') = ?
    GROUP BY wt.wallet
    HAVING buy_cnt >= 1 AND total_buy_usd >= 250
    ORDER BY tokens_hit DESC, total_buy_usd DESC
    LIMIT 350
  `).all(c, c, cutoff, c);

  // Load journal outcomes for this chain to score wallets by actual 2x+/3x+/RUG performance
  const journalRows = db.prepare(`
    SELECT mint, entry_mcap, peak_mcap, current_mcap, max_x, max_dd_pct, verdict
    FROM signal_journal
    WHERE COALESCE(chain, 'solana') = ?
  `).all(c);
  const journalByMint = new Map();
  for (const jr of journalRows) {
    const m = normalizeAddress(jr.mint, c);
    const prev = journalByMint.get(m);
    if (!prev || Number(jr.peak_mcap || 0) > Number(prev.peak_mcap || 0)) {
      journalByMint.set(m, jr);
    }
  }

  // Earliest buy per (wallet, mint) so we know at what MCap the wallet entered
  const buyRows = db.prepare(`
    SELECT wallet, mint, MIN(mcap_at_trade) AS min_entry_mcap, SUM(usd_value) AS buy_usd
    FROM wallet_trades
    WHERE ts >= ? AND COALESCE(chain, 'solana') = ? AND kind = 'buy'
    GROUP BY wallet, mint
  `).all(c ? cutoff : cutoff, c);
  const buysByWallet = new Map();
  for (const br of buyRows) {
    if (!buysByWallet.has(br.wallet)) buysByWallet.set(br.wallet, []);
    buysByWallet.get(br.wallet).push(br);
  }

  const upsert = db.prepare(`
    INSERT INTO wallets (
      address, label, role, tier, source, winrate, median_x, avg_bet_sol, tokens_hit,
      total_buy_usd, total_sell_usd, score, last_token_symbol, last_token_mint, last_seen_at, created_at, chain
    ) VALUES (?, ?, ?, ?, 'gecko', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(address) DO UPDATE SET
      tokens_hit = excluded.tokens_hit,
      total_buy_usd = excluded.total_buy_usd,
      total_sell_usd = excluded.total_sell_usd,
      last_token_symbol = COALESCE(excluded.last_token_symbol, wallets.last_token_symbol),
      last_token_mint = COALESCE(excluded.last_token_mint, wallets.last_token_mint),
      last_seen_at = MAX(COALESCE(wallets.last_seen_at, 0), excluded.last_seen_at),
      winrate = CASE WHEN wallets.audited_at IS NULL THEN excluded.winrate ELSE wallets.winrate END,
      median_x = CASE WHEN wallets.audited_at IS NULL THEN excluded.median_x ELSE wallets.median_x END,
      avg_bet_sol = CASE WHEN wallets.audited_at IS NULL THEN excluded.avg_bet_sol ELSE wallets.avg_bet_sol END,
      score = CASE WHEN wallets.audited_at IS NULL THEN excluded.score ELSE wallets.score END,
      chain = COALESCE(wallets.chain, excluded.chain),
      tier = CASE
        WHEN wallets.is_manual = 1 OR wallets.is_banned = 1 OR wallets.audited_at IS NOT NULL THEN wallets.tier
        ELSE excluded.tier
      END,
      role = CASE
        WHEN wallets.is_manual = 1 OR wallets.is_banned = 1 OR wallets.audited_at IS NOT NULL THEN wallets.role
        ELSE excluded.role
      END
  `);

  const now = Date.now();
  let promoted = 0;

  for (const r of rows) {
    const avgBuy = Number(r.avg_buy_usd || 0);
    const avgBetNative = Number((avgBuy / meta.approxNativeUsd).toFixed(2));
    const tokensHit = Number(r.tokens_hit || 0);
    const totalBuy = Number(r.total_buy_usd || 0);
    const totalSell = Number(r.total_sell_usd || 0);

    // Evaluate outcome attribution across all journal-tracked tokens this wallet bought
    const wBuys = buysByWallet.get(r.wallet) || [];
    let trackedCount = 0;
    let hits2x = 0;
    let hits3x = 0;
    let rugs = 0;
    const peakXs = [];

    for (const b of wBuys) {
      const jr = journalByMint.get(normalizeAddress(b.mint, c));
      if (!jr) continue;
      const refEntry = Number(b.min_entry_mcap || 0) > 0 ? Number(b.min_entry_mcap) : Number(jr.entry_mcap || 0);
      const peak = Number(jr.peak_mcap || refEntry || 0);
      if (!(refEntry > 0)) continue;

      trackedCount++;
      const achievedX = Math.max(1, peak / refEntry);
      peakXs.push(achievedX);
      const isRug = String(jr.verdict || '').includes('RUG') || Number(jr.max_dd_pct || 0) <= -90;
      if (achievedX >= 3.0) { hits3x++; hits2x++; }
      else if (achievedX >= 2.0) { hits2x++; }
      else if (isRug) { rugs++; }
    }

    const winrate = trackedCount > 0 ? Number(((hits2x / trackedCount) * 100).toFixed(0)) : null;
    const sortedXs = [...peakXs].sort((a, b) => a - b);
    const medianX = sortedXs.length ? Number(sortedXs[Math.floor(sortedXs.length / 2)].toFixed(2)) : null;

    let tier = 'WATCH';
    let role = hits2x >= 1
      ? `Early ${hits3x >= 1 ? '3x+' : '2x+'} Watch`
      : tokensHit >= 2 ? 'Multi-Token Watch' : 'Mid-Cap Buyer';

    if (hits2x >= 2 && (winrate ?? 0) >= 50 && hits2x > rugs) {
      tier = 'S';
      role = `Proven ${hits2x}×2x+`;
      promoted++;
    } else if (hits3x >= 1 && totalBuy >= 1000 && totalBuy >= totalSell && rugs === 0) {
      tier = 'A';
      role = 'Early 3x+ Conviction';
      promoted++;
    } else if (hits2x >= 1 && totalBuy >= 1500 && rugs === 0) {
      tier = 'A';
      role = `Early 2x+ Whale`;
      promoted++;
    } else if (avgBuy >= 2500 && totalBuy > totalSell && rugs === 0) {
      tier = 'A';
      role = 'Clean Whale';
      promoted++;
    } else if (rugs >= 2 && hits2x === 0) {
      tier = 'WATCH';
      role = 'Rug Magnet';
    }

    const outcomeScore = (hits2x * 28) + (hits3x * 16) - (rugs * 22);
    const sizeScore = Math.min(25, Math.log10(Math.max(100, avgBuy)) * 8);
    const holdBias = totalBuy > totalSell ? 12 : 5;
    const score = Math.max(5, Math.min(99, Math.round(25 + outcomeScore + sizeScore + holdBias)));

    const short = c === 'bsc'
      ? `${r.wallet.slice(0, 6)}..${r.wallet.slice(-4)}`
      : `${r.wallet.slice(0, 4)}..${r.wallet.slice(-4)}`;

    upsert.run(
      r.wallet,
      `Trader ${short}`,
      role,
      tier,
      winrate,
      medianX,
      avgBetNative,
      tokensHit,
      Number(totalBuy.toFixed(1)),
      Number(totalSell.toFixed(1)),
      score,
      r.last_sym || '',
      r.last_mint || '',
      r.last_ts || now,
      now,
      c
    );
  }
  return { candidatesEvaluated: rows.length, promoted };
}

/**
 * Deep Helius Enhanced Transactions audit for a single Solana wallet (Zero-Sniper, transfer-safe PnL).
 */
async function auditWalletWithHelius(address, apiKey) {
  const swaps = await getHeliusWalletSwaps(address, apiKey, 80);
  if (!swaps.length) return null;

  const byMint = new Map();
  let minTs = Infinity;
  let maxTs = 0;

  for (const tx of swaps) {
    const ts = Number(tx.timestamp || 0) * 1000;
    if (!ts) continue;
    if (ts < minTs) minTs = ts;
    if (ts > maxTs) maxTs = ts;

    let solDelta = 0;
    for (const nt of tx.nativeTransfers || []) {
      const amt = Number(nt.amount || 0) / 1e9;
      if (nt.fromUserAccount === address) solDelta -= amt;
      if (nt.toUserAccount === address) solDelta += amt;
    }

    const tokenDeltas = new Map();
    for (const tt of tx.tokenTransfers || []) {
      const amt = Number(tt.tokenAmount || 0);
      if (!tt.mint || amt <= 0) continue;
      if (tt.mint === WSOL_MINT) {
        if (tt.fromUserAccount === address) solDelta -= amt;
        if (tt.toUserAccount === address) solDelta += amt;
        continue;
      }
      if (BLACKLIST_MINTS.has(tt.mint)) continue;
      let d = tokenDeltas.get(tt.mint) || 0;
      if (tt.toUserAccount === address) d += amt;
      if (tt.fromUserAccount === address) d -= amt;
      tokenDeltas.set(tt.mint, d);
    }

    let primaryMint = null;
    let primaryDelta = 0;
    for (const [m, d] of tokenDeltas.entries()) {
      if (Math.abs(d) > Math.abs(primaryDelta)) {
        primaryMint = m;
        primaryDelta = d;
      }
    }
    if (!primaryMint || Math.abs(solDelta) < 0.05) continue;

    if (!byMint.has(primaryMint)) {
      byMint.set(primaryMint, { solIn: 0, solOut: 0, firstBuyTs: Infinity, firstSellTs: 0, buys: 0, sells: 0 });
    }
    const st = byMint.get(primaryMint);
    if (primaryDelta > 0 && solDelta < 0) {
      st.solIn += Math.abs(solDelta);
      st.buys++;
      if (ts < st.firstBuyTs) st.firstBuyTs = ts;
    } else if (primaryDelta < 0 && solDelta > 0) {
      st.solOut += solDelta;
      st.sells++;
      if (st.firstSellTs === 0 || ts < st.firstSellTs) st.firstSellTs = ts;
    }
  }

  const closedRois = [];
  const winMultipliers = [];
  const holdMins = [];
  const buySizes = [];
  let realizedPnlSol = 0;

  for (const [, st] of byMint.entries()) {
    if (st.solIn < 0.1) continue;
    buySizes.push(st.solIn / Math.max(1, st.buys));

    if (st.solOut > 0) {
      const mult = st.solOut / st.solIn;
      closedRois.push(mult);
      realizedPnlSol += (st.solOut - st.solIn);
      if (mult >= 1.15) winMultipliers.push(mult);
      if (st.firstBuyTs < Infinity && st.firstSellTs > st.firstBuyTs) {
        holdMins.push((st.firstSellTs - st.firstBuyTs) / 60000);
      }
    }
  }

  const spanHours = Math.max(0.1, (maxTs - minTs) / (3600 * 1000));
  const spanDays = Math.max(1, spanHours / 24);
  const tradesPerDay = Number((swaps.length / spanDays).toFixed(1));
  const avgHoldMin = holdMins.length
    ? Number((holdMins.reduce((a, b) => a + b, 0) / holdMins.length).toFixed(1))
    : 0;
  const avgBetSol = buySizes.length
    ? Number((buySizes.reduce((a, b) => a + b, 0) / buySizes.length).toFixed(2))
    : 0;
  const winrate = closedRois.length
    ? Number(((winMultipliers.length / closedRois.length) * 100).toFixed(1))
    : 0;

  const sortedWins = [...winMultipliers].sort((a, b) => a - b);
  const medianX = sortedWins.length
    ? Number(sortedWins[Math.floor(sortedWins.length / 2)].toFixed(2))
    : 1.0;

  let cexName = null;
  try {
    const transfers = await getHeliusWalletFunding(address, apiKey);
    if (Array.isArray(transfers) && transfers.length <= 12) {
      for (const tx of transfers) {
        for (const nt of tx.nativeTransfers || []) {
          if (nt.toUserAccount === address && KNOWN_CEX_WALLETS[nt.fromUserAccount]) {
            cexName = KNOWN_CEX_WALLETS[nt.fromUserAccount];
            break;
          }
        }
        if (cexName) break;
      }
    }
  } catch {
    // optional
  }

  let tier = 'WATCH';
  let role = 'Mid-Cap Trader';
  let isBanned = 0;
  let banReason = null;

  if ((swaps.length >= 75 && spanHours < 3) || tradesPerDay > 120) {
    tier = 'BANNED';
    role = 'Spam Bot';
    isBanned = 1;
    banReason = swaps.length >= 75 && spanHours < 3
      ? `HFT bot (${swaps.length} swaps in ${spanHours.toFixed(1)}h)`
      : `Too many swaps/day (${tradesPerDay})`;
  } else if (holdMins.length >= 3 && avgHoldMin < 10) {
    tier = 'BANNED';
    role = 'Sniper/Scalp Bot';
    isBanned = 1;
    banReason = `Avg hold too short (${avgHoldMin}m)`;
  } else if (cexName && swaps.length <= 12 && avgBetSol >= 3) {
    tier = 'CEX';
    role = `Fresh ${cexName}`;
  } else if (
    (closedRois.length >= 4 && winrate >= 48 && medianX >= 1.8 && avgBetSol >= 1.0 && realizedPnlSol >= 3) ||
    (closedRois.length >= 3 && avgHoldMin >= 20 && realizedPnlSol >= 20 && medianX >= 2.0)
  ) {
    tier = 'S';
    role = realizedPnlSol >= 20 ? 'PnL Monster' : 'Dip Buyer';
  } else if (
    (closedRois.length >= 3 && winrate >= 42 && medianX >= 1.5 && avgBetSol >= 0.7 && realizedPnlSol > 0) ||
    (closedRois.length >= 2 && winrate >= 50 && medianX >= 1.8 && avgBetSol >= 1.0 && realizedPnlSol >= 1.5) ||
    (closedRois.length >= 3 && avgHoldMin >= 20 && realizedPnlSol >= 10 && medianX >= 1.5)
  ) {
    tier = 'A';
    role = realizedPnlSol >= 10 ? 'Asymmetric Pro' : 'Accumulator';
  }

  const score = isBanned
    ? 0
    : Math.min(100, Math.round(winrate * 0.65 + Math.min(35, medianX * 11)));

  const nowTs = Date.now();
  const short = `${address.slice(0, 4)}..${address.slice(-4)}`;
  db.prepare(`
    INSERT INTO wallets (
      address, label, role, tier, source, winrate, median_x, avg_hold_min,
      avg_bet_sol, trades_per_day, pnl_sol, score, is_banned, ban_reason,
      tokens_hit, audited_at, last_seen_at, created_at, chain
    ) VALUES (?, ?, ?, ?, 'helius', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'solana')
    ON CONFLICT(address) DO UPDATE SET
      role = CASE WHEN wallets.is_manual = 1 THEN wallets.role ELSE excluded.role END,
      tier = CASE WHEN wallets.is_manual = 1 THEN wallets.tier ELSE excluded.tier END,
      source = 'helius',
      winrate = excluded.winrate,
      median_x = excluded.median_x,
      avg_hold_min = excluded.avg_hold_min,
      avg_bet_sol = excluded.avg_bet_sol,
      trades_per_day = excluded.trades_per_day,
      pnl_sol = excluded.pnl_sol,
      score = excluded.score,
      tokens_hit = MAX(COALESCE(wallets.tokens_hit, 0), excluded.tokens_hit),
      is_banned = CASE WHEN wallets.is_manual = 1 THEN 0 ELSE excluded.is_banned END,
      ban_reason = CASE WHEN wallets.is_manual = 1 THEN NULL ELSE excluded.ban_reason END,
      audited_at = excluded.audited_at,
      last_seen_at = MAX(COALESCE(wallets.last_seen_at, 0), excluded.last_seen_at),
      chain = COALESCE(wallets.chain, 'solana')
  `).run(
    address,
    `Smart ${short}`,
    role,
    tier,
    winrate,
    medianX,
    avgHoldMin,
    avgBetSol,
    tradesPerDay,
    Number(realizedPnlSol.toFixed(2)),
    score,
    isBanned,
    banReason,
    byMint.size,
    nowTs,
    nowTs,
    nowTs
  );

  return { address, tier, role, winrate, medianX, avgHoldMin, avgBetSol, tradesPerDay, pnlSol: Number(realizedPnlSol.toFixed(2)), closedCount: closedRois.length };
}

/**
 * Full wallet discovery pass per chain — prioritizes biggest pumpers/winners
 * and (on Solana with Helius key) mines top non-LP holders of recent 2x-20x winners.
 */
async function runWalletDiscovery(chain = 'solana', options = {}) {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];
  const settings = getSettings();
  const maxHeliusAudits = Number(options.maxHeliusAudits || 12);
  addLog('wallets', `[${meta.label}] Запуск цикла поиска смарт-кошельков по победителям...`);

  const pools = await getGeckoPools(c);
  const dexMints = await getDexCandidateMints(c);
  const allMints = [...new Set([...pools.map((p) => p.mint), ...dexMints])];
  const dexMap = await getDexTokensBatch(allMints, c);
  const poolByMint = new Map(pools.map((p) => [p.mint, p]));

  const targetPools = [];
  for (const m of allMints) {
    const pair = dexMap.get(m);
    const gp = poolByMint.get(m);
    const mcap = Number(pair?.marketCap || pair?.fdv || gp?.fdvUsd || 0);
    const liq = Number(pair?.liquidity?.usd || gp?.reserveUsd || 0);
    const ch1h = Number(pair?.priceChange?.h1 || 0);
    const ch6h = Number(pair?.priceChange?.h6 || 0);
    const ch24h = Number(pair?.priceChange?.h24 || 0);
    const bestGain = Math.max(ch24h, ch6h, ch1h);
    const poolAddr = pair?.pairAddress || gp?.poolAddress || '';
    if (!poolAddr) continue;
    if (mcap >= 150000 && mcap <= 15000000 && liq >= 20000 && bestGain >= 20) {
      targetPools.push({
        mint: m,
        poolAddress: poolAddr,
        symbol: pair?.baseToken?.symbol || gp?.name?.split('/')[0]?.trim() || 'TOKEN',
        mcap,
        bestGain
      });
    }
  }

  // Sort by biggest real price gainers first so we mine winners, not flat/dying pools
  targetPools.sort((a, b) => b.bestGain - a.bestGain);

  let tradesSaved = 0;
  const inspected = targetPools.slice(0, 6);
  for (const tp of inspected) {
    const rawTrades = await getGeckoPoolTrades(tp.poolAddress, 50, c);
    if (!rawTrades.length) continue;
    const analyzed = analyzePoolTrades(rawTrades);
    tradesSaved += recordOrganicTrades(tp, analyzed, c);
  }

  const keylessRes = recalculateKeylessWallets(c);

  let heliusAudited = 0;
  let heliusPromoted = 0;
  let heliusBanned = 0;
  if (c === 'solana' && settings.heliusApiKey) {
    const staleCutoff = Date.now() - 24 * 3600 * 1000;
    const auditedSet = new Set(
      db.prepare("SELECT address FROM wallets WHERE COALESCE(chain, 'solana') = 'solana' AND (is_banned = 1 OR audited_at >= ?)")
        .all(staleCutoff)
        .map((r) => r.address)
    );

    // 1. Collect top non-LP holders from top pumpers + our own 2x+ journal winners
    const journalWinners = db.prepare(`
      SELECT DISTINCT mint, symbol FROM signal_journal
      WHERE COALESCE(chain, 'solana') = 'solana' AND max_x >= 1.8
      ORDER BY max_x DESC LIMIT 4
    `).all();
    const winnerMints = [
      ...journalWinners.map((w) => ({ mint: w.mint, symbol: w.symbol })),
      ...targetPools.slice(0, 6).map((tp) => ({ mint: tp.mint, symbol: tp.symbol }))
    ];

    const holderCandidates = [];
    const seenCand = new Set();
    for (const wm of winnerMints.slice(0, 7)) {
      try {
        const owners = await getHeliusTopHolders(wm.mint, settings.heliusApiKey, 12);
        for (const o of owners) {
          if (auditedSet.has(o) || seenCand.has(o)) continue;
          seenCand.add(o);
          holderCandidates.push({ address: o, symbol: wm.symbol, mint: wm.mint });
        }
      } catch {
        // skip single mint error
      }
    }

    // 2. Fallback to existing unaudited wallets in DB if needed
    const dbCandidates = db.prepare(`
      SELECT address FROM wallets
      WHERE COALESCE(chain, 'solana') = 'solana' AND is_banned = 0 AND (audited_at IS NULL OR audited_at < ?)
      ORDER BY is_manual DESC, tokens_hit DESC, total_buy_usd DESC
      LIMIT ?
    `).all(staleCutoff, maxHeliusAudits);
    for (const row of dbCandidates) {
      if (!auditedSet.has(row.address) && !seenCand.has(row.address)) {
        seenCand.add(row.address);
        holderCandidates.push({ address: row.address, symbol: '', mint: '' });
      }
    }

    for (const cand of holderCandidates.slice(0, maxHeliusAudits)) {
      try {
        const res = await auditWalletWithHelius(cand.address, settings.heliusApiKey);
        if (res) {
          heliusAudited++;
          if (['S', 'A', 'CEX'].includes(res.tier)) {
            heliusPromoted++;
            if (cand.symbol) {
              db.prepare('UPDATE wallets SET last_token_symbol = COALESCE(NULLIF(last_token_symbol, ""), ?), last_token_mint = COALESCE(NULLIF(last_token_mint, ""), ?) WHERE address = ?')
                .run(cand.symbol, cand.mint, cand.address);
            }
          } else if (res.tier === 'BANNED') {
            heliusBanned++;
          }
        }
      } catch (err) {
        addLog('wallets', `Ошибка Helius аудита ${cand.address.slice(0, 6)}: ${err.message}`, 'warn');
      }
    }
  }

  const msg = `[${meta.label}] Поиск кошельков завершен: ${inspected.length} топ-пулов, +${tradesSaved} свопов` +
    (heliusAudited ? `, Helius аудит: ${heliusAudited} (в Tier S/A/CEX: +${heliusPromoted}, бан: ${heliusBanned})` : `, кандидатов ${keylessRes.candidatesEvaluated}`);
  addLog('wallets', msg);
  return { chain: c, poolsInspected: inspected.length, tradesSaved, ...keylessRes, heliusAudited, heliusPromoted, heliusBanned };
}

/**
 * Check which tracked smart wallets are active inside a token's current pool trades,
 * including live Holding/TP status and Conviction multiple.
 */
function getTokenSmartActivity(mint, organicTrades, chain = 'solana') {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];

  // Only count manually added, Helius-audited, outcome-proven 2x+ winners, or multi-token Tier S/A wallets
  const activeWallets = db.prepare(`
    SELECT address, label, role, tier, avg_bet_sol, winrate, median_x, is_manual, tokens_hit, audited_at
    FROM wallets
    WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0 AND tier IN ('S', 'A', 'CEX')
      AND (is_manual = 1 OR audited_at IS NOT NULL OR COALESCE(median_x, 0) >= 2.0 OR tokens_hit >= 2)
  `).all(c);

  const walletMap = new Map(activeWallets.map((w) => [normalizeAddress(w.address, c), w]));
  const flows = new Map();

  for (const t of organicTrades) {
    const wAddr = normalizeAddress(t.wallet, c);
    const info = walletMap.get(wAddr);
    if (!info) continue;
    if (!flows.has(wAddr)) {
      flows.set(wAddr, { info, buyUsd: 0, sellUsd: 0, lastTs: 0, entryPrice: t.priceUsd });
    }
    const f = flows.get(wAddr);
    if (t.kind === 'buy') {
      f.buyUsd += t.volumeUsd;
      if (t.priceUsd) f.entryPrice = t.priceUsd;
    } else {
      f.sellUsd += t.volumeUsd;
    }
    if (t.ts > f.lastTs) f.lastTs = t.ts;
  }

  const inside = [];
  let holdingCount = 0;
  let tierSCount = 0;
  let freshCexCount = 0;

  for (const [addr, f] of flows.entries()) {
    if (f.buyUsd < 50) continue;
    const nativeEst = Number((f.buyUsd / meta.approxNativeUsd).toFixed(2));
    const avgBet = Number(f.info.avg_bet_sol || (c === 'bsc' ? 0.5 : 2));
    const conv = avgBet > 0 ? Number((nativeEst / avgBet).toFixed(1)) : 1.0;

    const soldRatio = f.buyUsd > 0 ? f.sellUsd / f.buyUsd : 0;
    let status = 'HOLDING';
    let ok = true;
    if (soldRatio >= 0.85) {
      status = 'EXITED';
      ok = false;
    } else if (soldRatio >= 0.25) {
      status = `TP ${Math.round(soldRatio * 100)}%`;
      ok = false;
    } else {
      holdingCount++;
    }

    if (f.info.tier === 'S') tierSCount++;
    if (f.info.tier === 'CEX') freshCexCount++;

    inside.push({
      address: addr,
      name: f.info.label || `${addr.slice(0, 6)}..${addr.slice(-4)}`,
      tier: f.info.tier === 'CEX' ? 'Fresh CEX' : `Tier ${f.info.tier}`,
      role: f.info.role,
      buyUsd: Math.round(f.buyUsd),
      sol: `${nativeEst} ${meta.nativeSymbol}`,
      conviction: conv >= 1.2 ? `${conv}× avg` : '1.0× avg',
      convictionNum: conv,
      status,
      ok
    });
  }

  // Also detect unindexed large organic whales ($1,200+ clean buy, <=15% sell) in this pool
  const whaleBuys = new Map();
  for (const t of organicTrades) {
    const wAddr = normalizeAddress(t.wallet, c);
    if (walletMap.has(wAddr)) continue;
    if (!whaleBuys.has(wAddr)) whaleBuys.set(wAddr, { buyUsd: 0, sellUsd: 0 });
    const w = whaleBuys.get(wAddr);
    if (t.kind === 'buy') w.buyUsd += t.volumeUsd;
    else w.sellUsd += t.volumeUsd;
  }
  let cleanWhales = 0;
  for (const [addr, w] of whaleBuys.entries()) {
    if (w.buyUsd >= 1200 && w.sellUsd <= w.buyUsd * 0.15) {
      cleanWhales++;
      if (inside.length < 6) {
        inside.push({
          address: addr,
          name: `Whale ${addr.slice(0, 6)}..${addr.slice(-4)}`,
          tier: 'New Whale',
          role: 'Organic Buy',
          buyUsd: Math.round(w.buyUsd),
          sol: `${(w.buyUsd / meta.approxNativeUsd).toFixed(2)} ${meta.nativeSymbol}`,
          conviction: 'Clean Buy',
          convictionNum: 1.5,
          status: 'HOLDING',
          ok: true
        });
      }
    }
  }

  const trackedCount = inside.filter((x) => x.tier !== 'New Whale').length;
  let summary = 'Смарт-входов пока нет';
  if (trackedCount > 0) {
    summary = `${trackedCount} смарт(ов) • ${holdingCount}/${trackedCount} держат`;
  } else if (cleanWhales > 0) {
    summary = `${cleanWhales} крупных чистых покупателей (>$1.2K)`;
  }

  return {
    inside: inside.sort((a, b) => b.buyUsd - a.buyUsd).slice(0, 8),
    trackedCount,
    holdingCount,
    tierSCount,
    freshCexCount,
    cleanWhales,
    summary
  };
}

function addManualWallet({ address, label, tier = 'S', role = 'Manual Smart', chain = 'solana' }) {
  const raw = String(address || '').trim();
  const isEvm = /^0x[a-fA-F0-9]{40}$/.test(raw);
  const c = isEvm ? 'bsc' : normalizeChain(chain);
  const clean = normalizeAddress(raw, c);

  if (c === 'bsc' && !/^0x[a-f0-9]{40}$/.test(clean)) {
    throw new Error('Некорректный BNB (BSC) адрес кошелька (формат 0x...)');
  }
  if (c === 'solana' && (clean.length < 32 || clean.length > 48)) {
    throw new Error('Некорректный Solana адрес кошелька');
  }

  const now = Date.now();
  db.prepare(`
    INSERT INTO wallets (address, label, role, tier, source, is_manual, is_banned, score, created_at, last_seen_at, chain)
    VALUES (?, ?, ?, ?, 'manual', 1, 0, 85, ?, ?, ?)
    ON CONFLICT(address) DO UPDATE SET
      label = excluded.label,
      role = excluded.role,
      tier = excluded.tier,
      is_manual = 1,
      is_banned = 0,
      ban_reason = NULL,
      chain = excluded.chain
  `).run(clean, (label || `Custom ${clean.slice(0, 6)}..${clean.slice(-4)}`).trim(), role, tier, now, now, c);

  addLog('wallets', `[${CHAIN_META[c].label}] Добавлен кошелек вручную: ${label || clean.slice(0, 8)} (${tier})`);

  const settings = getSettings();
  if (c === 'solana' && settings.heliusApiKey) {
    auditWalletWithHelius(clean, settings.heliusApiKey).catch(() => {});
  }
  return db.prepare('SELECT * FROM wallets WHERE address = ?').get(clean);
}

function removeWallet(address) {
  db.prepare('DELETE FROM wallets WHERE address = ? OR LOWER(address) = LOWER(?)').run(address, address);
}

function getWalletStatsAndList(tierFilter = 'all', chain = 'solana') {
  const c = normalizeChain(chain);
  const stats = db.prepare(`
    SELECT
      (SELECT COUNT(DISTINCT mint) FROM wallet_trades WHERE COALESCE(chain, 'solana') = ?) AS tokensMined,
      (SELECT COUNT(DISTINCT wallet) FROM wallet_trades WHERE COALESCE(chain, 'solana') = ?) AS rawWalletsSeen,
      (SELECT COUNT(*) FROM wallets WHERE COALESCE(chain, 'solana') = ? AND is_banned = 1) AS botsBanned,
      (SELECT COUNT(*) FROM wallets WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0 AND tier IN ('S', 'A', 'CEX')) AS activeTracked,
      (SELECT COUNT(*) FROM wallets WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0 AND tier = 'S') AS tierS,
      (SELECT COUNT(*) FROM wallets WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0 AND tier = 'A') AS tierA,
      (SELECT COUNT(*) FROM wallets WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0 AND tier = 'CEX') AS freshCex
  `).get(c, c, c, c, c, c, c);

  let query = `SELECT * FROM wallets WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0`;
  const params = [c];
  if (tierFilter !== 'all') {
    query += ` AND tier = ?`;
    params.push(tierFilter);
  }
  query += ` ORDER BY is_manual DESC, CASE tier WHEN 'S' THEN 1 WHEN 'CEX' THEN 2 WHEN 'A' THEN 3 ELSE 4 END, score DESC, total_buy_usd DESC LIMIT 120`;

  const list = db.prepare(query).all(...params);
  return { stats, list };
}

module.exports = {
  analyzePoolTrades,
  recordOrganicTrades,
  recalculateKeylessWallets,
  auditWalletWithHelius,
  runWalletDiscovery,
  getTokenSmartActivity,
  addManualWallet,
  removeWallet,
  getWalletStatsAndList
};
