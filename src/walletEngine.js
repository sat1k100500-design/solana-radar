const { db, getSettings, addLog } = require('./db');
const { recordSmartCall, updateSmartCalls } = require('./smartTrack');
const { heliusAvailable } = require('./heliusGate');
const { BLACKLIST_MINTS, KNOWN_CEX_WALLETS, CHAIN_META, normalizeChain, normalizeAddress, isBlacklistedMint } = require('./config');
const {
  getDexCandidateMints,
  getGeckoPools,
  getGeckoPoolTrades,
  getDexTokensBatch,
  getHeliusWalletSwaps,
  getHeliusWalletFunding,
  getHeliusTopHolders,
  getHeliusPoolEarlyTraders,
  getLatestSignature
} = require('./providers');

const WSOL_MINT = 'So11111111111111111111111111111111111111112';
let lastHeliusDiscoveryAt = 0; // Helius discovery/audit block runs at most every HELIUS_DISCOVERY_MIN
let lastPruneAt = 0; // periodic TTL pruning for wallet_trades / token_snapshots
const lastSigByWallet = new Map(); // newest seen signature per smart wallet (skip history fetch when unchanged)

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
  let saved = 0;
  db.exec('BEGIN');
  try {
    for (const botAddr of analyzed.hftWallets) {
      const cleanBot = normalizeAddress(botAddr, c);
      banBot.run(cleanBot, `Bot ${cleanBot.slice(0, 6)}..${cleanBot.slice(-4)}`, 'HFT/Volume bot (>=25 swaps/window)', now, now, c);
    }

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
    db.exec('COMMIT');
  } catch (err) {
    try { db.exec('ROLLBACK'); } catch {}
    throw err;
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
  const now = Date.now();

  // Periodic housekeeping (once/hour): cap unbounded growth of wallet_trades (21d) and token_snapshots (14d)
  if (now - lastPruneAt >= 3600_000) {
    lastPruneAt = now;
    try {
      db.prepare('DELETE FROM wallet_trades WHERE ts < ?').run(now - 21 * 24 * 3600 * 1000);
      db.prepare('DELETE FROM token_snapshots WHERE ts < ?').run(now - 14 * 24 * 3600 * 1000);
    } catch {}
  }

  const cutoff = now - 14 * 24 * 3600 * 1000;
  // Use direct wt.chain = ? (hits idx_wt_chain_ts) and avoid correlated subqueries per wallet
  const rows = db.prepare(`
    SELECT
      wt.wallet,
      COUNT(DISTINCT wt.mint) AS tokens_hit,
      SUM(CASE WHEN wt.kind = 'buy' THEN wt.usd_value ELSE 0 END) AS total_buy_usd,
      SUM(CASE WHEN wt.kind = 'sell' THEN wt.usd_value ELSE 0 END) AS total_sell_usd,
      SUM(CASE WHEN wt.kind = 'buy' THEN 1 ELSE 0 END) AS buy_cnt,
      SUM(CASE WHEN wt.kind = 'sell' THEN 1 ELSE 0 END) AS sell_cnt,
      AVG(CASE WHEN wt.kind = 'buy' THEN wt.usd_value END) AS avg_buy_usd,
      MAX(wt.ts) AS last_ts
    FROM wallet_trades wt
    WHERE wt.chain = ? AND wt.ts >= ?
    GROUP BY wt.wallet
    HAVING buy_cnt >= 1 AND total_buy_usd >= 250
    ORDER BY tokens_hit DESC, total_buy_usd DESC
    LIMIT 350
  `).all(c, cutoff);

  // Unary +chain prevents SQLite from choosing idx_wt_chain_ts over the much more selective idx_wt_wallet_ts
  const lastBuyStmt = db.prepare(`
    SELECT symbol, mint FROM wallet_trades
    WHERE wallet = ? AND +chain = ? AND kind = 'buy'
    ORDER BY ts DESC LIMIT 1
  `);
  const walletBuysStmt = db.prepare(`
    SELECT mint, MIN(mcap_at_trade) AS min_entry_mcap, SUM(usd_value) AS buy_usd
    FROM wallet_trades
    WHERE wallet = ? AND ts >= ? AND +chain = ? AND kind = 'buy'
    GROUP BY mint
  `);

  // Load journal outcomes for this chain to score wallets by actual 2x+/3x+/RUG performance
  const journalRows = db.prepare(`
    SELECT mint, entry_mcap, peak_mcap, current_mcap, max_x, max_dd_pct, verdict
    FROM signal_journal
    WHERE COALESCE(chain, 'solana') = ?
  `).all(c);
  const rejectedMints = new Set(
    db.prepare("SELECT mint FROM signals WHERE COALESCE(chain, 'solana') = ? AND status = 'REJECTED'")
      .all(c)
      .map((r) => normalizeAddress(r.mint, c))
  );
  const journalByMint = new Map();
  for (const jr of journalRows) {
    const m = normalizeAddress(jr.mint, c);
    if (rejectedMints.has(m)) continue;
    const prev = journalByMint.get(m);
    if (!prev || Number(jr.peak_mcap || 0) > Number(prev.peak_mcap || 0)) {
      journalByMint.set(m, jr);
    }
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

  let promoted = 0;
  const processedSet = new Set();

  // Demote stale keyless-promoted wallets that fell outside top candidates (never touches manual or Helius-audited)
  const existingPromoted = db.prepare(`
    SELECT address FROM wallets
    WHERE COALESCE(chain, 'solana') = ?
      AND is_manual = 0 AND is_banned = 0 AND audited_at IS NULL
      AND tier IN ('S', 'A')
  `).all(c);
  const demoteStale = db.prepare("UPDATE wallets SET tier = 'WATCH', role = 'Demoted Watch' WHERE address = ?");

  db.exec('BEGIN');
  try {
    for (const r of rows) {
      processedSet.add(r.wallet);
      const avgBuy = Number(r.avg_buy_usd || 0);
      const avgBetNative = Number((avgBuy / meta.approxNativeUsd).toFixed(2));
      const tokensHit = Number(r.tokens_hit || 0);
      const totalBuy = Number(r.total_buy_usd || 0);
      const totalSell = Number(r.total_sell_usd || 0);

      // Evaluate outcome attribution across all journal-tracked clean tokens this wallet bought
      const wBuys = walletBuysStmt.all(r.wallet, cutoff, c);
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
        const isRug = String(jr.verdict || '').includes('RUG') || Number(jr.max_dd_pct || 0) <= -90;
        if (isRug) {
          // Never reward buying a token that rugged -90% (protects against Liq=0 phantom spikes)
          rugs++;
          peakXs.push(0.1);
          continue;
        }
        const achievedX = Math.max(1, peak / refEntry);
        peakXs.push(achievedX);
        if (achievedX >= 3.0) { hits3x++; hits2x++; }
        else if (achievedX >= 2.0) { hits2x++; }
      }

      const winrate = trackedCount > 0 ? Number(((hits2x / trackedCount) * 100).toFixed(0)) : null;
      const sortedXs = [...peakXs].sort((a, b) => a - b);
      const medianX = sortedXs.length ? Number(sortedXs[Math.floor(sortedXs.length / 2)].toFixed(2)) : null;

      let tier = 'WATCH';
      let role = hits2x >= 1
        ? `Early ${hits3x >= 1 ? '3x+' : '2x+'} Watch`
        : tokensHit >= 2 ? 'Multi-Token Watch' : 'Mid-Cap Buyer';

      if (c === 'bsc') {
        // Stricter keyless rules on BSC (no Helius realized-PnL audit available): require proven journal hits
        if (hits2x >= 3 && (winrate ?? 0) >= 65 && rugs === 0 && avgBuy >= 400 && totalBuy >= 3000) {
          tier = 'S';
          role = `Proven ${hits2x}×2x+`;
          promoted++;
        } else if (hits2x >= 2 && (winrate ?? 0) >= 60 && hits2x > rugs && avgBuy >= 300 && totalBuy >= 2500) {
          tier = 'A';
          role = `Proven ${hits2x}×2x+`;
          promoted++;
        } else if (tokensHit >= 3 && hits3x >= 1 && totalBuy >= 3500 && avgBuy >= 500 && totalBuy >= totalSell && rugs === 0) {
          tier = 'A';
          role = 'Multi-Token 3x+';
          promoted++;
        } else if (hits3x >= 1 && totalBuy >= 4000 && avgBuy >= 800 && totalBuy >= totalSell && rugs === 0) {
          tier = 'A';
          role = 'Early 3x+ Conviction';
          promoted++;
        } else if (tokensHit >= 3 && avgBuy >= 3000 && totalBuy > totalSell && rugs === 0) {
          tier = 'WATCH';
          role = 'Whale Watch';
        } else if (rugs >= 2 && hits2x === 0) {
          tier = 'WATCH';
          role = 'Rug Magnet';
        }
      } else {
        if (hits2x >= 2 && (winrate ?? 0) >= 50 && hits2x > rugs && avgBuy >= 120) {
          tier = 'S';
          role = `Proven ${hits2x}×2x+`;
          promoted++;
        } else if (tokensHit >= 2 && hits2x >= 1 && totalBuy >= 900 && rugs === 0) {
          tier = 'A';
          role = `Multi-Token ${hits3x >= 1 ? '3x+' : '2x+'}`;
          promoted++;
        } else if (hits3x >= 1 && totalBuy >= 2200 && avgBuy >= 550 && totalBuy >= totalSell && rugs === 0) {
          tier = 'A';
          role = 'Early 3x+ Conviction';
          promoted++;
        } else if (tokensHit >= 2 && avgBuy >= 2500 && totalBuy > totalSell && rugs === 0) {
          tier = 'A';
          role = 'Multi-Token Whale';
          promoted++;
        } else if (rugs >= 2 && hits2x === 0) {
          tier = 'WATCH';
          role = 'Rug Magnet';
        }
      }

      // Solana: "bought 2 of our tokens before they peaked 2x" says nothing about whether the wallet profits
      // (peak ≠ exit, and our journal is a tiny slice of its trades). Only a Helius PnL audit can promote.
      if (c === 'solana' && (tier === 'S' || tier === 'A')) {
        role = `Кандидат · ${role}`;
        tier = 'WATCH';
        promoted--;
      }

      const outcomeScore = (hits2x * 28) + (hits3x * 16) - (rugs * 22);
      const sizeScore = Math.min(25, Math.log10(Math.max(100, avgBuy)) * 8);
      const holdBias = totalBuy > totalSell ? 12 : 5;
      const score = Math.max(5, Math.min(99, Math.round(25 + outcomeScore + sizeScore + holdBias)));

      const short = c === 'bsc'
        ? `${r.wallet.slice(0, 6)}..${r.wallet.slice(-4)}`
        : `${r.wallet.slice(0, 4)}..${r.wallet.slice(-4)}`;

      const lastBuy = lastBuyStmt.get(r.wallet, c);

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
        lastBuy?.symbol || '',
        lastBuy?.mint || '',
        r.last_ts || now,
        now,
        c
      );
    }

    for (const w of existingPromoted) {
      if (!processedSet.has(w.address)) demoteStale.run(w.address);
    }
    db.exec('COMMIT');
  } catch (err) {
    try { db.exec('ROLLBACK'); } catch {}
    throw err;
  }

  return { candidatesEvaluated: rows.length, promoted };
}

/**
 * One Helius Enhanced tx → { ts } (not a trade) or { ts, mint, tokDelta, solDelta } (a SOL⇄token swap).
 * Shared shape with the free-RPC audit (walletHarvest.js), so both are judged by summarizeWalletTrades/classifyWallet.
 */
function heliusTxToTrade(tx, address) {
  const ts = Number(tx.timestamp || 0) * 1000;
  if (!ts) return null;
  // Real balance change (native lamports + the wallet's WSOL accounts). Summing transfers double-counts
  // routes that wrap/unwrap WSOL (WSOL in + close-account SOL out = the same SOL twice), which made
  // ordinary sells look like 2x.
  let solDelta = 0;
  const ownData = (tx.accountData || []).find((a) => a.account === address);
  const useBalances = ownData && Number.isFinite(Number(ownData.nativeBalanceChange));
  if (useBalances) {
    solDelta = Number(ownData.nativeBalanceChange) / 1e9;
    for (const a of tx.accountData || []) {
      for (const tb of a.tokenBalanceChanges || []) {
        if (tb.userAccount !== address || tb.mint !== WSOL_MINT) continue;
        const raw = tb.rawTokenAmount || {};
        solDelta += Number(raw.tokenAmount || 0) / Math.pow(10, Number(raw.decimals ?? 9));
      }
    }
  } else {
    for (const nt of tx.nativeTransfers || []) {
      const amt = Number(nt.amount || 0) / 1e9;
      if (nt.fromUserAccount === address) solDelta -= amt;
      if (nt.toUserAccount === address) solDelta += amt;
    }
  }

  const tokenDeltas = new Map();
  for (const tt of tx.tokenTransfers || []) {
    const amt = Number(tt.tokenAmount || 0);
    if (!tt.mint || amt <= 0) continue;
    if (tt.mint === WSOL_MINT) {
      if (!useBalances) {
        if (tt.fromUserAccount === address) solDelta -= amt;
        if (tt.toUserAccount === address) solDelta += amt;
      }
      continue;
    }
    if (BLACKLIST_MINTS.has(tt.mint)) continue;
    let d = tokenDeltas.get(tt.mint) || 0;
    if (tt.toUserAccount === address) d += amt;
    if (tt.fromUserAccount === address) d -= amt;
    tokenDeltas.set(tt.mint, d);
  }
  return pickPrimaryTrade(ts, solDelta, tokenDeltas);
}

/** The token that moved most is the traded one; under 0.05 SOL moved = not a trade. */
function pickPrimaryTrade(ts, solDelta, tokenDeltas) {
  let mint = null;
  let tokDelta = 0;
  for (const [m, d] of tokenDeltas.entries()) {
    if (Math.abs(d) > Math.abs(tokDelta)) { mint = m; tokDelta = d; }
  }
  if (!mint || Math.abs(solDelta) < 0.05) return { ts };
  return { ts, mint, tokDelta, solDelta };
}

/**
 * Realized stats from a wallet's trades.
 * @param items   output of heliusTxToTrade / the free-RPC parser (nulls skipped)
 * @param fromTs  only tokens first bought at/after this time (forward check after the first audit)
 */
function summarizeWalletTrades(items, { fromTs = 0 } = {}) {
  const byMint = new Map();
  let minTs = Infinity;
  let maxTs = 0;
  let tradeCount = 0;
  let tradeMinTs = Infinity;
  let tradeMaxTs = 0;
  for (const it of items) {
    if (!it || !it.ts) continue;
    const ts = it.ts;
    if (ts < minTs) minTs = ts;
    if (ts > maxTs) maxTs = ts;
    if (!it.mint) continue;
    tradeCount++;
    if (ts < tradeMinTs) tradeMinTs = ts;
    if (ts > tradeMaxTs) tradeMaxTs = ts;
    if (!byMint.has(it.mint)) byMint.set(it.mint, { solIn: 0, solOut: 0, firstBuyTs: Infinity, firstSellTs: 0, buys: 0, sells: 0 });
    const st = byMint.get(it.mint);
    if (it.tokDelta > 0 && it.solDelta < 0) {
      st.solIn += Math.abs(it.solDelta);
      st.buys++;
      if (ts < st.firstBuyTs) st.firstBuyTs = ts;
    } else if (it.tokDelta < 0 && it.solDelta > 0) {
      st.solOut += it.solDelta;
      st.sells++;
      if (st.firstSellTs === 0 || ts < st.firstSellTs) st.firstSellTs = ts;
    }
  }

  const closedRois = [];
  const winMultipliers = [];
  const holdMins = [];
  const buySizes = [];
  let realizedPnlSol = 0;
  let staleOpenCount = 0;
  const staleOpenCutoff = Date.now() - 12 * 3600 * 1000;

  for (const [, st] of byMint.entries()) {
    // Only tokens whose buy is inside the fetched window: a sell of a bag bought before the window
    // shows SOL out with no SOL in and fakes 100x+ "wins".
    if (st.buys === 0 || st.solIn < 0.1) continue;
    if (st.sells > 0 && st.firstSellTs < st.firstBuyTs) continue;
    if (fromTs && st.firstBuyTs < fromTs) continue;
    buySizes.push(st.solIn / Math.max(1, st.buys));

    if (st.solOut > 0) {
      const mult = st.solOut / st.solIn;
      if (mult > 100) continue; // implausible → partial history, don't let it dominate
      closedRois.push(mult);
      realizedPnlSol += (st.solOut - st.solIn);
      if (mult >= 1.15) winMultipliers.push(mult);
      if (st.firstBuyTs < Infinity && st.firstSellTs > st.firstBuyTs) {
        holdMins.push((st.firstSellTs - st.firstBuyTs) / 60000);
      }
    } else if (st.firstBuyTs < staleOpenCutoff) {
      // Bought 12h+ ago and never sold: for memes that is almost always a dead bag. Count it as a loss,
      // otherwise wallets that never sell losers look like 80% winners.
      staleOpenCount++;
      closedRois.push(0);
      realizedPnlSol -= st.solIn;
    }
  }

  // Bot heuristics on actual trades only (the unfiltered history also holds transfers / ATA inits)
  const spanHours = tradeCount > 1 ? Math.max(0.1, (tradeMaxTs - tradeMinTs) / (3600 * 1000)) : Math.max(0.1, (maxTs - minTs) / (3600 * 1000));
  const spanDays = Math.max(1, spanHours / 24);
  const sortedWins = [...winMultipliers].sort((a, b) => a - b);
  return {
    tradeCount,
    spanHours,
    tradesPerDay: Number((tradeCount / spanDays).toFixed(1)),
    avgHoldMin: holdMins.length ? Number((holdMins.reduce((a, b) => a + b, 0) / holdMins.length).toFixed(1)) : 0,
    holdCount: holdMins.length,
    avgBetSol: buySizes.length ? Number((buySizes.reduce((a, b) => a + b, 0) / buySizes.length).toFixed(2)) : 0,
    winrate: closedRois.length ? Number(((winMultipliers.length / closedRois.length) * 100).toFixed(1)) : 0,
    wins: winMultipliers.length,
    avgMult: closedRois.length ? Number((closedRois.reduce((a, b) => a + b, 0) / closedRois.length).toFixed(3)) : null,
    medianX: sortedWins.length ? Number(sortedWins[Math.floor(sortedWins.length / 2)].toFixed(2)) : 1.0,
    realizedPnlSol,
    closedCount: closedRois.length,
    staleOpenCount,
    mints: byMint.size
  };
}

/** Tier rules (same for the Helius and the free-RPC audit). cexName only from the Helius funding lookup. */
function classifyWallet(s, cexName = null) {
  const { tradeCount, spanHours, tradesPerDay, avgHoldMin, holdCount, avgBetSol, winrate, medianX, realizedPnlSol, closedCount } = s;
  let tier = 'WATCH';
  let role = 'Mid-Cap Trader';
  let isBanned = 0;
  let banReason = null;

  // >250 trades/day = bot; 150–250/day = human-ish but impossible to follow by hand → never promoted
  if ((tradeCount >= 75 && spanHours < 3) || tradesPerDay > 250) {
    tier = 'BANNED';
    role = 'Spam Bot';
    isBanned = 1;
    banReason = tradeCount >= 75 && spanHours < 3
      ? `HFT bot (${tradeCount} swaps in ${spanHours.toFixed(1)}h)`
      : `Too many swaps/day (${tradesPerDay})`;
  } else if (holdCount >= 3 && avgHoldMin < 10) {
    tier = 'BANNED';
    role = 'Sniper/Scalp Bot';
    isBanned = 1;
    banReason = `Avg hold too short (${avgHoldMin}m)`;
  } else if (cexName && tradeCount <= 12 && avgBetSol >= 3) {
    tier = 'CEX';
    role = `Fresh ${cexName}`;
  } else if (
    tradesPerDay <= 150 && closedCount >= 6 && winrate >= 40 && medianX >= 1.5 && avgBetSol >= 0.5 && realizedPnlSol >= 5
  ) {
    tier = 'S';
    role = realizedPnlSol >= 20 ? 'PnL Monster' : 'Proven Trader';
  } else if (
    tradesPerDay <= 150 && closedCount >= 5 && winrate >= 35 && avgBetSol >= 0.3 && realizedPnlSol >= 2
  ) {
    tier = 'A';
    role = realizedPnlSol >= 10 ? 'Asymmetric Pro' : 'Accumulator';
  } else if (
    tradesPerDay <= 150 && closedCount >= 6 && winrate >= 25 && medianX >= 1.8 &&
    avgBetSol >= 0.5 && realizedPnlSol >= 10 && avgHoldMin >= 15
  ) {
    // Memecoin traders who cut many small losers (WR 25–34%) and ride big winners (medianX >= 1.8x, PnL >= 10 SOL)
    tier = 'A';
    role = 'Asymmetric Pro';
  }
  const score = isBanned ? 0 : Math.min(100, Math.round(winrate * 0.65 + Math.min(35, medianX * 11)));
  return { tier, role, isBanned, banReason, score };
}

/**
 * Deep Helius Enhanced Transactions audit for a single Solana wallet (Zero-Sniper, transfer-safe PnL).
 */
async function auditWalletWithHelius(address, apiKey) {
  const swaps = await getHeliusWalletSwaps(address, apiKey, 200, 'bulk');
  if (!swaps.length) return null;

  const items = swaps.map((tx) => heliusTxToTrade(tx, address));
  const byMintSize = new Set(items.filter((i) => i && i.mint).map((i) => i.mint)).size;
  const s = summarizeWalletTrades(items);
  const { tradeCount, spanHours, tradesPerDay, avgHoldMin, avgBetSol, winrate, medianX, realizedPnlSol } = s;

  let cexName = null;
  if (tradeCount <= 12) try {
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

  let { tier, role, isBanned, banReason, score } = classifyWallet(s, cexName);
  const closedRois = { length: s.closedCount };
  const staleOpenCount = s.staleOpenCount;
  const byMint = { size: byMintSize };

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

  // A forward-record demotion (smartTrack) blocks re-promotion by this history audit for its full term
  const blocked = db.prepare('SELECT fwd_block_until FROM wallets WHERE address = ? AND is_manual = 0').get(address);
  if (Number(blocked?.fwd_block_until || 0) > nowTs && ['S', 'A', 'CEX'].includes(tier)) {
    db.prepare("UPDATE wallets SET tier = 'WATCH' WHERE address = ?").run(address);
    tier = 'WATCH';
  }

  return { address, tier, role, winrate, medianX, avgHoldMin, avgBetSol, tradesPerDay, pnlSol: Number(realizedPnlSol.toFixed(2)), closedCount: closedRois.length, staleOpenCount, swapsSeen: tradeCount, spanHours: Number(spanHours.toFixed(1)) };
}

/**
 * Full wallet discovery pass per chain — prioritizes biggest pumpers/winners
 * and (on Solana with Helius key) mines top non-LP holders of recent 2x-20x winners.
 */
async function runWalletDiscovery(chain = 'solana', options = {}) {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];
  const settings = getSettings();
  const maxHeliusAudits = Number(options.maxHeliusAudits || 3);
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
  const discoveryEveryMs = Number(process.env.HELIUS_DISCOVERY_MIN || 120) * 60_000;
  // GitHub Actions runs are fresh processes (no memory of the last run): only the even-hour run does Helius discovery
  const heliusDue = process.env.GITHUB_ACTIONS
    ? (new Date().getUTCHours() % 2 === 0 && new Date().getUTCMinutes() < 20)
    : Date.now() - lastHeliusDiscoveryAt >= discoveryEveryMs;
  if (c === 'solana' && settings.heliusApiKey && heliusDue && heliusAvailable('enhanced', 'bulk')) {
    lastHeliusDiscoveryAt = Date.now();
    const staleCutoff = Date.now() - 24 * 3600 * 1000;
    const auditedSet = new Set(
      db.prepare("SELECT address FROM wallets WHERE COALESCE(chain, 'solana') = 'solana' AND (is_banned = 1 OR audited_at >= ? OR COALESCE(source, '') = 'hunt')")
        .all(staleCutoff)
        .map((r) => r.address)
    );

    // 1. Collect BOTH early/active pool traders (catches profit-takers who exited top-20) AND top non-LP holders from winners
    const journalWinners = db.prepare(`
      SELECT DISTINCT j.mint, j.symbol, COALESCE(s.pool_address, '') AS poolAddress
      FROM signal_journal j
      LEFT JOIN signals s ON s.mint = j.mint AND COALESCE(s.chain, 'solana') = 'solana'
      WHERE COALESCE(j.chain, 'solana') = 'solana' AND j.max_x >= 1.8
      ORDER BY j.max_x DESC LIMIT 4
    `).all();
    const winnerMints = [
      ...journalWinners.map((w) => ({ mint: w.mint, symbol: w.symbol, poolAddress: w.poolAddress || '' })),
      ...targetPools.slice(0, 6).map((tp) => ({ mint: tp.mint, symbol: tp.symbol, poolAddress: tp.poolAddress || '' }))
    ];

    const holderCandidates = [];
    const seenCand = new Set();
    const pushCand = (addr, symbol, mint) => {
      if (!addr || auditedSet.has(addr) || seenCand.has(addr)) return;
      seenCand.add(addr);
      holderCandidates.push({ address: addr, symbol, mint });
    };

    for (const [wi, wm] of winnerMints.slice(0, 6).entries()) {
      if (wi < 3) try {
        // Mine early/active traders from Helius Enhanced SWAP history on the pool/mint
        const earlyTraders = await getHeliusPoolEarlyTraders(wm.poolAddress || wm.mint, settings.heliusApiKey, 10);
        for (const tAddr of earlyTraders) pushCand(tAddr, wm.symbol, wm.mint);
      } catch {
        // skip single pool trader error
      }
      try {
        // Mine current top non-LP holders
        const owners = await getHeliusTopHolders(wm.mint, settings.heliusApiKey, 10);
        for (const o of owners) pushCand(o, wm.symbol, wm.mint);
      } catch {
        // skip single mint holder error
      }
    }

    // 2. Prioritize stale (>24h) Tier S / A / CEX wallets for guaranteed daily PnL re-audit
    //    (skip source='hunt': walletHarvest already re-audits them every 24h on 400 txs instead of Helius's 200)
    const staleTierSlots = Math.min(3, Math.max(1, Math.floor(maxHeliusAudits * 0.3)));
    const staleTierWallets = db.prepare(`
      SELECT address, tier FROM wallets
      WHERE COALESCE(chain, 'solana') = 'solana'
        AND is_banned = 0
        AND COALESCE(source, '') != 'hunt'
        AND tier IN ('S', 'A', 'CEX')
        AND (audited_at IS NULL OR audited_at < ?)
      ORDER BY COALESCE(audited_at, 0) ASC, score DESC
      LIMIT ?
    `).all(staleCutoff, staleTierSlots);
    const staleTierMap = new Map(staleTierWallets.map((w) => [w.address, w.tier]));

    // 3. Fallback to existing unaudited wallets in DB (manual imports always audited first!)
    const dbCandidates = db.prepare(`
      SELECT address FROM wallets
      WHERE COALESCE(chain, 'solana') = 'solana' AND is_banned = 0 AND COALESCE(source, '') != 'hunt' AND (audited_at IS NULL OR audited_at < ?)
      ORDER BY is_manual DESC, tokens_hit DESC, total_buy_usd DESC
      LIMIT ?
    `).all(staleCutoff, maxHeliusAudits);
    for (const row of dbCandidates) {
      pushCand(row.address, '', '');
    }

    // Prioritize manually imported unaudited wallets first, then guaranteed stale Tier S/A/CEX re-audits
    const manualUnaudited = new Set(
      db.prepare("SELECT address FROM wallets WHERE COALESCE(chain, 'solana') = 'solana' AND is_manual = 1 AND is_banned = 0 AND (audited_at IS NULL OR audited_at < ?)")
        .all(staleCutoff)
        .map((r) => r.address)
    );
    const prioritizedQueue = [];
    const queuedSet = new Set();
    const enqueue = (item) => {
      if (!item || !item.address || queuedSet.has(item.address)) return;
      queuedSet.add(item.address);
      prioritizedQueue.push(item);
    };
    for (const addr of manualUnaudited) enqueue({ address: addr, symbol: '', mint: '' });
    for (const w of staleTierWallets) enqueue({ address: w.address, symbol: '', mint: '', prevTier: w.tier });
    const keylessCandidates = db.prepare(`
      SELECT address FROM wallets
      WHERE COALESCE(chain, 'solana') = 'solana' AND is_banned = 0 AND audited_at IS NULL AND role LIKE 'Кандидат%'
      ORDER BY score DESC, tokens_hit DESC
      LIMIT 4
    `).all();
    for (const w of keylessCandidates) enqueue({ address: w.address, symbol: '', mint: '' });
    for (const cand of holderCandidates) enqueue(cand);

    let heliusReaudited = 0;
    let heliusDemoted = 0;
    for (const cand of prioritizedQueue.slice(0, maxHeliusAudits)) {
      try {
        const prevTier = cand.prevTier || staleTierMap.get(cand.address) || null;
        const res = await auditWalletWithHelius(cand.address, settings.heliusApiKey);
        if (res) {
          heliusAudited++;
          if (prevTier) {
            heliusReaudited++;
            if (!['S', 'A', 'CEX'].includes(res.tier)) heliusDemoted++;
          }
          if (['S', 'A', 'CEX'].includes(res.tier)) {
            if (!prevTier) heliusPromoted++;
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
    var heliusReauditStats = { heliusReaudited, heliusDemoted };
  }

  const reaudited = typeof heliusReauditStats !== 'undefined' ? heliusReauditStats.heliusReaudited : 0;
  const demoted = typeof heliusReauditStats !== 'undefined' ? heliusReauditStats.heliusDemoted : 0;
  const msg = `[${meta.label}] Поиск кошельков завершен: ${inspected.length} топ-пулов, +${tradesSaved} свопов` +
    (heliusAudited
      ? `, Helius аудит: ${heliusAudited} (новых S/A: +${heliusPromoted}, перепроверено S/A: ${reaudited}, понижено: ${demoted}, бан: ${heliusBanned})`
      : `, кандидатов ${keylessRes.candidatesEvaluated}`);
  addLog('wallets', msg);
  return { chain: c, poolsInspected: inspected.length, tradesSaved, ...keylessRes, heliusAudited, heliusPromoted, heliusReaudited: reaudited, heliusDemoted: demoted, heliusBanned };
}

/**
 * Wallet-First 2.0 (Reverse Tracking):
 * Directly polls latest SWAP buys of our top proven Tier-S/A Solana wallets via Helius,
 * writes them into wallet_trades, and discovers convergent smart buys BEFORE DexScreener trending.
 */
async function scanSmartWalletBuys(chain = 'solana', maxWallets = 10) {
  const c = normalizeChain(chain);
  if (c !== 'solana') return { walletsChecked: 0, buysRecorded: 0, discoveredMints: [], convergentMints: [] };
  const settings = getSettings();
  if (!settings.heliusApiKey) return { walletsChecked: 0, buysRecorded: 0, discoveredMints: [], convergentMints: [] };

  const meta = CHAIN_META[c];
  const topWallets = db.prepare(`
    SELECT address, label, tier, pnl_sol, score, last_sig
    FROM wallets
    WHERE COALESCE(chain, 'solana') = 'solana' AND is_banned = 0 AND tier IN ('S', 'A', 'CEX')
      AND (is_manual = 1 OR audited_at IS NOT NULL)
    ORDER BY is_manual DESC, CASE tier WHEN 'S' THEN 1 WHEN 'CEX' THEN 2 ELSE 3 END, COALESCE(pnl_sol, 0) DESC, score DESC
    LIMIT ?
  `).all(maxWallets);

  if (!topWallets.length) {
    let fwd = null;
    try { fwd = await updateSmartCalls(); } catch { /* best-effort */ }
    return { walletsChecked: 0, buysRecorded: 0, discoveredMints: [], convergentMints: [], fwd };
  }

  const cutoffSec = Math.floor((Date.now() - 6 * 3600 * 1000) / 1000);
  const insertTrade = db.prepare(`
    INSERT OR IGNORE INTO wallet_trades (tx_hash, wallet, mint, symbol, kind, usd_value, mcap_at_trade, ts, chain)
    VALUES (?, ?, ?, ?, ?, ?, 0, ?, 'solana')
  `);
  const updateWalletLast = db.prepare(`
    UPDATE wallets SET last_token_mint = ?, last_seen_at = MAX(COALESCE(last_seen_at, 0), ?)
    WHERE address = ?
  `);

  const buyersByMint = new Map();
  let walletsChecked = 0;
  let buysRecorded = 0;

  for (const w of topWallets) {
    let swaps = [];
    try {
      const sig = await getLatestSignature(w.address, settings.heliusApiKey);
      const prevSig = lastSigByWallet.get(w.address) || w.last_sig || null;
      if (sig && prevSig === sig) continue; // no new activity → no 100-credit fetch
      swaps = await getHeliusWalletSwaps(w.address, settings.heliusApiKey, 50);
      if (sig) { lastSigByWallet.set(w.address, sig); db.prepare('UPDATE wallets SET last_sig = ? WHERE address = ?').run(sig, w.address); }
      walletsChecked++;
    } catch {
      continue;
    }
    if (!swaps.length) continue;

    let newestBuyMint = null;
    let newestBuyTs = 0;

    for (const tx of swaps) {
      const tsSec = Number(tx.timestamp || 0);
      if (tsSec < cutoffSec) continue;
      const tsMs = tsSec * 1000;
      const transfers = tx.tokenTransfers || [];

      let receivedMint = null;
      let receivedAmt = 0;
      let soldMint = null;
      let stableSpent = 0;
      let stableReceived = 0;

      for (const tf of transfers) {
        const mint = tf.mint;
        const amt = Number(tf.tokenAmount || 0);
        if (!mint || !(amt > 0)) continue;
        const isStable = mint === 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v' || mint === 'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB';
        if (tf.toUserAccount === w.address) {
          if (isStable) stableReceived += amt;
          else if (!BLACKLIST_MINTS.has(mint) && !isBlacklistedMint(mint, 'solana')) {
            if (receivedMint !== mint) receivedAmt = 0;
            receivedMint = mint;
            receivedAmt += amt;
          }
        } else if (tf.fromUserAccount === w.address) {
          if (isStable) stableSpent += amt;
          else if (!BLACKLIST_MINTS.has(mint) && !isBlacklistedMint(mint, 'solana')) soldMint = mint;
        }
      }

      const acc = (tx.accountData || []).find((a) => a.account === w.address);
      let solDelta = Number(acc?.nativeBalanceChange || 0) / 1e9;
      for (const a of tx.accountData || []) {
        for (const tb of a.tokenBalanceChanges || []) {
          if (tb.userAccount !== w.address || tb.mint !== WSOL_MINT) continue;
          const raw = tb.rawTokenAmount || {};
          solDelta += Number(raw.tokenAmount || 0) / Math.pow(10, Number(raw.decimals ?? 9));
        }
      }
      const sig = tx.signature || `${w.address}:${tsMs}`;

      if (receivedMint && (solDelta < -0.05 || stableSpent >= 20)) {
        const usdEst = stableSpent >= 20 ? stableSpent : Math.abs(solDelta) * meta.approxNativeUsd;
        if (usdEst >= 50) {
          const info = insertTrade.run(`wf:${sig}:${receivedMint.slice(0, 8)}`, w.address, receivedMint, '', 'buy', Number(usdEst.toFixed(2)), tsMs);
          if (info.changes > 0) buysRecorded++;
          if (solDelta < -0.05) {
            try { recordSmartCall({ wallet: w.address, tier: w.tier, mint: receivedMint, ts: tsMs, solSpent: -solDelta, tokens: receivedAmt }); } catch { /* tracking is best-effort */ }
          }
          if (!buyersByMint.has(receivedMint)) buyersByMint.set(receivedMint, new Set());
          buyersByMint.get(receivedMint).add(w.address);
          if (tsMs > newestBuyTs) {
            newestBuyTs = tsMs;
            newestBuyMint = receivedMint;
          }
        }
      } else if (soldMint && (solDelta > 0.05 || stableReceived >= 20)) {
        const usdEst = stableReceived >= 20 ? stableReceived : Math.abs(solDelta) * meta.approxNativeUsd;
        if (usdEst >= 50) {
          insertTrade.run(`wf:${sig}:${soldMint.slice(0, 8)}`, w.address, soldMint, '', 'sell', Number(usdEst.toFixed(2)), tsMs);
        }
      }
    }

    if (newestBuyMint && newestBuyTs > 0) {
      updateWalletLast.run(newestBuyMint, newestBuyTs, w.address);
    }
  }

  // Forward track record of promoted wallets (resolve open calls, demote the ones that don't deliver)
  let fwd = null;
  try { fwd = await updateSmartCalls(); } catch (e) { addLog('wallets', `Smart forward-track error: ${e.message}`, 'warn'); }
  if (fwd && fwd.demoted) addLog('wallets', `[SOL] Смарты не подтвердились после повышения: понижено ${fwd.demoted}`, 'warn');

  const discoveredMints = [...buyersByMint.keys()];
  const convergentMints = [...buyersByMint.entries()]
    .filter(([, set]) => set.size >= 2)
    .map(([m]) => m);

  if (discoveredMints.length) {
    addLog(
      'wallets',
      `[SOL] Wallet-First 2.0: проверено ${walletsChecked} смартов → ${discoveredMints.length} свежих покупок` +
        (convergentMints.length ? ` (🔥 совпадение 2+ смартов: ${convergentMints.length})` : '')
    );
  }
  return { walletsChecked, buysRecorded, discoveredMints, convergentMints, fwd };
}

/**
 * Check which tracked smart wallets are active inside a token's current pool trades
 * AND recent 6h DB wallet_trades (including Wallet-First 2.0 Helius buys),
 * including live Holding/TP status and Conviction multiple.
 */
function getTokenSmartActivity(mint, organicTrades, chain = 'solana') {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];
  const cleanMint = normalizeAddress(mint, c);

  // Only count manually added, Helius-audited, outcome-proven 2x+ winners, or multi-token Tier S/A wallets
  const activeWallets = db.prepare(`
    SELECT address, label, role, tier, avg_bet_sol, winrate, median_x, is_manual, tokens_hit, audited_at
    FROM wallets
    WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0 AND tier IN ('S', 'A', 'CEX')
      AND (is_manual = 1 OR audited_at IS NOT NULL OR COALESCE(median_x, 0) >= 2.0 OR tokens_hit >= 2)
  `).all(c);

  const walletMap = new Map(activeWallets.map((w) => [normalizeAddress(w.address, c), w]));
  const flows = new Map();
  const freshCutoff = Date.now() - 6 * 3600 * 1000;

  for (const t of organicTrades) {
    if (t.ts && t.ts < freshCutoff) continue;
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

  // Merge recent 6h DB wallet_trades (catches Wallet-First 2.0 Helius buys that scrolled off GeckoTerminal's last 15 trades)
  const dbRecent = db.prepare(`
    SELECT wallet, kind, SUM(usd_value) AS total_usd, MAX(ts) AS last_ts
    FROM wallet_trades
    WHERE mint = ? AND COALESCE(chain, 'solana') = ? AND ts >= ?
    GROUP BY wallet, kind
  `).all(cleanMint, c, Date.now() - 6 * 3600 * 1000);
  for (const r of dbRecent) {
    const wAddr = normalizeAddress(r.wallet, c);
    const info = walletMap.get(wAddr);
    if (!info) continue;
    if (!flows.has(wAddr)) {
      flows.set(wAddr, { info, buyUsd: 0, sellUsd: 0, lastTs: 0, entryPrice: 0 });
    }
    const f = flows.get(wAddr);
    if (r.kind === 'buy') f.buyUsd = Math.max(f.buyUsd, Number(r.total_usd || 0));
    else if (r.kind === 'sell') f.sellUsd = Math.max(f.sellUsd, Number(r.total_usd || 0));
    if (Number(r.last_ts || 0) > f.lastTs) f.lastTs = Number(r.last_ts);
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

function addBulkWallets(rawText, defaultTier = 'A', fallbackChain = 'solana') {
  const text = String(rawText || '').trim();
  if (!text) return { added: 0, solana: 0, bsc: 0, skipped: 0, addresses: [] };

  const tier = ['S', 'A', 'CEX', 'WATCH'].includes(String(defaultTier || '').toUpperCase())
    ? String(defaultTier).toUpperCase()
    : 'A';

  const seen = new Set();
  const parsed = [];
  const lines = text.split(/[\r\n]+/).map((l) => l.trim()).filter(Boolean);

  for (const line of lines) {
    // Support comma/semicolon-separated addresses on one line or "ADDRESS label" / "label ADDRESS"
    const evmMatches = line.match(/0x[a-fA-F0-9]{40}/g) || [];
    const solMatches = line.match(/\b[1-9A-HJ-NP-Za-km-z]{32,44}\b/g) || [];

    if (evmMatches.length + solMatches.length === 1) {
      const addrRaw = evmMatches[0] || solMatches[0];
      const chain = evmMatches[0] ? 'bsc' : 'solana';
      const clean = normalizeAddress(addrRaw, chain);
      if (seen.has(clean)) continue;
      seen.add(clean);
      const restLabel = line
        .replace(addrRaw, '')
        .replace(/[,;|\t—–-]+/g, ' ')
        .trim()
        .slice(0, 32);
      parsed.push({ address: clean, chain, label: restLabel });
    } else {
      for (const a of evmMatches) {
        const clean = normalizeAddress(a, 'bsc');
        if (!seen.has(clean)) { seen.add(clean); parsed.push({ address: clean, chain: 'bsc', label: '' }); }
      }
      for (const a of solMatches) {
        if (a.startsWith('0x')) continue;
        const clean = normalizeAddress(a, 'solana');
        if (!seen.has(clean)) { seen.add(clean); parsed.push({ address: clean, chain: 'solana', label: '' }); }
      }
    }
  }

  const now = Date.now();
  const stmt = db.prepare(`
    INSERT INTO wallets (address, label, role, tier, source, is_manual, is_banned, score, created_at, last_seen_at, chain)
    VALUES (?, ?, 'Imported Smart', ?, 'manual', 1, 0, 82, ?, ?, ?)
    ON CONFLICT(address) DO UPDATE SET
      label = CASE WHEN excluded.label != '' THEN excluded.label ELSE wallets.label END,
      tier = excluded.tier,
      is_manual = 1,
      is_banned = 0,
      ban_reason = NULL,
      chain = excluded.chain
  `);

  let solCount = 0;
  let bscCount = 0;
  const solForAudit = [];

  for (const item of parsed.slice(0, 150)) {
    const label = item.label || `Import ${item.address.slice(0, 6)}..${item.address.slice(-4)}`;
    stmt.run(item.address, label, tier, now, now, item.chain || normalizeChain(fallbackChain));
    if (item.chain === 'bsc') bscCount++;
    else {
      solCount++;
      solForAudit.push(item.address);
    }
  }

  const added = solCount + bscCount;
  if (added > 0) {
    addLog('wallets', `Массовый импорт кошельков: +${added} (SOL: ${solCount}, BNB: ${bscCount}, тир ${tier})`);
    const settings = getSettings();
    if (settings.heliusApiKey && solForAudit.length) {
      // Queue background Helius PnL verification for up to 10 imported Solana wallets
      (async () => {
        for (const addr of solForAudit.slice(0, 10)) {
          try { await auditWalletWithHelius(addr, settings.heliusApiKey); } catch {}
        }
      })();
    }
  }

  return { added, solana: solCount, bsc: bscCount, addresses: parsed.slice(0, 150).map((x) => x.address) };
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
  heliusTxToTrade,
  pickPrimaryTrade,
  summarizeWalletTrades,
  classifyWallet,
  recordOrganicTrades,
  recalculateKeylessWallets,
  auditWalletWithHelius,
  runWalletDiscovery,
  scanSmartWalletBuys,
  getTokenSmartActivity,
  addManualWallet,
  addBulkWallets,
  removeWallet,
  getWalletStatsAndList
};
