const { db, getSettings, addLog } = require('./db');
const { BLACKLIST_MINTS } = require('./config');
const {
  getDexCandidateMints,
  getDexTokensBatch,
  getGeckoSolanaPools,
  getGeckoOhlcv,
  getGeckoPoolTrades,
  getRugCheckReport
} = require('./providers');
const {
  analyzePoolTrades,
  recordOrganicTrades,
  recalculateKeylessWallets,
  getTokenSmartActivity
} = require('./walletEngine');
const { recordSignalToJournal } = require('./journal');

let scanInProgress = false;
let lastScanStats = {
  lastRunAt: null,
  scannedCandidates: 0,
  rejectedDead: 0,
  activeSignals: 0
};

/**
 * Analyze 15m OHLCV candles to determine true local ATH, drawdown, base stabilization, and Staircase vs Reversal structure.
 */
function analyzePriceStructure(ohlcv, currentPrice, currentMcap, settings) {
  if (!ohlcv || ohlcv.length < 4 || !currentPrice) {
    return {
      athMcap: currentMcap,
      drawdownPct: 0,
      baseStatus: 'Мало свечей',
      isBaseStable: false,
      isFallingKnife: false,
      isStaircase: false,
      isReversal: false,
      volWakeupRatio: 1,
      structureScore: 45,
      sparkline: [currentPrice || 1]
    };
  }

  let maxHigh = 0;
  let maxHighIdx = 0;
  for (let i = 0; i < ohlcv.length; i++) {
    const high = Number(ohlcv[i][2] || ohlcv[i][4] || 0);
    if (high > maxHigh) {
      maxHigh = high;
      maxHighIdx = i;
    }
  }

  const ratio = currentPrice > 0 ? maxHigh / currentPrice : 1;
  const athMcap = currentMcap * Math.max(1, ratio);
  const drawdownPct = maxHigh > 0 ? Math.max(0, ((maxHigh - currentPrice) / maxHigh) * 100) : 0;

  // Inspect recent 6 candles (~1.5h) for base stabilization vs falling knife
  const recent = ohlcv.slice(-6);
  const lows = recent.map((c) => Number(c[3] || c[4] || 0));
  const closes = recent.map((c) => Number(c[4] || 0));
  const vols = recent.map((c) => Number(c[5] || 0));
  const recentMin = Math.min(...lows);
  const lastClose = closes[closes.length - 1] || currentPrice;
  const prevClose = closes[closes.length - 2] || lastClose;

  // Falling knife check: current price right at fresh bottom AND last 2 candles bleeding sharply
  const shortDropPct = prevClose > 0 ? ((lastClose - prevClose) / prevClose) * 100 : 0;
  const isFallingKnife = (lastClose <= recentMin * 1.015) && (shortDropPct < -10);

  // Base stabilization: after ATH, at least 3 candles elapsed and current price bounced off local low without breaking down
  const candlesSinceAth = ohlcv.length - 1 - maxHighIdx;
  const isBaseStable = !isFallingKnife && candlesSinceAth >= 3 && (lastClose >= recentMin * 1.03);

  // Volume wakeup: last 2 candles avg vs previous 4 candles avg
  const last2Vol = (vols.slice(-2).reduce((a, b) => a + b, 0)) / Math.max(1, vols.slice(-2).length);
  const prev4Vol = (vols.slice(0, -2).reduce((a, b) => a + b, 0)) / Math.max(1, vols.slice(0, -2).length);
  const volWakeupRatio = prev4Vol > 0 ? Number((last2Vol / prev4Vol).toFixed(2)) : 1;

  // Staircase check: making higher lows over recent 8 candles and not crashed > 40%
  const win8 = ohlcv.slice(-8);
  const firstHalfLow = Math.min(...win8.slice(0, 4).map((c) => Number(c[3] || c[4])));
  const secondHalfLow = Math.min(...win8.slice(4).map((c) => Number(c[3] || c[4])));
  const isStaircase = drawdownPct <= 38 && secondHalfLow > firstHalfLow * 1.03 && !isFallingKnife;

  const isReversal =
    athMcap >= settings.reversalMinPeakMcap &&
    drawdownPct >= settings.reversalMinDrawdown &&
    drawdownPct <= settings.reversalMaxDrawdown &&
    isBaseStable;

  let baseStatus = 'Волатильно';
  if (isFallingKnife) baseStatus = 'Падающий нож';
  else if (isReversal) baseStatus = `База после -${Math.round(drawdownPct)}%`;
  else if (isStaircase) baseStatus = 'Ступеньки вверх';
  else if (isBaseStable) baseStatus = 'Консолидация';

  let structureScore = 50;
  if (isReversal) structureScore = 82 + Math.min(18, Math.round((volWakeupRatio - 1) * 12));
  else if (isStaircase) structureScore = 80 + Math.min(15, Math.round((volWakeupRatio - 1) * 10));
  else if (isBaseStable) structureScore = 66;
  if (isFallingKnife) structureScore = 18;

  // Downsample up to 24 points for clean SVG chart
  const step = Math.max(1, Math.floor(ohlcv.length / 24));
  const sparkline = [];
  for (let i = 0; i < ohlcv.length; i += step) {
    sparkline.push(Number(ohlcv[i][4] || 0));
  }
  if (sparkline[sparkline.length - 1] !== lastClose) sparkline.push(lastClose);

  return {
    athMcap: Number(athMcap.toFixed(0)),
    drawdownPct: Number(drawdownPct.toFixed(1)),
    baseStatus,
    isBaseStable,
    isFallingKnife,
    isStaircase,
    isReversal,
    volWakeupRatio,
    structureScore: Math.max(0, Math.min(100, structureScore)),
    sparkline
  };
}

/**
 * Score a single candidate token across all 4 pillars + Kill-Switch checks.
 */
async function evaluateCandidate(pair, settings, geckoPoolAddr = null) {
  const mint = pair.baseToken.address;
  const symbol = pair.baseToken.symbol || 'UNKNOWN';
  const name = pair.baseToken.name || symbol;
  const poolAddress = geckoPoolAddr || pair.pairAddress;
  const mcap = Number(pair.marketCap || pair.fdv || 0);
  const liquidity = Number(pair.liquidity?.usd || 0);
  const priceUsd = Number(pair.priceUsd || 0);
  const vol5m = Number(pair.volume?.m5 || 0);
  const vol1h = Number(pair.volume?.h1 || 0);
  const vol24h = Number(pair.volume?.h24 || 0);
  const ch1h = Number(pair.priceChange?.h1 || 0);
  const ch6h = Number(pair.priceChange?.h6 || 0);
  const createdMs = Number(pair.pairCreatedAt || 0);
  const ageHours = createdMs > 0 ? Number(((Date.now() - createdMs) / 3600_000).toFixed(1)) : 0;

  // Fetch OHLCV, live pool trades, and RugCheck report
  const [ohlcv, rawTrades, rug] = await Promise.all([
    getGeckoOhlcv(poolAddress, 15, 96),
    getGeckoPoolTrades(poolAddress, 15),
    getRugCheckReport(mint)
  ]);

  const structure = analyzePriceStructure(ohlcv, priceUsd, mcap, settings);
  const tradeFlow = analyzePoolTrades(rawTrades);

  // Fallback CVD to DexScreener 1h buy/sell ratio if GeckoTerminal trades were empty
  if (rawTrades.length === 0) {
    const b1h = Number(pair.txns?.h1?.buys || 0);
    const s1h = Number(pair.txns?.h1?.sells || 0);
    if (b1h + s1h > 0) {
      tradeFlow.cvdPct = Number(((b1h / (b1h + s1h)) * 100).toFixed(1));
      tradeFlow.uniqueBuyers = b1h;
      tradeFlow.uniqueSellers = s1h;
      tradeFlow.avgBuyUsd = b1h > 0 ? Number(((vol1h * (b1h / (b1h + s1h))) / b1h).toFixed(1)) : 0;
    }
  }

  // Feed clean trades into wallet engine (keyless cross-token smart wallet mining)
  if (rawTrades.length) {
    recordOrganicTrades({ mint, symbol, poolAddress, mcap }, tradeFlow);
    recalculateKeylessWallets();
  }
  const smart = getTokenSmartActivity(mint, tradeFlow.organicTrades);

  // Track holder delta vs previous snapshot in SQLite
  const prevSnap = db.prepare(`
    SELECT total_holders FROM token_snapshots
    WHERE mint = ? AND total_holders > 0
    ORDER BY ts ASC LIMIT 1
  `).get(mint);
  const totalHolders = rug?.totalHolders || 0;
  const holdersDelta = prevSnap && totalHolders ? totalHolders - prevSnap.totalHolders : 0;

  db.prepare(`
    INSERT INTO token_snapshots (mint, mcap, price_usd, liquidity, volume_1h, total_holders, ts)
    VALUES (?, ?, ?, ?, ?, ?, ?)
  `).run(mint, mcap, priceUsd, liquidity, vol1h, totalHolders, Date.now());

  // --- Kill-Switch checks (eliminate dead / scam tokens) ---
  const rejectReasons = [];
  if (rug?.mintAuthority) rejectReasons.push('Mint authority active');
  if (rug?.freezeAuthority) rejectReasons.push('Freeze authority active');
  if (rug && rug.top10Pct > settings.maxTop10Pct) rejectReasons.push(`Top10 ${rug.top10Pct}% > ${settings.maxTop10Pct}%`);
  if (structure.isFallingKnife && smart.trackedCount === 0) rejectReasons.push('Падающий нож без базы');
  if (rawTrades.length >= 20 && tradeFlow.cvdPct < 38) rejectReasons.push(`Давление продаж (CVD ${tradeFlow.cvdPct}%)`);
  if (rawTrades.length >= 20 && tradeFlow.uniqueBuyers < 6) rejectReasons.push(`Мало уник. покупателей (${tradeFlow.uniqueBuyers})`);

  // --- 4-Pillar Composite Score (0-100) ---

  // 1. Smart Money Flow (weight 35%)
  let smartScore = 30;
  if (smart.holdingCount >= 3) smartScore = 95;
  else if (smart.holdingCount === 2) smartScore = 88;
  else if (smart.holdingCount === 1) smartScore = 72 + (smart.tierSCount ? 10 : 0);
  else if (smart.trackedCount > 0 && smart.holdingCount === 0) smartScore = 32; // All smarts already exited
  else if (smart.cleanWhales >= 3) smartScore = 68;
  else if (smart.cleanWhales >= 1) smartScore = 52;

  // 2. Volume Quality & CVD (weight 25%)
  let volScore = 35;
  if (rawTrades.length > 0) {
    const cvdPart = Math.max(0, Math.min(45, (tradeFlow.cvdPct - 35) * 1.35));
    const buyersPart = Math.min(35, tradeFlow.uniqueBuyers * 0.9);
    const sizePart = tradeFlow.avgBuyUsd >= 150 ? 20 : tradeFlow.avgBuyUsd >= 70 ? 12 : 4;
    volScore = Math.round(cvdPart + buyersPart + sizePart);
  } else {
    // Fallback to DexScreener buys/sells if trades endpoint returned empty
    const b1h = Number(pair.txns?.h1?.buys || 0);
    const s1h = Number(pair.txns?.h1?.sells || 0);
    const ratio = (b1h + s1h) > 0 ? (b1h / (b1h + s1h)) * 100 : 50;
    volScore = Math.round(Math.min(85, Math.max(25, ratio)));
  }

  // 3. Holder Rotation & Safety (weight 25%)
  let safetyScore = 55;
  if (rug) {
    let sc = 90;
    if (rug.top10Pct > 28) sc -= 28;
    else if (rug.top10Pct > 22) sc -= 14;
    else if (rug.top10Pct > 16) sc -= 5;

    if (rug.creatorPct === 0) sc += 8; // Clean CTO
    else if (rug.creatorPct > 3) sc -= 20;

    if (rug.insidersCount > 30) sc -= 18;
    else if (rug.insidersCount > 12) sc -= 8;

    if (totalHolders >= 1000) sc += 6;
    else if (totalHolders < 250) sc -= 12;

    if (holdersDelta > 0) sc += 5;
    safetyScore = Math.max(10, Math.min(100, sc));
  }

  // 4. Price Structure (weight 15%)
  const structScore = structure.structureScore;

  const compositeScore = Math.max(
    0,
    Math.min(
      100,
      Math.round(smartScore * 0.35 + volScore * 0.25 + safetyScore * 0.25 + structScore * 0.15)
    )
  );

  // Stream classification (Wallet-First requires at least 1 smart still HOLDING)
  let stream = 'reversal';
  let streamLabel = 'Reversal -60..80%';
  if (smart.holdingCount >= 2 && structure.isReversal) {
    stream = 'wallet';
    streamLabel = 'Wallet-First + Reversal';
  } else if (smart.holdingCount >= 1) {
    stream = 'wallet';
    streamLabel = structure.isReversal ? 'Wallet-First + Reversal' : 'Wallet-First';
  } else if (structure.isStaircase) {
    stream = 'staircase';
    streamLabel = 'Staircase';
  } else if (!structure.isReversal) {
    stream = 'staircase';
    streamLabel = 'Mid-Cap Pulse';
  }

  const status = rejectReasons.length ? 'REJECTED' : 'ACTIVE';
  const payload = {
    pillars: [
      { name: 'Smart Money Flow (35%)', val: smartScore, color: 'var(--success)' },
      { name: 'Качество объема & CVD (25%)', val: volScore, color: 'var(--info)' },
      { name: 'Холдеры & Анти-бандл (25%)', val: safetyScore, color: 'var(--chart-3)' },
      { name: 'Структура базы / Тренд (15%)', val: structScore, color: 'var(--warning)' }
    ],
    sparkline: structure.sparkline,
    volWakeupRatio: structure.volWakeupRatio,
    walletsInside: smart.inside,
    risks: rug?.risks || [],
    dexUrl: pair.url || `https://dexscreener.com/solana/${mint}`,
    socials: pair.info?.socials || []
  };

  const now = Date.now();
  db.prepare(`
    INSERT INTO signals (
      mint, pool_address, symbol, name, dex_id, stream, stream_label, score,
      mcap, ath_mcap, drawdown_pct, liquidity, volume_5m, volume_1h, volume_24h,
      price_usd, price_change_1h, price_change_6h, age_hours,
      cvd_pct, unique_buyers, unique_sellers, avg_buy_usd, wash_filtered,
      top10_pct, total_holders, holders_delta, dev_status, insiders_count, rug_score,
      base_status, smart_wallets_count, smart_summary, status, reject_reason, payload_json,
      first_seen_at, updated_at
    ) VALUES (
      ?, ?, ?, ?, ?, ?, ?, ?,
      ?, ?, ?, ?, ?, ?, ?,
      ?, ?, ?, ?,
      ?, ?, ?, ?, ?,
      ?, ?, ?, ?, ?, ?,
      ?, ?, ?, ?, ?, ?,
      ?, ?
    )
    ON CONFLICT(mint) DO UPDATE SET
      pool_address = excluded.pool_address,
      symbol = excluded.symbol,
      name = excluded.name,
      dex_id = excluded.dex_id,
      stream = excluded.stream,
      stream_label = excluded.stream_label,
      score = excluded.score,
      mcap = excluded.mcap,
      ath_mcap = MAX(COALESCE(signals.ath_mcap, 0), excluded.ath_mcap),
      drawdown_pct = excluded.drawdown_pct,
      liquidity = excluded.liquidity,
      volume_5m = excluded.volume_5m,
      volume_1h = excluded.volume_1h,
      volume_24h = excluded.volume_24h,
      price_usd = excluded.price_usd,
      price_change_1h = excluded.price_change_1h,
      price_change_6h = excluded.price_change_6h,
      age_hours = excluded.age_hours,
      cvd_pct = excluded.cvd_pct,
      unique_buyers = excluded.unique_buyers,
      unique_sellers = excluded.unique_sellers,
      avg_buy_usd = excluded.avg_buy_usd,
      wash_filtered = excluded.wash_filtered,
      top10_pct = excluded.top10_pct,
      total_holders = excluded.total_holders,
      holders_delta = excluded.holders_delta,
      dev_status = excluded.dev_status,
      insiders_count = excluded.insiders_count,
      rug_score = excluded.rug_score,
      base_status = excluded.base_status,
      smart_wallets_count = excluded.smart_wallets_count,
      smart_summary = excluded.smart_summary,
      status = excluded.status,
      reject_reason = excluded.reject_reason,
      payload_json = excluded.payload_json,
      updated_at = excluded.updated_at
  `).run(
    mint, poolAddress, symbol, name, pair.dexId || 'solana', stream, streamLabel, compositeScore,
    mcap, structure.athMcap, structure.drawdownPct, liquidity, vol5m, vol1h, vol24h,
    priceUsd, ch1h, ch6h, ageHours,
    tradeFlow.cvdPct, tradeFlow.uniqueBuyers, tradeFlow.uniqueSellers, tradeFlow.avgBuyUsd, tradeFlow.washFilteredCount,
    rug?.top10Pct ?? -1, totalHolders, holdersDelta, rug?.devStatus || 'Unknown', rug?.insidersCount || 0, rug?.scoreNorm ?? -1,
    structure.baseStatus, smart.trackedCount, smart.summary, status, rejectReasons.join('; ') || null, JSON.stringify(payload),
    now, now
  );

  // Auto-record ALL discovered ACTIVE signals into history with full factor snapshot
  if (status === 'ACTIVE') {
    recordSignalToJournal({
      mint,
      symbol,
      stream,
      streamLabel,
      score: compositeScore,
      mcap,
      priceUsd,
      smartWalletsCount: smart.trackedCount,
      factors: {
        drawdownPct: structure.drawdownPct,
        cvdPct: tradeFlow.cvdPct,
        uniqueBuyers: tradeFlow.uniqueBuyers,
        top10Pct: rug?.top10Pct ?? -1,
        devStatus: rug?.devStatus || 'Unknown',
        baseStatus: structure.baseStatus,
        insidersCount: rug?.insidersCount || 0,
        liquidity
      }
    });
  }

  return { mint, symbol, score: compositeScore, status, rejectReasons };
}

/**
 * Main market scan cycle: collects candidates from DexScreener + GeckoTerminal + tracked wallets,
 * pre-filters to the mid-cap target zone ($80K-$1.2M), and deeply evaluates top candidates.
 */
async function runMarketScan() {
  if (scanInProgress) {
    return { skipped: true, reason: 'Scan already in progress' };
  }
  scanInProgress = true;
  const settings = getSettings();
  const startedAt = Date.now();
  addLog('scanner', `Старт сканирования рынка (MCap $${Math.round(settings.minMcap / 1000)}K–$${Math.round(settings.maxMcap / 1000)}K, Liq ≥ $${Math.round(settings.minLiquidity / 1000)}K)...`);

  try {
    const [dexMints, geckoPools] = await Promise.all([
      getDexCandidateMints(),
      getGeckoSolanaPools()
    ]);

    // Also include mints recently touched by tracked smart wallets
    const smartMints = db.prepare(`
      SELECT DISTINCT last_token_mint AS mint FROM wallets
      WHERE is_banned = 0 AND tier IN ('S', 'A', 'CEX') AND last_token_mint IS NOT NULL AND last_token_mint != ''
      ORDER BY last_seen_at DESC LIMIT 20
    `).all().map((r) => r.mint);

    const allMints = [...new Set([
      ...smartMints,
      ...geckoPools.map((p) => p.mint),
      ...dexMints
    ])].filter((m) => m && !BLACKLIST_MINTS.has(m));

    const dexMap = await getDexTokensBatch(allMints);

    // Pre-filter to target mid-cap zone before hitting rate-limited OHLCV/trades/RugCheck endpoints
    const preFiltered = [];
    let rejectedPre = 0;

    for (const pair of dexMap.values()) {
      const mcap = Number(pair.marketCap || pair.fdv || 0);
      const liq = Number(pair.liquidity?.usd || 0);
      const vol1h = Number(pair.volume?.h1 || 0);
      const ageMin = pair.pairCreatedAt ? (Date.now() - Number(pair.pairCreatedAt)) / 60000 : 9999;

      if (
        mcap < settings.minMcap ||
        mcap > settings.maxMcap ||
        liq < settings.minLiquidity ||
        vol1h < settings.minVolume1h ||
        ageMin < settings.minAgeMinutes
      ) {
        rejectedPre++;
        continue;
      }
      preFiltered.push(pair);
    }

    const geckoPoolByMint = new Map(geckoPools.map((p) => [p.mint, p.poolAddress]));

    // Prioritize by 1h volume & smart-wallet overlap, evaluate up to 8 candidates per cycle cleanly
    preFiltered.sort((a, b) => Number(b.volume?.h1 || 0) - Number(a.volume?.h1 || 0));
    const batch = preFiltered.slice(0, 8);

    let activeCount = 0;
    let rejectedKill = 0;

    for (const pair of batch) {
      try {
        const res = await evaluateCandidate(pair, settings, geckoPoolByMint.get(pair.baseToken.address) || null);
        if (res.status === 'ACTIVE') activeCount++;
        else rejectedKill++;
      } catch (err) {
        addLog('scanner', `Ошибка анализа ${pair.baseToken?.symbol}: ${err.message}`, 'warn');
      }
    }

    // Refresh keyless wallet tiers after ingesting new pool trades
    recalculateKeylessWallets();

    lastScanStats = {
      lastRunAt: Date.now(),
      durationSec: Number(((Date.now() - startedAt) / 1000).toFixed(1)),
      totalDiscovered: dexMap.size,
      preFilteredCount: preFiltered.length,
      evaluatedCount: batch.length,
      rejectedDead: rejectedPre + rejectedKill,
      activeSignals: activeCount
    };

    addLog(
      'scanner',
      `Скан завершен за ${lastScanStats.durationSec}с: найдено ${dexMap.size} пар → в диапазоне ${preFiltered.length} → разобрано ${batch.length} (живых: ${activeCount}, отсеяно: ${rejectedKill})`
    );
    return lastScanStats;
  } finally {
    scanInProgress = false;
  }
}

function getRadarSignals(filter = 'all', includeRejected = false) {
  const cutoff = Date.now() - 12 * 3600 * 1000;
  let sql = `SELECT * FROM signals WHERE updated_at >= ?`;
  const params = [cutoff];
  if (!includeRejected) {
    sql += ` AND status = 'ACTIVE'`;
  }
  if (filter !== 'all') {
    sql += ` AND stream = ?`;
    params.push(filter);
  }
  sql += ` ORDER BY status ASC, score DESC, updated_at DESC LIMIT 40`;

  const rows = db.prepare(sql).all(...params).map((r) => {
    let payload = {};
    try { payload = JSON.parse(r.payload_json || '{}'); } catch {}
    return { ...r, ...payload, payload_json: undefined };
  });

  const rejected24h = db.prepare(`
    SELECT COUNT(*) AS cnt FROM signals WHERE status = 'REJECTED' AND updated_at >= ?
  `).get(Date.now() - 24 * 3600 * 1000)?.cnt || 0;

  return {
    signals: rows,
    scanInProgress,
    stats: {
      ...lastScanStats,
      rejected24h: rejected24h + (lastScanStats.rejectedDead || 0)
    }
  };
}

function extractSolanaAddress(input) {
  const s = String(input || '').trim();
  const matches = s.match(/[1-9A-HJ-NP-Za-km-z]{32,44}/g);
  if (!matches || !matches.length) return null;
  // Prefer the last valid base58 segment (works for URLs like dexscreener.com/solana/<addr> or gmgn.ai/sol/token/<addr>)
  return matches[matches.length - 1];
}

/**
 * On-demand check for ANY user-provided Solana token CA or pool/DexScreener/GMGN URL.
 * Runs the full 4-pillar analysis (OHLCV + trades + RugCheck + smart wallets) regardless of mid-cap range.
 */
async function checkSingleToken(rawInput) {
  const addr = extractSolanaAddress(rawInput);
  if (!addr) {
    throw new Error('Не найден корректный Solana CA (вставь адрес токена или ссылку DexScreener/GMGN)');
  }

  const settings = getSettings();
  let pair = null;
  const dexMap = await getDexTokensBatch([addr]);
  pair = dexMap.get(addr) || [...dexMap.values()][0] || null;

  // Fallback: user may have pasted a pool/pair address from DexScreener URL
  if (!pair) {
    try {
      const res = await fetch(`https://api.dexscreener.com/latest/dex/pairs/solana/${addr}`);
      if (res.ok) {
        const data = await res.json();
        const pairs = Array.isArray(data?.pairs) ? data.pairs : (data?.pair ? [data.pair] : []);
        pair = pairs.find((p) => p?.chainId === 'solana' && p?.baseToken?.address) || null;
      }
    } catch {}
  }

  if (!pair || !pair.baseToken?.address) {
    throw new Error('Токен не найден на DexScreener (Solana). Проверь адрес CA.');
  }

  const res = await evaluateCandidate(pair, settings, pair.pairAddress || null);
  recalculateKeylessWallets();

  const row = db.prepare(`SELECT * FROM signals WHERE mint = ?`).get(res.mint);
  let signal = null;
  if (row) {
    let payload = {};
    try { payload = JSON.parse(row.payload_json || '{}'); } catch {}
    signal = { ...row, ...payload, payload_json: undefined };
  }

  addLog('scanner', `Ручная проверка $${res.symbol} (${res.mint.slice(0, 5)}..): Score ${res.score}/100 (${res.status})`);
  return signal;
}

module.exports = {
  runMarketScan,
  getRadarSignals,
  checkSingleToken,
  isScanRunning: () => scanInProgress
};
