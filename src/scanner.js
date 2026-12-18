const { db, getSettings, addLog } = require('./db');
const { CHAIN_META, normalizeChain, isEvmChain, normalizeAddress, isBlacklistedMint } = require('./config');
const {
  getDexCandidateMints,
  getDexTokensBatch,
  getGeckoPools,
  getGeckoOhlcv,
  getGeckoPoolTrades,
  getTokenSecurityReport
} = require('./providers');
const {
  analyzePoolTrades,
  recordOrganicTrades,
  recalculateKeylessWallets,
  getTokenSmartActivity
} = require('./walletEngine');
const { recordSignalToJournal } = require('./journal');
const { maybeOpenPaperTrade } = require('./paperTrader');

const scanInProgressByChain = { solana: false, bsc: false, eth: false };
const lastScanStatsByChain = {
  solana: { lastRunAt: null, scannedCandidates: 0, rejectedDead: 0, activeSignals: 0 },
  bsc: { lastRunAt: null, scannedCandidates: 0, rejectedDead: 0, activeSignals: 0 },
  eth: { lastRunAt: null, scannedCandidates: 0, rejectedDead: 0, activeSignals: 0 }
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

  const recent = ohlcv.slice(-6);
  const lows = recent.map((c) => Number(c[3] || c[4] || 0));
  const closes = recent.map((c) => Number(c[4] || 0));
  const vols = recent.map((c) => Number(c[5] || 0));
  const recentMin = Math.min(...lows);
  const lastClose = closes[closes.length - 1] || currentPrice;
  const prevClose = closes[closes.length - 2] || lastClose;

  const shortDropPct = prevClose > 0 ? ((lastClose - prevClose) / prevClose) * 100 : 0;
  const isFallingKnife = (lastClose <= recentMin * 1.015) && (shortDropPct < -10);

  const candlesSinceAth = ohlcv.length - 1 - maxHighIdx;
  const isBaseStable = !isFallingKnife && candlesSinceAth >= 3 && (lastClose >= recentMin * 1.03);

  const last2Vol = (vols.slice(-2).reduce((a, b) => a + b, 0)) / Math.max(1, vols.slice(-2).length);
  const prev4Vol = (vols.slice(0, -2).reduce((a, b) => a + b, 0)) / Math.max(1, vols.slice(0, -2).length);
  const volWakeupRatio = prev4Vol > 0 ? Number((last2Vol / prev4Vol).toFixed(2)) : 1;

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

  const step = Math.max(1, Math.floor(ohlcv.length / 24));
  const sparkline = [];
  for (let i = 0; i < ohlcv.length; i += step) {
    sparkline.push(Number(ohlcv[i][4] || 0));
  }
  if (sparkline[sparkline.length - 1] !== lastClose) sparkline.push(lastClose);

  // Painted staircase: a volume bot walks the price up in tiny steps with no pullbacks at all. Organic
  // uptrends always retrace. Every such call in the journal (QRL x2, AU79, ACR — 2026-12-09) ended in a rug.
  let upSteps = 0;
  let maxPullback = 0;
  let runPeak = sparkline[0] || 0;
  for (let i = 1; i < sparkline.length; i++) {
    if (sparkline[i] > sparkline[i - 1]) upSteps++;
    runPeak = Math.max(runPeak, sparkline[i]);
    if (runPeak > 0) maxPullback = Math.max(maxPullback, 1 - sparkline[i] / runPeak);
  }
  const upShare = sparkline.length > 1 ? upSteps / (sparkline.length - 1) : 0;
  const totalRise = sparkline[0] > 0 ? lastClose / sparkline[0] - 1 : 0;
  const isPaintedStaircase = sparkline.length >= 15 && upShare >= 0.9 && maxPullback < 0.04 && totalRise >= 0.3;

  return {
    athMcap: Number(athMcap.toFixed(0)),
    drawdownPct: Number(drawdownPct.toFixed(1)),
    baseStatus,
    isBaseStable,
    isFallingKnife,
    isStaircase,
    isPaintedStaircase,
    paintedUpShare: Number(upShare.toFixed(2)),
    isReversal,
    volWakeupRatio,
    structureScore: Math.max(0, Math.min(100, structureScore)),
    sparkline
  };
}

/**
 * Score a single candidate token across all 4 pillars + Chain-Specific Kill-Switch checks.
 */
async function evaluateCandidate(pair, settings, geckoPoolAddr = null, chain = 'solana', opts = {}) {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];
  const mint = normalizeAddress(pair.baseToken.address, c);
  const symbol = pair.baseToken.symbol || 'UNKNOWN';
  const name = pair.baseToken.name || symbol;
  const poolAddress = normalizeAddress(geckoPoolAddr || pair.pairAddress, c);
  const mcap = Number(pair.marketCap || pair.fdv || 0);
  const liquidity = Number(pair.liquidity?.usd || 0);
  const priceUsd = Number(pair.priceUsd || 0);
  const vol5m = Number(pair.volume?.m5 || 0);
  const vol1h = Number(pair.volume?.h1 || 0);
  const vol6h = Number(pair.volume?.h6 || 0);
  const vol24h = Number(pair.volume?.h24 || 0);
  const ch5m = Number(pair.priceChange?.m5 || 0);
  const ch1h = Number(pair.priceChange?.h1 || 0);
  const ch6h = Number(pair.priceChange?.h6 || 0);
  const createdMs = Number(pair.pairCreatedAt || 0);
  const ageHours = createdMs > 0 ? Number(((Date.now() - createdMs) / 3600_000).toFixed(1)) : 0;

  const [ohlcv, rawTrades, sec] = await Promise.all([
    getGeckoOhlcv(poolAddress, 15, 96, c),
    getGeckoPoolTrades(poolAddress, 15, c),
    getTokenSecurityReport(mint, c)
  ]);

  const structure = analyzePriceStructure(ohlcv, priceUsd, mcap, settings);
  const tradeFlow = analyzePoolTrades(rawTrades);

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

  if (rawTrades.length && c !== 'eth') {
    recordOrganicTrades({ mint, symbol, poolAddress, mcap }, tradeFlow, c);
  }
  const smart = c === 'eth'
    ? { trackedCount: 0, holdingCount: 0, tierSCount: 0, cleanWhales: 0, inside: [], summary: 'Наблюдение (без смартов)' }
    : getTokenSmartActivity(mint, tradeFlow.organicTrades, c);

  const prevSnap = db.prepare(`
    SELECT total_holders FROM token_snapshots
    WHERE mint = ? AND COALESCE(chain, 'solana') = ? AND total_holders > 0
    ORDER BY ts ASC LIMIT 1
  `).get(mint, c);
  const totalHolders = sec?.totalHolders || 0;
  const holdersDelta = prevSnap && totalHolders ? totalHolders - prevSnap.totalHolders : 0;

  db.prepare(`
    INSERT INTO token_snapshots (mint, mcap, price_usd, liquidity, volume_1h, total_holders, ts, chain)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  `).run(mint, mcap, priceUsd, liquidity, vol1h, totalHolders, Date.now(), c);

  // --- Kill-Switch checks (eliminate dead / scam / honeypot / tax-farm / wash-bot tokens) ---
  const isEvm = isEvmChain(c);
  const rejectReasons = [];
  const priceChange24h = Number(pair.priceChange?.h24 || 0);
  if (isEvm) {
    if (sec?.isHoneypot) rejectReasons.push('Honeypot (нельзя продать)');
    if (sec?.hpSiphoned > 0) rejectReasons.push(`Слив балансов холдеров (${sec.hpSiphoned} кош. — Honeypot.is)`);
    if (sec && sec.hpFailedHolders >= 3 && sec.hpFailedHolders > sec.hpSuccessHolders) {
      rejectReasons.push(`Холдеры не могут продать (${sec.hpFailedHolders} fail / ${sec.hpSuccessHolders} ok)`);
    }
    if (sec?.ownerCanChangeBalance) rejectReasons.push('Owner может менять балансы');
    if (sec?.hiddenOwner) rejectReasons.push('Скрытый владелец (фейк renounce)');
    if (sec?.canTakeBack) rejectReasons.push('Может вернуть права владельца');
    if (sec?.transferPausable) rejectReasons.push('Торги можно поставить на паузу');
    if (sec?.cannotSellAll) rejectReasons.push('Нельзя продать 100% токенов');
    if (sec && (sec.buyTax > 5 || sec.sellTax > 5 || (sec.buyTax + sec.sellTax) >= 6)) {
      rejectReasons.push(`Налог-ферма ${sec.buyTax}%/${sec.sellTax}%`);
    }
    if (sec?.isMintable) rejectReasons.push('Mintable контракт');
    if (sec?.isProxy) rejectReasons.push('Proxy контракт');
    if (sec?.isBlacklisted) rejectReasons.push('Blacklist функция');
    if (c === 'eth') {
      const isEthV4 = String(poolAddress || '').length === 66
        || (Array.isArray(pair.labels) && pair.labels.some((l) => String(l).toLowerCase() === 'v4'));
      if (isEthV4) rejectReasons.push('Uniswap v4 пул (не проверяется Honeypot.is, риск hook/скама)');
      if (!sec || !sec.hpSimulated) rejectReasons.push('Нет симуляции продажи Honeypot.is');
      if (sec && !sec.openSource) rejectReasons.push('Закрытый исходный код контракта');
      const liqBase = Number(pair.liquidity?.base || 0);
      const totalSupply = Number(sec?.totalSupply || 0);
      if (totalSupply > 0 && liqBase > 0) {
        const poolSupplyPct = (liqBase / totalSupply) * 100;
        if (poolSupplyPct < 3) {
          rejectReasons.push(`Мало токенов в пуле (${poolSupplyPct.toFixed(1)}% < 3% саплая — риск бот-фермы)`);
        }
      }
      if (mcap > 0 && liquidity >= mcap * 0.85) {
        rejectReasons.push(`Подставной пул: ликвидность $${Math.round(liquidity / 1000)}K ≈ капе $${Math.round(mcap / 1000)}K`);
      }
      if (priceChange24h >= 10000) {
        rejectReasons.push(`Аномальный вертикальный памп (+${Math.round(priceChange24h)}% за 24ч)`);
      }
      if (!opts.manualCheck) {
        if (ageHours > 0 && ageHours < 3) rejectReasons.push('Свежая пара (<3ч) — жёсткий фильтр ETH');
        if (structure.drawdownPct > 65 && !structure.isReversal) rejectReasons.push(`Глубокий слив (${Math.round(structure.drawdownPct)}% > 65%)`);
      }
    }
  } else {
    if (sec?.mintAuthority) rejectReasons.push('Mint authority active');
    if (sec?.freezeAuthority) rejectReasons.push('Freeze authority active (чёрный список)');
    if (Array.isArray(sec?.dangerousExtensions) && sec.dangerousExtensions.length) {
      rejectReasons.push(`Token-2022 опасные права (${sec.dangerousExtensions.join(', ')})`);
    }
    if (Number(sec?.transferFeePct || 0) > 5) {
      rejectReasons.push(`Token-2022 налог ${sec.transferFeePct}%`);
    }
    // Staged pool (AU79/ACR/QRL family, 2026-12-10): a real pump.fun migration starts at liq/MCap ≈ 0.4 and only
    // falls as price rises, so liquidity ≥ 0.8 × MCap means a hand-made pool. Journal: 9 such entries, 9 ended in a rug.
    if (mcap > 0 && liquidity >= mcap * 0.8) {
      rejectReasons.push(`Подставной пул: ликвидность $${Math.round(liquidity / 1000)}K ≥ капы $${Math.round(mcap / 1000)}K`);
    }
    // pump.fun burns LP on migration; unlocked LP on a PumpSwap pool = a manually created pool the owner can pull
    const lpUnlocked = (sec?.risks || []).find((r) => /LP Unlocked/i.test(r?.name || ''));
    if (pair.dexId === 'pumpswap' && lpUnlocked && parseFloat(lpUnlocked.value) >= 50) {
      rejectReasons.push(`LP не сожжён (${lpUnlocked.value}) — пул можно вытащить`);
    }
  }
  const farmReason = checkRugFarmKillSwitch(mint, pair, c);
  if (farmReason) rejectReasons.push(farmReason);
  // Hourly volume dozens of times the MCap = bots trading with themselves (live tokens stay < 5x)
  if (mcap > 0 && vol1h / mcap >= 15) {
    rejectReasons.push(`Wash-бот объем (Vol1h/MCap ${Math.round(vol1h / mcap)}x)`);
  }
  if (structure.isPaintedStaircase) {
    rejectReasons.push(`Нарисованная лесенка: ${Math.round(structure.paintedUpShare * 100)}% свечей вверх без откатов (бот-объём)`);
  }
  if (liquidity > 0 && vol24h / liquidity >= 120) {
    rejectReasons.push(`Wash-бот объем (Vol24h/Liq ${Math.round(vol24h / liquidity)}x)`);
  }
  if (structure.drawdownPct >= 92 || ch6h <= -80 || priceChange24h <= -90) {
    rejectReasons.push(`Slow-rug / краш (${Math.round(Math.min(-structure.drawdownPct, ch6h, priceChange24h))}%)`);
  }
  if (sec && sec.top10Pct >= 0 && sec.top10Pct > settings.maxTop10Pct) {
    rejectReasons.push(`Top10 ${sec.top10Pct}% > ${settings.maxTop10Pct}%`);
  }
  if (structure.isFallingKnife && smart.holdingCount === 0) rejectReasons.push('Падающий нож без базы');
  const minEvalVol1h = c === 'bsc' ? 4000 : 3000;
  if (vol1h < minEvalVol1h) rejectReasons.push(`Мёртвый объём (Vol1h $${Math.round(vol1h)} < $${Math.round(minEvalVol1h / 1000)}K)`);
  if (rawTrades.length >= 20 && tradeFlow.cvdPct < 38) rejectReasons.push(`Давление продаж (CVD ${tradeFlow.cvdPct}%)`);
  if (rawTrades.length >= 20 && tradeFlow.uniqueBuyers < 6) rejectReasons.push(`Мало уник. покупателей (${tradeFlow.uniqueBuyers})`);

  // --- 4-Pillar Composite Score (0-100) ---

  // 1. Smart Money Flow (weight 35%)
  let smartScore = 30;
  if (smart.holdingCount >= 3) smartScore = 95;
  else if (smart.holdingCount === 2) smartScore = 88;
  else if (smart.holdingCount === 1) smartScore = 72 + (smart.tierSCount ? 10 : 0);
  else if (smart.trackedCount > 0 && smart.holdingCount === 0) smartScore = 32;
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
    const b1h = Number(pair.txns?.h1?.buys || 0);
    const s1h = Number(pair.txns?.h1?.sells || 0);
    const ratio = (b1h + s1h) > 0 ? (b1h / (b1h + s1h)) * 100 : 50;
    volScore = Math.round(Math.min(85, Math.max(25, ratio)));
  }

  // 3. Holder Rotation & Contract Safety (weight 25%)
  let safetyScore = 55;
  if (sec) {
    let sc = 90;
    if (sec.top10Pct >= 0) {
      if (sec.top10Pct > 28) sc -= 28;
      else if (sec.top10Pct > 22) sc -= 14;
      else if (sec.top10Pct > 16) sc -= 5;
    }

    if (isEvm) {
      if (sec.isHoneypot || sec.ownerCanChangeBalance) sc = 5;
      if (sec.hiddenOwner) sc -= 35;
      if (sec.canTakeBack) sc -= 25;
      if (sec.transferPausable || sec.cannotSellAll) sc -= 30;
      if (sec.slippageModifiable) sc -= 16;
      if (sec.buyTax === 0 && sec.sellTax === 0) sc += 6;
      else if (sec.sellTax > 5 || sec.buyTax > 5) sc -= 22;
      else sc -= 8;
      if (sec.ownerRenounced) sc += 6;
      else sc -= 10;
      if (!sec.openSource) sc -= 18;
      if (sec.creatorPct > 3) sc -= 18;
    } else {
      if (sec.creatorPct === 0) sc += 8;
      else if (sec.creatorPct > 3) sc -= 20;
      if (sec.insidersCount > 30) sc -= 18;
      else if (sec.insidersCount > 12) sc -= 8;
    }

    if (totalHolders >= 1000) sc += 6;
    else if (totalHolders > 0 && totalHolders < 250) sc -= 12;

    if (holdersDelta > 0) sc += 5;
    safetyScore = Math.max(10, Math.min(100, sc));
  }

  // 4. Price Structure (weight 15%)
  const structScore = structure.structureScore;

  // 5. Data-driven Mid-Cap Edge modifier (calibrated on live journal_path SL/TP backtest):
  //    Solana & ETH: mature pairs (>=3h) on healthy pullback (DD 15–55%) in $150k–$600k have 0% instant rugs & +31..40%/trade EV;
  //            veteran revivals (>=14d old cults regaining volume / higher lows, e.g. Punch 17.5x, PENGUIN 3.5x) have 0% rugs
  //            and shallow ~-22% median drawdown; fresh pairs (<3h) near ATH (<15% DD) have 65% instant rugs & -21%/trade EV.
  //    BSC:    <$250k with >=2 smart wallets has 33% 2x+ and 10% rugs; >=$250k has 3.8% 2x+.
  let edgeDelta = 0;
  let edgeTag = null;
  let isVeteranRevival = false;
  const dd = Number(structure.drawdownPct || 0);
  const volSpike24h = vol24h > 0 ? vol1h / (vol24h / 24) : 0;
  if (c === 'solana' || c === 'eth') {
    const revivalMinVol1h = c === 'eth' ? 4000 : 12000;
    const hasRevivalMomentum = structure.isStaircase
      || Number(structure.volWakeupRatio || 0) >= 1.35
      || (volSpike24h >= 2.0 && vol1h >= revivalMinVol1h);
    isVeteranRevival = ageHours >= 14 * 24
      && mcap >= 100000 && mcap <= 850000
      && !structure.isFallingKnife
      && ((dd >= 15 && dd <= 55) || (structure.isStaircase && dd <= 55))
      && hasRevivalMomentum;

    if (ageHours > 0 && ageHours < 3 && dd < 15) {
      edgeDelta = -16;
      edgeTag = '⚠️ Свежак у ATH (<3ч)';
    } else if (ageHours > 0 && ageHours < 3) {
      edgeDelta = -8;
      edgeTag = '⚠️ Свежая пара (<3ч)';
    } else {
      if (ageHours >= 3) edgeDelta += 8;
      if (dd >= 15 && dd <= 55 && !structure.isFallingKnife) {
        edgeDelta += 8;
        if (mcap >= 150000 && mcap <= 600000) edgeDelta += 5;
      } else if (dd < 15 && !isVeteranRevival) {
        edgeDelta -= 6;
      } else if (dd > 55 && !structure.isReversal) {
        edgeDelta -= 12;
      }
      if (isVeteranRevival) {
        edgeDelta += 6;
        const ageDays = Math.round(ageHours / 24);
        const wakeMult = Math.max(Number(structure.volWakeupRatio || 0), volSpike24h);
        const wakeTxt = wakeMult >= 1.2 ? ` • объём ×${wakeMult.toFixed(1)}` : '';
        edgeTag = `🧟 Воскрешение (${ageDays}д${wakeTxt})`;
      } else if (ageHours >= 3 && dd >= 15 && dd <= 55 && !structure.isFallingKnife) {
        edgeTag = mcap >= 150000 && mcap <= 600000 ? '🔥 Зрелый откат ($150–600K)' : '✅ Зрелый откат';
      } else if (dd > 55) {
        edgeTag = '⚠️ Глубокий слив >55%';
      } else if (dd < 15) {
        edgeTag = '⚠️ Около ATH';
      }
    }
  } else if (c === 'bsc') {
    if (mcap > 0 && mcap < 250000) edgeDelta += 6;
    else if (mcap >= 250000 && smart.holdingCount < 2) edgeDelta -= 12;
    if (smart.holdingCount >= 2) edgeDelta += 6;
    else if (smart.holdingCount === 0) edgeDelta -= 6;

    if (mcap > 0 && mcap < 250000 && smart.holdingCount >= 2) edgeTag = '🔥 BSC <$250K + смарты';
    else if (mcap >= 250000) edgeTag = '⚠️ BSC >$250K';
  }

  // On ETH observer mode (no wallet tracking), rebalance weights so smartScore=30 doesn't artificially depress good tokens
  const baseComposite = c === 'eth'
    ? Math.round(volScore * 0.35 + safetyScore * 0.40 + structScore * 0.25)
    : Math.round(smartScore * 0.35 + volScore * 0.25 + safetyScore * 0.25 + structScore * 0.15);
  const compositeScore = Math.max(0, Math.min(100, baseComposite + edgeDelta));

  // Stream classification
  let stream = 'reversal';
  let streamLabel = 'Reversal -60..80%';
  if (structure.isStaircase && smart.holdingCount >= 1) {
    stream = 'wallet';
    streamLabel = 'Восходящий тренд + смарт';
  } else if (smart.holdingCount >= 2 && structure.isReversal) {
    stream = 'wallet';
    streamLabel = 'Wallet-First + Reversal';
  } else if (smart.holdingCount >= 1) {
    stream = 'wallet';
    streamLabel = structure.isReversal ? 'Wallet-First + Reversal' : 'Wallet-First';
  } else if (structure.isStaircase) {
    stream = 'staircase';
    streamLabel = 'Восходящий тренд';
  } else if (!structure.isReversal) {
    stream = 'staircase';
    streamLabel = 'Mid-Cap Pulse';
  }

  const baseStatusDisplay = isVeteranRevival
    ? `${structure.baseStatus} • 🧟 ${Math.round(ageHours / 24)}д`
    : structure.baseStatus;

  const status = rejectReasons.length ? 'REJECTED' : 'ACTIVE';
  const payload = {
    chain: c,
    pillars: c === 'eth'
      ? [
          { name: 'Контракт & Анти-Honeypot (40%)', val: safetyScore, color: 'var(--chart-3)' },
          { name: 'Качество объема & CVD (35%)', val: volScore, color: 'var(--info)' },
          { name: 'Структура базы / Тренд (25%)', val: structScore, color: 'var(--warning)' }
        ]
      : [
          { name: 'Smart Money Flow (35%)', val: smartScore, color: 'var(--success)' },
          { name: 'Качество объема & CVD (25%)', val: volScore, color: 'var(--info)' },
          { name: isEvm ? 'Контракт & Анти-Honeypot (25%)' : 'Холдеры & Анти-бандл (25%)', val: safetyScore, color: 'var(--chart-3)' },
          { name: 'Структура базы / Тренд (15%)', val: structScore, color: 'var(--warning)' }
        ],
    edgeTag,
    edgeDelta,
    isVeteranRevival,
    ageHours,
    sparkline: structure.sparkline,
    volWakeupRatio: structure.volWakeupRatio,
    walletsInside: smart.inside,
    risks: sec?.risks || [],
    security: isEvm && sec ? {
      buyTax: sec.buyTax,
      sellTax: sec.sellTax,
      isHoneypot: sec.isHoneypot,
      openSource: sec.openSource,
      ownerRenounced: sec.ownerRenounced
    } : null,
    dexUrl: pair.url || `https://dexscreener.com/${meta.dexId}/${mint}`,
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
      first_seen_at, updated_at, chain
    ) VALUES (
      ?, ?, ?, ?, ?, ?, ?, ?,
      ?, ?, ?, ?, ?, ?, ?,
      ?, ?, ?, ?,
      ?, ?, ?, ?, ?,
      ?, ?, ?, ?, ?, ?,
      ?, ?, ?, ?, ?, ?,
      ?, ?, ?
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
      updated_at = excluded.updated_at,
      chain = excluded.chain
  `).run(
    mint, poolAddress, symbol, name, pair.dexId || meta.dexId, stream, streamLabel, compositeScore,
    mcap, structure.athMcap, structure.drawdownPct, liquidity, vol5m, vol1h, vol24h,
    priceUsd, ch1h, ch6h, ageHours,
    tradeFlow.cvdPct, tradeFlow.uniqueBuyers, tradeFlow.uniqueSellers, tradeFlow.avgBuyUsd, tradeFlow.washFilteredCount,
    sec?.top10Pct ?? -1, totalHolders, holdersDelta, sec?.devStatus || 'Unknown', sec?.insidersCount || 0, sec?.scoreNorm ?? -1,
    baseStatusDisplay, smart.trackedCount, smart.summary, status, rejectReasons.join('; ') || null, JSON.stringify(payload),
    now, now, c
  );

  if (status === 'ACTIVE') {
    recordSignalToJournal({
      chain: c,
      mint,
      symbol,
      stream,
      streamLabel,
      score: compositeScore,
      mcap,
      priceUsd,
      smartWalletsCount: smart.holdingCount,
      factors: {
        drawdownPct: structure.drawdownPct,
        cvdPct: tradeFlow.cvdPct,
        uniqueBuyers: tradeFlow.uniqueBuyers,
        top10Pct: sec?.top10Pct ?? -1,
        devStatus: sec?.devStatus || 'Unknown',
        baseStatus: baseStatusDisplay,
        insidersCount: sec?.insidersCount || 0,
        buyTax: sec?.buyTax ?? null,
        sellTax: sec?.sellTax ?? null,
        liquidity,
        vol1h: Math.round(vol1h),
        priceChange1h: Number(ch1h.toFixed(1)),
        ageHours,
        edgeTag,
        isVeteranRevival
      }
    });

    if (opts.allowPaper !== false && c !== 'eth') {
      try {
        maybeOpenPaperTrade({
          chain: c,
          mint,
          symbol,
          stream,
          streamLabel,
          score: compositeScore,
          mcap,
          liquidity,
          vol5m,
          vol1h,
          vol6h,
          ch5m,
          ch1h,
          ageHours,
          athMcap: structure.athMcap,
          drawdownPct: structure.drawdownPct,
          cvdPct: tradeFlow.cvdPct,
          top10Pct: sec?.top10Pct ?? null,
          smartInside: smart.inside,
          smartHoldingCount: smart.holdingCount,
          isVeteranRevival,
          edgeTag
        });
      } catch (paperErr) {
        addLog('paper', `Ошибка бумажного входа $${symbol}: ${paperErr.message}`, 'warn');
      }
    }
  }

  return { chain: c, mint, symbol, score: compositeScore, status, rejectReasons };
}

/**
 * Main market scan cycle per chain.
 */
async function runMarketScan(chain = 'solana') {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c];
  if (scanInProgressByChain[c]) {
    return { skipped: true, reason: 'Scan already in progress' };
  }
  scanInProgressByChain[c] = true;
  const settings = getSettings();
  const startedAt = Date.now();
  const isEthObserver = c === 'eth';
  const scanMinMcap = isEthObserver ? 100000 : settings.minMcap;
  const scanMaxMcap = isEthObserver ? 850000 : settings.maxMcap;
  const scanMinLiq = isEthObserver ? Math.max(settings.minLiquidity, 25000) : (c === 'bsc' ? Math.min(settings.minLiquidity, 15000) : settings.minLiquidity);
  const scanMinVol = isEthObserver ? 3000 : (c === 'bsc' ? Math.min(settings.minVolume1h, 4000) : settings.minVolume1h);
  const scanMinAgeMin = isEthObserver ? 180 : settings.minAgeMinutes;

  addLog('scanner', `[${meta.label}] Старт сканирования (MCap $${Math.round(scanMinMcap / 1000)}K–$${Math.round(scanMaxMcap / 1000)}K, Liq ≥ $${Math.round(scanMinLiq / 1000)}K${isEthObserver ? ', возраст ≥ 3ч' : ''})...`);

  try {
    const [dexMints, geckoPools] = await Promise.all([
      getDexCandidateMints(c),
      getGeckoPools(c)
    ]);

    const smartMints = isEthObserver ? [] : db.prepare(`
      SELECT DISTINCT last_token_mint AS mint FROM wallets
      WHERE COALESCE(chain, 'solana') = ? AND is_banned = 0 AND tier IN ('S', 'A', 'CEX')
        AND last_token_mint IS NOT NULL AND last_token_mint != ''
      ORDER BY last_seen_at DESC LIMIT 20
    `).all(c).map((r) => normalizeAddress(r.mint, c));

    const recentWalletFirstCutoff = Date.now() - 6 * 3600 * 1000;
    const recentSmartTradeMints = isEthObserver ? [] : db.prepare(`
      SELECT wt.mint, COUNT(DISTINCT wt.wallet) AS smart_cnt
      FROM wallet_trades wt
      INNER JOIN wallets w ON w.address = wt.wallet AND COALESCE(w.chain, 'solana') = COALESCE(wt.chain, 'solana')
      WHERE COALESCE(wt.chain, 'solana') = ? AND wt.kind = 'buy' AND wt.ts >= ?
        AND w.is_banned = 0 AND w.tier IN ('S', 'A', 'CEX')
        AND (w.is_manual = 1 OR w.audited_at IS NOT NULL OR w.tier = 'S')
      GROUP BY wt.mint
      ORDER BY smart_cnt DESC, MAX(wt.ts) DESC
      LIMIT 15
    `).all(c, recentWalletFirstCutoff);
    const walletFirstCountByMint = new Map(
      recentSmartTradeMints.map((r) => [normalizeAddress(r.mint, c), Number(r.smart_cnt || 1)])
    );

    const allMints = [...new Set([
      ...walletFirstCountByMint.keys(),
      ...smartMints,
      ...geckoPools.map((p) => p.mint),
      ...dexMints
    ])].filter((m) => m && !isBlacklistedMint(m, c));

    const dexMap = await getDexTokensBatch(allMints, c);

    const preFiltered = [];
    let rejectedPre = 0;

    for (const pair of dexMap.values()) {
      const pairMint = normalizeAddress(pair.baseToken?.address || '', c);
      const isWalletFirst = walletFirstCountByMint.has(pairMint);
      const mcap = Number(pair.marketCap || pair.fdv || 0);
      const liq = Number(pair.liquidity?.usd || 0);
      const vol1h = Number(pair.volume?.h1 || 0);
      const ageMin = pair.pairCreatedAt ? (Date.now() - Number(pair.pairCreatedAt)) / 60000 : (isEthObserver ? 0 : 9999);

      // Wallet-First 2.0 tokens get slightly wider entry tolerance (earlier detection before DexScreener trends)
      const effMinMcap = isWalletFirst ? Math.min(scanMinMcap, 50000) : scanMinMcap;
      const effMinVol = isWalletFirst ? Math.min(scanMinVol, 3000) : scanMinVol;
      const effMinLiq = isWalletFirst ? Math.min(scanMinLiq, 12000) : scanMinLiq;

      if (isEthObserver) {
        const isEthV4 = String(pair.pairAddress || '').length === 66
          || (Array.isArray(pair.labels) && pair.labels.some((l) => String(l).toLowerCase() === 'v4'));
        if (isEthV4 || Number(pair.priceChange?.h24 || 0) >= 10000) {
          rejectedPre++;
          continue;
        }
      }

      if (
        mcap < effMinMcap ||
        mcap > scanMaxMcap ||
        liq < effMinLiq ||
        vol1h < effMinVol ||
        ageMin < scanMinAgeMin
      ) {
        rejectedPre++;
        continue;
      }
      preFiltered.push(pair);
    }

    const geckoPoolByMint = new Map(geckoPools.map((p) => [p.mint, p.poolAddress]));

    preFiltered.sort((a, b) => {
      const aWf = walletFirstCountByMint.get(normalizeAddress(a.baseToken?.address || '', c)) || 0;
      const bWf = walletFirstCountByMint.get(normalizeAddress(b.baseToken?.address || '', c)) || 0;
      if (bWf !== aWf) return bWf - aWf;
      return Number(b.volume?.h1 || 0) - Number(a.volume?.h1 || 0);
    });
    const maxBatch = isEthObserver ? 5 : 10;
    const batch = preFiltered.slice(0, maxBatch);

    let activeCount = 0;
    let rejectedKill = 0;

    for (const pair of batch) {
      try {
        const mint = normalizeAddress(pair.baseToken.address, c);
        const res = await evaluateCandidate(pair, settings, geckoPoolByMint.get(mint) || null, c, { allowPaper: !isEthObserver });
        if (res.status === 'ACTIVE') activeCount++;
        else rejectedKill++;
      } catch (err) {
        addLog('scanner', `[${meta.label}] Ошибка анализа ${pair.baseToken?.symbol}: ${err.message}`, 'warn');
      }
    }

    if (!isEthObserver) {
      recalculateKeylessWallets(c);
    }
    await pruneDeadActiveSignals(c);

    lastScanStatsByChain[c] = {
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
      `[${meta.label}] Скан завершен за ${lastScanStatsByChain[c].durationSec}с: найдено ${dexMap.size} пар → в диапазоне ${preFiltered.length} → разобрано ${batch.length} (живых: ${activeCount}, отсеяно: ${rejectedKill})`
    );
    return lastScanStatsByChain[c];
  } finally {
    scanInProgressByChain[c] = false;
  }
}

/**
 * Detects industrial rug-farms & micro-volume-bot tokens (e.g. Fyod7D / EGGuvX / 7ncGa8 families):
 * 1. Micro-volume-bot: >= 2000 txns/1h with average trade size < $10 (real mid-cap tokens stay ~$30-$120+).
 * 2. Solana curve launch with dev_buy_sol >= 15 SOL (journal backtest: 27/27 ended in RUG or ticking farm, 0 clean 2x+).
 * 3. Serial rugger creator: same creator already has >= 2 distinct RUGs in signal_journal.
 */
function checkRugFarmKillSwitch(mint, pair, chain = 'solana') {
  const c = normalizeChain(chain);
  const tx1h = Number(pair?.txns?.h1?.buys || 0) + Number(pair?.txns?.h1?.sells || 0);
  const vol1h = Number(pair?.volume?.h1 || 0);
  if (tx1h >= 2000 && vol1h > 0 && (vol1h / tx1h) < 10) {
    return `Микро-волюм-бот (${tx1h} сделок/1ч, средний чек $${(vol1h / tx1h).toFixed(1)})`;
  }
  if (c !== 'solana') return null;
  try {
    const ct = db.prepare('SELECT creator, dev_buy_sol FROM curve_tokens WHERE mint = ? LIMIT 1').get(mint);
    let devBuy = Number(ct?.dev_buy_sol || 0);
    if (!(devBuy > 0)) {
      const cm = db.prepare('SELECT dev_buy_sol FROM curve_migrations WHERE mint = ? LIMIT 1').get(mint);
      devBuy = Number(cm?.dev_buy_sol || 0);
    }
    if (devBuy >= 15) {
      return `Ферма запусков: дев купил ${devBuy.toFixed(1)} SOL на кривой`;
    }
    const creator = ct?.creator ? String(ct.creator).trim() : '';
    if (creator) {
      const prevRugs = db.prepare(`
        SELECT COUNT(DISTINCT sj.mint) AS n
        FROM signal_journal sj
        JOIN curve_tokens ct2 ON ct2.mint = sj.mint
        WHERE ct2.creator = ? AND sj.mint != ?
          AND (sj.verdict LIKE '%RUG%' OR sj.max_dd_pct <= -90)
      `).get(creator, mint)?.n || 0;
      if (prevRugs >= 2) {
        return `Серийный рагер (${creator.slice(0, 6)}..: ${prevRugs} RUG в журнале)`;
      }
    }
  } catch {
    // curve_tokens / curve_migrations do not exist on GitHub Actions fallback runner
  }
  return null;
}

/**
 * Checks all currently ACTIVE signals on a chain against live DexScreener prices
 * and automatically demotes rugged/dead/rug-farm tokens to REJECTED so they never clutter the live Radar tab.
 */
async function pruneDeadActiveSignals(chain = 'solana') {
  const c = normalizeChain(chain);
  const settings = getSettings();
  const minLiveMcap = Math.max(20000, Number(settings.minMcap || 80000) * 0.35);
  const minLiveLiq = Math.max(5000, Number(settings.minLiquidity || 25000) * 0.25);

  const activeRows = db.prepare(`
    SELECT mint, symbol, mcap, liquidity, volume_1h
    FROM signals
    WHERE COALESCE(chain, 'solana') = ? AND status = 'ACTIVE'
    ORDER BY updated_at DESC
    LIMIT 60
  `).all(c);

  if (!activeRows.length) return 0;

  const mints = activeRows.map((r) => normalizeAddress(r.mint, c)).filter(Boolean);
  let dexMap = new Map();
  try {
    dexMap = await getDexTokensBatch(mints, c);
  } catch {
    return 0;
  }

  const ruggedMints = new Set(
    db.prepare(`
      SELECT mint FROM signal_journal
      WHERE COALESCE(chain, 'solana') = ?
        AND (verdict LIKE '%RUG%' OR max_dd_pct <= -90)
    `).all(c).map((r) => normalizeAddress(r.mint, c))
  );

  const demoteStmt = db.prepare(`
    UPDATE signals SET
      mcap = ?, price_usd = ?, liquidity = ?, volume_1h = ?,
      status = 'REJECTED', reject_reason = ?, updated_at = ?
    WHERE mint = ? AND COALESCE(chain, 'solana') = ?
  `);
  const updateLiveStmt = db.prepare(`
    UPDATE signals SET
      mcap = ?, price_usd = ?, liquidity = ?, volume_1h = ?
    WHERE mint = ? AND COALESCE(chain, 'solana') = ?
  `);

  const now = Date.now();
  let demoted = 0;
  for (const row of activeRows) {
    const cleanMint = normalizeAddress(row.mint, c);
    const pair = dexMap.get(cleanMint);
    const curMcap = Number(pair?.marketCap || pair?.fdv || row.mcap || 0);
    const curPrice = Number(pair?.priceUsd || 0);
    const curLiq = pair ? Number(pair.liquidity?.usd || 0) : Number(row.liquidity || 0);
    const curVol1h = pair ? Number(pair.volume?.h1 || 0) : Number(row.volume_1h || 0);
    const isRug = ruggedMints.has(cleanMint) || (curLiq < 1000 && curMcap < 15000);
    const farmReason = checkRugFarmKillSwitch(cleanMint, pair, c);
    const isDead = isRug || Boolean(farmReason) || curMcap < minLiveMcap || curLiq < minLiveLiq || curVol1h < 2500;

    if (isDead) {
      const reason = isRug
        ? '💀 RUG -90% (умер после колла)'
        : farmReason
          ? `🚫 ${farmReason}`
          : `💀 Умер (MCap $${Math.round(curMcap / 1000)}K / Liq $${Math.round(curLiq / 1000)}K / Vol1h $${Math.round(curVol1h)})`;
      demoteStmt.run(curMcap, curPrice, curLiq, curVol1h, reason, now, cleanMint, c);
      demoted++;
    } else if (pair) {
      updateLiveStmt.run(curMcap, curPrice, curLiq, curVol1h, cleanMint, c);
    }
  }
  return demoted;
}

function getRadarSignals(filter = 'all', includeRejected = false, chain = 'solana') {
  const c = normalizeChain(chain);
  const settings = getSettings();
  const minLiveMcap = Math.max(20000, Number(settings.minMcap || 80000) * 0.35);
  const minLiveLiq = Math.max(5000, Number(settings.minLiquidity || 25000) * 0.25);

  const cutoff = Date.now() - 24 * 3600 * 1000;
  let sql = `SELECT * FROM signals WHERE COALESCE(chain, 'solana') = ? AND updated_at >= ?`;
  const params = [c, cutoff];
  if (!includeRejected) {
    sql += ` AND status = 'ACTIVE'`;
  }
  if (filter !== 'all') {
    sql += ` AND stream = ?`;
    params.push(filter);
  }
  sql += ` ORDER BY status ASC, score DESC, updated_at DESC LIMIT 40`;

  const journalRows = db.prepare(`
    SELECT mint, entry_mcap, peak_mcap, verdict, max_dd_pct, created_at FROM signal_journal
    WHERE COALESCE(chain, 'solana') = ?
    ORDER BY created_at DESC
  `).all(c);
  const ruggedMints = new Set();
  const entryMcapByMint = new Map();
  const peakMcapByMint = new Map();
  for (const jr of journalRows) {
    const cm = normalizeAddress(jr.mint, c);
    if (String(jr.verdict || '').includes('RUG') || Number(jr.max_dd_pct || 0) <= -90) {
      ruggedMints.add(cm);
    }
    if (!entryMcapByMint.has(cm) && Number(jr.entry_mcap || 0) > 0) {
      entryMcapByMint.set(cm, Number(jr.entry_mcap));
    }
    const pm = Number(jr.peak_mcap || 0);
    if (pm > (peakMcapByMint.get(cm) || 0)) {
      peakMcapByMint.set(cm, pm);
    }
  }

  function computeLiveScore(baseScore, entryMcap, peakMcap, liveMcap, priceChange1h = 0, cvdPct = 50) {
    const orig = Math.max(0, Math.min(100, Math.round(Number(baseScore || 0))));
    const chg1h = Number(priceChange1h || 0);
    const cvd = Number(cvdPct || 50);
    let s = orig;
    let callChangePct = 0;
    let peakDropPct = 0;

    if (entryMcap > 0 && liveMcap > 0) {
      callChangePct = ((liveMcap - entryMcap) / entryMcap) * 100;
      if (callChangePct <= -65) s = Math.min(42, s - 42);
      else if (callChangePct <= -50) s = Math.min(52, s - 28);
      else if (callChangePct <= -35) s = Math.min(64, s - 16);
      else if (callChangePct <= -20) s = s - 8;
    }

    const effPeak = Math.max(Number(peakMcap || 0), liveMcap || 0);
    if (entryMcap > 0 && effPeak >= entryMcap * 1.8 && liveMcap > 0) {
      peakDropPct = ((liveMcap - effPeak) / effPeak) * 100;
      if (peakDropPct <= -75) s = Math.min(48, s - 32);
      else if (peakDropPct <= -60) s = Math.min(58, s - 20);
    }

    if (chg1h <= -30) s = Math.min(52, s - 16);
    else if (chg1h <= -20) s = Math.min(62, s - 10);

    if (cvd > 0 && cvd < 45) {
      s -= 8;
      if (chg1h <= -15 || peakDropPct <= -60) s = Math.min(48, s);
    }

    return {
      liveScore: Math.max(5, Math.min(100, Math.round(s))),
      callScore: orig,
      callChangePct: Number(callChangePct.toFixed(1)),
      peakDropPct: Number(peakDropPct.toFixed(1))
    };
  }

  let rows = db.prepare(sql).all(...params).map((r) => {
    let payload = {};
    try { payload = JSON.parse(r.payload_json || '{}'); } catch {}
    const cleanMint = normalizeAddress(r.mint, c);
    const isRug = ruggedMints.has(cleanMint);
    const liveMcap = Number(r.mcap || 0);
    const entryMcap = entryMcapByMint.get(cleanMint) || 0;
    const peakMcap = peakMcapByMint.get(cleanMint) || 0;
    const { liveScore, callScore, callChangePct, peakDropPct } = computeLiveScore(
      r.score, entryMcap, peakMcap, liveMcap, r.price_change_1h, r.cvd_pct
    );
    const isDumpedFromCall = entryMcap > 0 && liveMcap > 0 && callChangePct <= -60;
    const isDead = isRug || isDumpedFromCall || liveMcap < minLiveMcap || Number(r.liquidity || 0) < minLiveLiq || Number(r.volume_1h || 0) < 2500;
    const status = (r.status === 'ACTIVE' && isDead) ? 'REJECTED' : r.status;
    const rejectReason = r.reject_reason || (
      isRug
        ? '💀 RUG -90% (умер после колла)'
        : isDumpedFromCall
          ? `📉 Слив ${Math.round(callChangePct)}% от кола ($${Math.round(entryMcap / 1000)}K → $${Math.round(liveMcap / 1000)}K)`
          : (isDead ? '💀 Умер (низкая капа/ликва/объем)' : null)
    );
    return {
      ...r,
      ...payload,
      score: liveScore,
      call_score: callScore,
      call_change_pct: callChangePct,
      peak_drop_pct: peakDropPct,
      status,
      reject_reason: rejectReason,
      chain: c,
      payload_json: undefined
    };
  });

  rows.sort((a, b) => {
    const sa = a.status === 'ACTIVE' ? 0 : 1;
    const sb = b.status === 'ACTIVE' ? 0 : 1;
    if (sa !== sb) return sa - sb;
    if (b.score !== a.score) return b.score - a.score;
    return (b.updated_at || 0) - (a.updated_at || 0);
  });

  if (!includeRejected) {
    rows = rows.filter((r) => r.status === 'ACTIVE');
  }

  const rejected24h = db.prepare(`
    SELECT COUNT(*) AS cnt FROM signals
    WHERE COALESCE(chain, 'solana') = ? AND status = 'REJECTED' AND updated_at >= ?
  `).get(c, Date.now() - 24 * 3600 * 1000)?.cnt || 0;

  const stats = lastScanStatsByChain[c] || {};
  return {
    chain: c,
    signals: rows,
    scanInProgress: Boolean(scanInProgressByChain[c]),
    stats: {
      ...stats,
      rejected24h: rejected24h + (stats.rejectedDead || 0)
    }
  };
}

function extractTokenAddressAndChain(input, fallbackChain = 'solana') {
  const s = String(input || '').trim();
  const evmMatch = s.match(/0x[a-fA-F0-9]{40}/);
  if (evmMatch) {
    const low = s.toLowerCase();
    let chain = normalizeChain(fallbackChain) === 'eth' ? 'eth' : 'bsc';
    if (/\/(ethereum|eth)\//i.test(low)) chain = 'eth';
    else if (/\/(bsc|bnb)\//i.test(low)) chain = 'bsc';
    return { address: evmMatch[0].toLowerCase(), chain };
  }
  const solMatches = s.match(/[1-9A-HJ-NP-Za-km-z]{32,44}/g);
  if (solMatches && solMatches.length) {
    return { address: solMatches[solMatches.length - 1], chain: 'solana' };
  }
  return { address: null, chain: normalizeChain(fallbackChain) };
}

/**
 * On-demand check for ANY user-provided Solana, BNB (BSC), or Ethereum token CA or DexScreener/GMGN URL.
 * Auto-detects chain from the address format and URL!
 */
async function checkSingleToken(rawInput, preferredChain = 'solana') {
  let { address: addr, chain: c } = extractTokenAddressAndChain(rawInput, preferredChain);
  if (!addr) {
    throw new Error('Не найден корректный CA (вставь адрес Solana или 0x... BNB/ETH, либо ссылку DexScreener/GMGN)');
  }

  const settings = getSettings();
  const findPair = async (chainId) => {
    const dexId = CHAIN_META[chainId]?.dexId || chainId;
    const dexMap = await getDexTokensBatch([addr], chainId);
    let found = dexMap.get(addr) || [...dexMap.values()][0] || null;
    if (!found) {
      try {
        const res = await fetch(`https://api.dexscreener.com/latest/dex/pairs/${dexId}/${addr}`);
        if (res.ok) {
          const data = await res.json();
          const pairs = Array.isArray(data?.pairs) ? data.pairs : (data?.pair ? [data.pair] : []);
          const rawPair = pairs.find((p) => p?.chainId === dexId && p?.baseToken?.address) || null;
          found = rawPair ? require('./providers').sanitizeDexPair(rawPair) : null;
        }
      } catch {}
    }
    return found;
  };

  let pair = await findPair(c);
  if (!pair && isEvmChain(c)) {
    const altChain = c === 'eth' ? 'bsc' : 'eth';
    const altPair = await findPair(altChain);
    if (altPair) {
      pair = altPair;
      c = altChain;
    }
  }

  const meta = CHAIN_META[c];
  if (!pair || !pair.baseToken?.address) {
    throw new Error(`Токен не найден на DexScreener (${meta.name}). Проверь адрес CA.`);
  }

  const res = await evaluateCandidate(pair, settings, pair.pairAddress || null, c, { allowPaper: false, manualCheck: true });
  if (c !== 'eth') recalculateKeylessWallets(c);

  const row = db.prepare(`SELECT * FROM signals WHERE mint = ?`).get(res.mint);
  let signal = null;
  if (row) {
    let payload = {};
    try { payload = JSON.parse(row.payload_json || '{}'); } catch {}
    signal = { ...row, ...payload, chain: c, payload_json: undefined };
  }

  if (c === 'solana' && signal) {
    try { require('./sleeperRadar').registerSleeperCandidate(signal); } catch {}
  }

  addLog('scanner', `[${meta.label}] Ручная проверка $${res.symbol} (${res.mint.slice(0, 6)}..): Score ${res.score}/100 (${res.status})`);
  return signal;
}

module.exports = {
  runMarketScan,
  pruneDeadActiveSignals,
  getRadarSignals,
  checkSingleToken,
  isScanRunning: (chain = 'solana') => Boolean(scanInProgressByChain[normalizeChain(chain)])
};
