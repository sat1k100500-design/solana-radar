'use strict';

const { db } = require('./db');
const { normalizeChain } = require('./config');

const BET_USD = 20;
const ENTRY_SLIP = 0.02;
const EXIT_SLIP = 0.015;
const FEE_PCT = 0.01;
const GAS_USD = 0.25;
const TP1_X = 2.0;
const TP1_SHARE = 0.50;
const TP2_X = 4.0;
const TP2_SHARE = 0.40;
const TP3_X = 10.0;
const POST_TP1_TRAIL_DD = 0.40;
const POST_TP1_FLOOR_X = 1.0;
const MOONBAG_TRAIL_DD = 0.50;
const MOONBAG_FLOOR_X = 2.0;
const PATH_LAG_MAX_MIN = 20;

function r2(n) {
  return Math.round(Number(n || 0) * 100) / 100;
}

function sellLeg(netCost, share, grossX) {
  const execX = Math.max(0, grossX * (1 - EXIT_SLIP));
  const gross = netCost * share * execX;
  const fee = gross * FEE_PCT + GAS_USD;
  return Math.max(0, gross - fee);
}

function simPathExact(row, pts, slPct) {
  if (!pts || pts.length < 2) return null;
  const lagMin = (Number(pts[0].ts) - Number(row.created_at)) / 60_000;
  if (lagMin > PATH_LAG_MAX_MIN) return null;

  const entry = Number(row.entry_mcap || 0);
  if (!(entry > 0)) return null;
  const fill = entry * (1 + ENTRY_SLIP);
  const netCost = BET_USD - (BET_USD * FEE_PCT + GAS_USD);

  let rem = 1.0;
  let realized = 0;
  let tp1 = false;
  let tp2 = false;
  let tp3 = false;
  let peakXAfterTp1 = TP1_X;
  let exitReason = 'OPEN';
  const openedAt = Number(row.created_at);
  let lastMcap = entry;

  for (const p of pts) {
    const mcap = Number(p.mcap || 0);
    const liq = p.liq != null ? Number(p.liq) : null;
    const ageH = (Number(p.ts) - openedAt) / 3_600_000;
    const x = mcap / fill;
    lastMcap = mcap;

    if ((liq !== null && liq < 500) || x <= 0.15) {
      realized += sellLeg(netCost, rem, Math.min(Math.max(x, 0), 0.15));
      rem = 0;
      exitReason = 'RUG';
      break;
    }
    if (!tp1 && x >= TP1_X) {
      tp1 = true;
      peakXAfterTp1 = Math.max(TP1_X, x);
      realized += sellLeg(netCost, TP1_SHARE, TP1_X);
      rem = r2(rem - TP1_SHARE);
    }
    if (tp1 && x > peakXAfterTp1) {
      peakXAfterTp1 = x;
    }
    if (tp1 && !tp2 && x >= TP2_X) {
      tp2 = true;
      realized += sellLeg(netCost, TP2_SHARE, TP2_X);
      rem = r2(rem - TP2_SHARE);
    }
    if (tp2 && !tp3 && x >= TP3_X) {
      tp3 = true;
      realized += sellLeg(netCost, rem, TP3_X);
      rem = 0;
      exitReason = 'TP3 10x';
      break;
    }
    if (!tp1 && x <= (1 - slPct)) {
      realized += sellLeg(netCost, rem, x);
      rem = 0;
      exitReason = `SL -${Math.round(slPct * 100)}%`;
      break;
    }
    if (tp1 && !tp2) {
      const trailStopX = Math.max(POST_TP1_FLOOR_X, peakXAfterTp1 * (1 - POST_TP1_TRAIL_DD));
      if (x <= trailStopX) {
        realized += sellLeg(netCost, rem, Math.max(0, x));
        rem = 0;
        exitReason = `Трейл -${Math.round(POST_TP1_TRAIL_DD * 100)}% (${x.toFixed(2)}x)`;
        break;
      }
    }
    if (tp2 && !tp3) {
      const tailStopX = Math.max(MOONBAG_FLOOR_X, Math.max(TP2_X, peakXAfterTp1) * (1 - MOONBAG_TRAIL_DD));
      if (x <= tailStopX) {
        realized += sellLeg(netCost, rem, Math.max(0, x));
        rem = 0;
        exitReason = 'TP 4x + хвост по трейлу';
        break;
      }
    }
    if (!tp1 && ageH >= 72) {
      realized += sellLeg(netCost, rem, x);
      rem = 0;
      exitReason = 'Таймаут 72ч';
      break;
    }
  }

  if (rem > 0) {
    const cur = Number(row.current_mcap || lastMcap || 0);
    realized += sellLeg(netCost, rem, Math.min(Math.max(cur / fill, 0), TP3_X));
    exitReason = tp1 ? 'В игре (после 2x)' : 'В игре';
  }

  const pnl = r2(realized - BET_USD);
  return { exact: true, pnl, win: pnl > 0, tp1, tp2, tp3, exitReason };
}

function simHybrid(row, pts, slPct) {
  const exact = simPathExact(row, pts, slPct);
  if (exact) return exact;

  const entry = Number(row.entry_mcap || 0);
  if (!(entry > 0)) return null;
  const fill = entry * (1 + ENTRY_SLIP);
  const netCost = BET_USD - (BET_USD * FEE_PCT + GAS_USD);
  const peakX = Number(row.peak_mcap || entry) / fill;
  const curX = Number(row.current_mcap || 0) / fill;
  const ddAbs = Math.abs(Number(row.max_dd_pct || 0)) / 100;

  let rem = 1.0;
  let realized = 0;
  let tp1 = false;
  let tp2 = false;
  let tp3 = false;
  let exitReason = '';

  if (peakX >= TP1_X && (ddAbs < slPct || peakX >= 2.5)) {
    tp1 = true;
    realized += sellLeg(netCost, TP1_SHARE, TP1_X);
    rem = r2(rem - TP1_SHARE);
    if (peakX >= TP2_X) {
      tp2 = true;
      realized += sellLeg(netCost, TP2_SHARE, TP2_X);
      rem = r2(rem - TP2_SHARE);
    }
    if (peakX >= TP3_X) {
      tp3 = true;
      realized += sellLeg(netCost, rem, TP3_X);
      rem = 0;
      exitReason = 'TP3 10x*';
    } else if (!tp2 && curX <= Math.max(POST_TP1_FLOOR_X, peakX * (1 - POST_TP1_TRAIL_DD))) {
      const stopX = Math.max(POST_TP1_FLOOR_X, peakX * (1 - POST_TP1_TRAIL_DD));
      realized += sellLeg(netCost, rem, stopX);
      rem = 0;
      exitReason = `Трейл -${Math.round(POST_TP1_TRAIL_DD * 100)}%*`;
    } else {
      realized += sellLeg(netCost, rem, Math.min(Math.max(curX, 0), TP3_X));
      rem = 0;
      exitReason = 'В игре*';
    }
  } else if (ddAbs >= slPct) {
    realized += sellLeg(netCost, rem, Math.max(0.15, 1 - slPct));
    rem = 0;
    exitReason = `SL -${Math.round(slPct * 100)}%*`;
  } else {
    realized += sellLeg(netCost, rem, Math.max(0, curX));
    rem = 0;
    exitReason = 'В игре*';
  }

  const pnl = r2(realized - BET_USD);
  return { exact: false, pnl, win: pnl > 0, tp1, tp2, tp3, exitReason };
}

function summarizeBucket(items, slPct, exactOnly) {
  const list = exactOnly ? items.filter((x) => x.hasCleanPath) : items;
  const n = list.length;
  if (!n) {
    return {
      n: 0, pct2x: 0, pct3x: 0, pct5x: 0, pctRug: 0, medX: 0,
      wr: 0, wins: 0, losses: 0, avgWin: 0, avgLoss: 0,
      rr: null, pf: 0, ev: 0, totPnl: 0, trades: []
    };
  }

  const h2 = list.filter((x) => Number(x.row.max_x || 0) >= 2).length;
  const h3 = list.filter((x) => Number(x.row.max_x || 0) >= 3).length;
  const h5 = list.filter((x) => Number(x.row.max_x || 0) >= 5).length;
  const rugs = list.filter((x) => String(x.row.verdict || '').includes('RUG') || Number(x.row.max_dd_pct || 0) <= -85).length;
  const xs = list.map((x) => Number(x.row.max_x || 1)).sort((a, b) => a - b);
  const medX = Number((xs[Math.floor(xs.length / 2)] || 1).toFixed(2));

  const sims = [];
  for (const item of list) {
    const sim = exactOnly
      ? simPathExact(item.row, item.pts, slPct)
      : simHybrid(item.row, item.pts, slPct);
    if (sim) sims.push({ item, sim });
  }

  const wins = sims.filter((s) => s.sim.win);
  const losses = sims.filter((s) => !s.sim.win);
  const totPnl = r2(sims.reduce((a, s) => a + s.sim.pnl, 0));
  const avgWin = wins.length ? r2(wins.reduce((a, s) => a + s.sim.pnl, 0) / wins.length) : 0;
  const avgLoss = losses.length ? r2(Math.abs(losses.reduce((a, s) => a + s.sim.pnl, 0) / losses.length)) : 0;
  const grossWin = wins.reduce((a, s) => a + s.sim.pnl, 0);
  const grossLoss = Math.abs(losses.reduce((a, s) => a + s.sim.pnl, 0));
  const rr = avgLoss > 0 ? Number((avgWin / avgLoss).toFixed(2)) : null;
  const pf = grossLoss > 0 ? Number((grossWin / grossLoss).toFixed(2)) : (grossWin > 0 ? 99 : 0);
  const wr = sims.length ? Number(((wins.length / sims.length) * 100).toFixed(1)) : 0;
  const ev = sims.length ? r2(totPnl / sims.length) : 0;

  const trades = sims
    .slice()
    .sort((a, b) => Number(b.item.row.created_at || 0) - Number(a.item.row.created_at || 0))
    .slice(0, 15)
    .map(({ item, sim }) => ({
      symbol: item.row.symbol || '?',
      mint: item.row.mint || '',
      chain: item.c,
      ts: Number(item.row.created_at || 0),
      entryMcap: Math.round(item.mcap),
      maxX: Number(Number(item.row.max_x || 1).toFixed(2)),
      ageH: item.ageH != null ? Number(item.ageH.toFixed(1)) : null,
      dd: Math.round(item.dd),
      pnl: sim.pnl,
      exact: sim.exact,
      exitReason: sim.exitReason
    }));

  return {
    n,
    pct2x: Math.round((h2 / n) * 100),
    pct3x: Math.round((h3 / n) * 100),
    pct5x: Math.round((h5 / n) * 100),
    pctRug: Math.round((rugs / n) * 100),
    medX,
    wr,
    wins: wins.length,
    losses: losses.length,
    avgWin,
    avgLoss,
    rr,
    pf,
    ev,
    totPnl,
    trades
  };
}

function getSetupAnalytics() {
  const journalRows = db.prepare('SELECT * FROM signal_journal ORDER BY created_at ASC').all();
  if (!journalRows.length) return null;

  const sigMap = new Map();
  try {
    for (const s of db.prepare('SELECT mint, chain, age_hours, first_seen_at FROM signals').all()) {
      sigMap.set(`${normalizeChain(s.chain)}:${s.mint}`, s);
    }
  } catch {}

  const snapMax = new Map();
  try {
    for (const t of db.prepare('SELECT mint, chain, MAX(ts) AS ts FROM token_snapshots GROUP BY mint, chain').all()) {
      snapMax.set(`${normalizeChain(t.chain)}:${t.mint}`, Number(t.ts || 0));
    }
  } catch {}

  const pathById = new Map();
  try {
    for (const p of db.prepare('SELECT journal_id, ts, mcap, liq FROM journal_path ORDER BY journal_id, ts ASC').all()) {
      let arr = pathById.get(p.journal_id);
      if (!arr) {
        arr = [];
        pathById.set(p.journal_id, arr);
      }
      arr.push(p);
    }
  } catch {}

  const rows = journalRows.map((row) => {
    let f = {};
    try { f = JSON.parse(row.factors_json || '{}'); } catch {}
    const c = normalizeChain(row.chain || 'solana');
    const mcap = Number(row.entry_mcap || 0);
    const dd = Math.abs(Number(f.drawdownPct ?? 0));
    const cvd = Number(f.cvdPct ?? 50);
    const smart = Number(row.smart_count ?? 0);

    let ageH = null;
    if (f.ageHours != null && Number.isFinite(Number(f.ageHours))) {
      ageH = Number(f.ageHours);
    } else {
      const k = `${c}:${row.mint}`;
      const s = sigMap.get(k);
      if (s && s.age_hours != null) {
        const refTs = snapMax.get(k) || Number(s.first_seen_at || row.created_at);
        ageH = Math.max(0, Number(s.age_hours) - (refTs - Number(row.created_at)) / 3_600_000);
      }
    }

    const pts = pathById.get(row.id) || [];
    const hasCleanPath = pts.length >= 2 && (Number(pts[0].ts) - Number(row.created_at)) / 60_000 <= PATH_LAG_MAX_MIN;

    const isRevival = c === 'solana' && ageH != null && ageH >= 336 && mcap >= 100_000 && mcap <= 850_000 && dd <= 55;
    const isMaturePullback = c === 'solana' && !isRevival && ageH != null && ageH >= 3 && ageH < 48 && dd >= 15 && dd <= 55 && mcap >= 100_000 && mcap <= 650_000 && (cvd <= 0 || cvd >= 48);
    const isMaturePullbackCore = isMaturePullback && mcap >= 150_000 && mcap <= 600_000;
    const isWalletFirst = c === 'solana' && !isRevival && smart >= 2 && mcap >= 40_000 && mcap <= 850_000 && (cvd <= 0 || cvd >= 48);
    const isFresh = c === 'solana' && ageH != null && ageH < 3;
    const isBscSmart = c === 'bsc' && mcap >= 40_000 && mcap < 250_000 && smart >= 2 && (cvd <= 0 || cvd >= 48);
    const isEthRevival = c === 'eth' && ageH != null && ageH >= 336 && mcap >= 100_000 && mcap <= 850_000 && dd <= 55;
    const isEthMaturePullback = c === 'eth' && !isEthRevival && ageH != null && ageH >= 3 && dd >= 15 && dd <= 55 && mcap >= 100_000 && mcap <= 850_000;

    return {
      row, f, c, mcap, dd, cvd, smart, ageH, pts, hasCleanPath,
      isRevival, isMaturePullback, isMaturePullbackCore, isWalletFirst, isFresh, isBscSmart,
      isEthRevival, isEthMaturePullback
    };
  });

  const solRows = rows.filter((x) => x.c === 'solana');
  const bscRows = rows.filter((x) => x.c === 'bsc');
  const ethRows = rows.filter((x) => x.c === 'eth');

  const setupDefs = [
    {
      id: 'sol_revival',
      chain: 'solana',
      icon: '🧟',
      label: 'SOL Воскрешение (14d+)',
      shortLabel: 'Воскрешение 14d+',
      rule: '14+ дней, $100–850K, DD ≤ 55%, SL -30%',
      badge: 'EDGE',
      slPct: 0.30,
      items: rows.filter((x) => x.isRevival)
    },
    {
      id: 'sol_mature_pullback',
      chain: 'solana',
      icon: '🔥',
      label: 'SOL Откат (3–48ч)',
      shortLabel: 'Откат 3–48ч',
      rule: '3–48ч (до 6ч = Первый откат), $100–650K, DD 15–55%, SL -40%',
      badge: 'TEST',
      slPct: 0.40,
      items: rows.filter((x) => x.isMaturePullback)
    },
    {
      id: 'sol_mature_pullback_core',
      chain: 'solana',
      icon: '🎯',
      label: 'Откат ядро ($150–600K)',
      shortLabel: 'Откат $150–600K',
      rule: '3–48ч, $150–600K, DD 15–55%, SL -40%',
      badge: 'CORE',
      slPct: 0.40,
      items: rows.filter((x) => x.isMaturePullbackCore)
    },
    {
      id: 'sol_wallet_first',
      chain: 'solana',
      icon: '🚨',
      label: 'SOL Wallet-First (2+ смарта)',
      shortLabel: 'Wallet-First',
      rule: '2+ смарта, $40–850K, SL -40%',
      badge: 'SMALL N',
      slPct: 0.40,
      items: rows.filter((x) => x.isWalletFirst)
    },
    {
      id: 'eth_revival',
      chain: 'eth',
      icon: '⟠',
      label: 'ETH Воскрешение (14d+)',
      shortLabel: 'ETH Воскрешение',
      rule: 'ETH, 14+ дней, $100–850K, DD ≤ 55%, SL -30%',
      badge: 'OBS',
      slPct: 0.30,
      items: rows.filter((x) => x.isEthRevival)
    },
    {
      id: 'eth_mature_pullback',
      chain: 'eth',
      icon: '⟠',
      label: 'ETH Зрелый откат (3ч–14д)',
      shortLabel: 'ETH Откат 3ч–14д',
      rule: 'ETH, 3ч–14д, $100–850K, DD 15–55%, SL -40%',
      badge: 'OBS',
      slPct: 0.40,
      items: rows.filter((x) => x.isEthMaturePullback)
    },
    {
      id: 'bsc_smart_early',
      chain: 'bsc',
      icon: '🟡',
      label: 'BSC Early Smart (<$250K)',
      shortLabel: 'BSC Early Smart',
      rule: '2+ смарта, $40–250K, SL -30%',
      badge: 'OFF',
      slPct: 0.30,
      items: rows.filter((x) => x.isBscSmart)
    },
    {
      id: 'sol_fresh',
      chain: 'solana',
      icon: '💀',
      label: 'SOL Свежаки (<3ч)',
      shortLabel: 'Свежаки <3ч',
      rule: 'возраст <3ч (отключены фильтром), SL -40%',
      badge: 'FILTERED',
      slPct: 0.40,
      items: rows.filter((x) => x.isFresh)
    },
    {
      id: 'sol_all',
      chain: 'solana',
      icon: '◎',
      label: 'Весь журнал SOL (без фильтра)',
      shortLabel: 'Весь SOL',
      rule: 'все токены журнала SOL, SL -40%',
      badge: 'BASE',
      slPct: 0.40,
      items: solRows
    },
    {
      id: 'bsc_all',
      chain: 'bsc',
      icon: '◈',
      label: 'Весь журнал BNB (без фильтра)',
      shortLabel: 'Весь BNB',
      rule: 'все токены журнала BNB, SL -30%',
      badge: 'BASE',
      slPct: 0.30,
      items: bscRows
    },
    {
      id: 'eth_all',
      chain: 'eth',
      icon: '⟠',
      label: 'Весь журнал ETH (наблюдение)',
      shortLabel: 'Весь ETH',
      rule: 'все токены журнала ETH (3ч+, $100–850K), SL -35%',
      badge: 'OBS',
      slPct: 0.35,
      items: ethRows
    }
  ];

  const includeTradesFor = new Set([
    'sol_revival',
    'sol_mature_pullback',
    'sol_mature_pullback_core',
    'sol_wallet_first',
    'eth_revival',
    'eth_mature_pullback',
    'eth_all',
    'bsc_smart_early'
  ]);

  const setups = setupDefs.map((d) => {
    const full = summarizeBucket(d.items, d.slPct, false);
    const pathExact = summarizeBucket(d.items, d.slPct, true);
    if (!includeTradesFor.has(d.id)) {
      delete full.trades;
      delete pathExact.trades;
    } else {
      full.trades = full.trades.slice(0, 12);
      pathExact.trades = pathExact.trades.slice(0, 12);
    }
    return {
      id: d.id,
      chain: d.chain,
      icon: d.icon,
      label: d.label,
      shortLabel: d.shortLabel,
      rule: d.rule,
      badge: d.badge,
      slPct: d.slPct,
      full,
      pathExact
    };
  });

  const ageDefs = [
    { id: '14d_plus', label: '14+ дней (Ветераны)', slPct: 0.30, items: solRows.filter((x) => x.ageH != null && x.ageH >= 336) },
    { id: '1d_14d', label: '1–14 дней (Средние)', slPct: 0.40, items: solRows.filter((x) => x.ageH != null && x.ageH >= 24 && x.ageH < 336) },
    { id: '3h_24h', label: '3–24 часа (Молодые)', slPct: 0.40, items: solRows.filter((x) => x.ageH != null && x.ageH >= 3 && x.ageH < 24) },
    { id: 'lt_3h', label: '< 3 часов (Свежаки)', slPct: 0.40, items: solRows.filter((x) => x.ageH != null && x.ageH < 3) }
  ];

  const ageBuckets = ageDefs.map((d) => {
    const full = summarizeBucket(d.items, d.slPct, false);
    const pathExact = summarizeBucket(d.items, d.slPct, true);
    // Keep ageBuckets payload compact (no duplicate trade arrays)
    delete full.trades;
    delete pathExact.trades;
    return {
      id: d.id,
      label: d.label,
      full,
      pathExact
    };
  });

  return {
    updatedAt: Date.now(),
    params: {
      betUsd: BET_USD,
      entrySlipPct: Math.round(ENTRY_SLIP * 100),
      exitSlipPct: Number((EXIT_SLIP * 100).toFixed(1)),
      feePct: Math.round(FEE_PCT * 100),
      gasUsd: GAS_USD,
      tpCapX: TP3_X,
      pathLagMaxMin: PATH_LAG_MAX_MIN
    },
    counts: {
      solTotal: solRows.length,
      solCleanPath: solRows.filter((x) => x.hasCleanPath).length,
      bscTotal: bscRows.length,
      bscCleanPath: bscRows.filter((x) => x.hasCleanPath).length,
      ethTotal: ethRows.length,
      ethCleanPath: ethRows.filter((x) => x.hasCleanPath).length
    },
    setups,
    ageBuckets
  };
}

module.exports = { getSetupAnalytics };
