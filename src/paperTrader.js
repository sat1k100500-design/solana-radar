'use strict';

const { db, addLog } = require('./db');
const { PURGED_MINTS, normalizeChain, normalizeAddress } = require('./config');
const { getDexTokensBatch } = require('./providers');
const { sendPaperOpenAlert, sendPaperEventAlert } = require('./telegram');

const START_BANKROLL_USD = Number(process.env.PAPER_BANKROLL_USD || 1000);
const BET_USD = Number(process.env.PAPER_BET_USD || 50);
const MAX_ACTIVE_RISK = Number(process.env.PAPER_MAX_OPEN || 20);
const MAX_TOTAL_OPEN = Number(process.env.PAPER_MAX_TOTAL_OPEN || 30);
// Re-entry cooldowns counted from trade CLOSE (COALESCE(closed_at, opened_at)), across ALL setups:
// - 7d after any closed trade (prevents same-wave re-entries like OpiumBird 7h / TWO 15h / SixM 72h);
// - 14d after any 2x+ winner (prevents buying the top of a completed runner like Poppy #48);
// - 30d ban after 2+ losing trades on the same mint within 30d (prevents 3-strike bleeds like TWO / SixM).
const COOLDOWN_MS = Number(process.env.PAPER_COOLDOWN_H || 168) * 3600 * 1000;
const WIN_COOLDOWN_MS = Number(process.env.PAPER_WIN_COOLDOWN_DAYS || 14) * 24 * 3600 * 1000;
const LOSS_BAN_MS = Number(process.env.PAPER_LOSS_BAN_DAYS || 30) * 24 * 3600 * 1000;
const REVIVAL_DORMANCY_MS = Number(process.env.PAPER_REVIVAL_DORMANCY_DAYS || 14) * 24 * 3600 * 1000;
const REVIVAL_MAX_MCAP = Number(process.env.PAPER_REVIVAL_MAX_MCAP || 350_000);
const MAX_SIGNAL_AGE_MIN = Number(process.env.PAPER_MAX_SIGNAL_AGE_MIN || 30);
const MAX_MATURE_WAIT_MIN = Number(process.env.PAPER_MAX_MATURE_WAIT_MIN || 360);
const ENTRY_SLIPPAGE = Number(process.env.PAPER_ENTRY_SLIPPAGE || 0.02);   // +2.0% entry slippage
const EXIT_SLIPPAGE = Number(process.env.PAPER_EXIT_SLIPPAGE || 0.015);    // -1.5% exit slippage on sells/SL
const SWAP_FEE_PCT = Number(process.env.PAPER_FEE_PCT || 0.01);            // 1.0% DEX + bot fee
const GAS_FEE_USD = Number(process.env.PAPER_GAS_USD || 0.25);             // $0.25 priority/gas per tx
const POLL_SEC = Number(process.env.PAPER_POLL_SEC || 30);
const MAX_HOLD_PRE_TP1_H = Number(process.env.PAPER_MAX_HOLD_H || 72);
const MAX_HOLD_MOONBAG_H = Number(process.env.PAPER_MAX_MOONBAG_H || 168); // 7 days
const ENABLE_BSC_PAPER = process.env.PAPER_ENABLE_BSC === '1'; // off by default until BNB season returns

const TP1_X = 2.0;
const TP1_SHARE = 0.50;
const TP2_X = 4.0;
const TP2_SHARE = 0.40;
const TP3_X = 10.0;
const POST_TP1_TRAIL_DD = Number(process.env.PAPER_POST_TP1_TRAIL_DD || 0.40); // -40% from peak between 2x and 4x
const POST_TP1_FLOOR_X = Number(process.env.PAPER_POST_TP1_FLOOR_X || 1.0);    // never below breakeven (1.0x)
// Pre-TP1 profit protection: once a trade proves +65% momentum (1.65x), tighten SL from -40% to -15% (0.85x).
// Leaves room for volatile meme entry retests (e.g. $LAST dipped to 0.88x before 2.22x) while stopping
// round-tripped near-misses (e.g. $BITCAT 1.89x -> -41%, $Matrioshka 1.76x -> -42%) from bleeding full -40%.
const PRE_TP1_PROTECT_TRIGGER_X = Number(process.env.PAPER_PROTECT_TRIGGER_X || 1.65);
const PRE_TP1_PROTECT_FLOOR_X = Number(process.env.PAPER_PROTECT_FLOOR_X || 0.85);
const MATURE_MIN_SCORE = Number(process.env.PAPER_MATURE_MIN_SCORE || 80);
const MATURE_MAX_MCAP = Number(process.env.PAPER_MATURE_MAX_MCAP || 400_000);
// Pair-age cap for the pullback setup. Paper 12-14..12-20 (20 closed): 3–6h 3/7 reached 2x, 6–48h 2/7, 2–14 days 0/6;
// the journal backtest agrees (1–14d bucket is the worst). Older pairs are left to Воскрешение (14d+) / Спящий.
const MATURE_MAX_AGE_H = Number(process.env.PAPER_MATURE_MAX_AGE_H || 48);
// Setups that open no new paper trades; already open ones are still managed to the end and the journal /
// sleeper_calls keep recording signals cleanly.
// - sol_mature_pullback paused 12-22: 23 closed, -6.8% ROI (-14% per bet without top outlier).
// - sol_sleeper paused 01-02: 26 closed, 4W/22L (15.4% WR), -$284.92 (-21.9% ROI); sleeper_calls 21% >=2x.
// PAPER_PAUSED_SETUPS= (empty) resumes everything.
const PAUSED_SETUPS = new Set(String(process.env.PAPER_PAUSED_SETUPS ?? 'sol_mature_pullback,sol_sleeper').split(',').map((s) => s.trim()).filter(Boolean));
const FIRST_PULLBACK_MAX_AGE_H = 6; // under 6h the "pullback" is the first dip after the first wave
const SLEEPER_MIN_PEAK_MCAP = Number(process.env.PAPER_SLEEPER_MIN_PEAK || 250_000);
const SLEEPER_MIN_MCAP = Number(process.env.PAPER_SLEEPER_MIN_MCAP || 40_000);
const SLEEPER_MAX_MCAP = Number(process.env.PAPER_SLEEPER_MAX_MCAP || 150_000);
const SLEEPER_MIN_LIQ = Number(process.env.PAPER_SLEEPER_MIN_LIQ || 20_000);
const SLEEPER_MIN_VOL1H = Number(process.env.PAPER_SLEEPER_MIN_VOL1H || 8_000);
const SLEEPER_MAX_CH1H = Number(process.env.PAPER_SLEEPER_MAX_CH1H || 45);
const SLEEPER_MAX_FROM_LOW_X = Number(process.env.PAPER_SLEEPER_MAX_FROM_LOW_X || 3.0);
const SLEEPER_SL_PCT = Number(process.env.PAPER_SLEEPER_SL_PCT || 0.40);
// Moonbag (last 10% after TP2 4x): trailing stop -50% from peak, never below 2.0x. Most runners end <10% of their
// peak, so an untrailed tail usually rode back to ~0; this locks >=2x on it and still lets it run toward 10x.
const MOONBAG_TRAIL_DD = Number(process.env.PAPER_MOONBAG_TRAIL_DD || 0.50);
const MOONBAG_FLOOR_X = Number(process.env.PAPER_MOONBAG_FLOOR_X || 2.0);

db.exec(`
  CREATE TABLE IF NOT EXISTS paper_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chain TEXT NOT NULL DEFAULT 'solana',
    mint TEXT NOT NULL,
    symbol TEXT NOT NULL,
    setup_id TEXT NOT NULL,
    setup_label TEXT NOT NULL,
    score INTEGER NOT NULL DEFAULT 0,
    opened_at INTEGER NOT NULL,
    closed_at INTEGER,
    status TEXT NOT NULL DEFAULT 'OPEN',
    entry_mcap REAL NOT NULL,
    fill_mcap REAL NOT NULL,
    cur_mcap REAL NOT NULL,
    peak_mcap REAL NOT NULL,
    min_mcap REAL NOT NULL,
    sl_pct REAL NOT NULL DEFAULT 0.40,
    bet_usd REAL NOT NULL DEFAULT 20,
    net_cost_usd REAL NOT NULL DEFAULT 19.55,
    remaining_share REAL NOT NULL DEFAULT 1.0,
    realized_usd REAL NOT NULL DEFAULT 0,
    fees_usd REAL NOT NULL DEFAULT 0,
    tp1_hit INTEGER NOT NULL DEFAULT 0,
    tp2_hit INTEGER NOT NULL DEFAULT 0,
    tp3_hit INTEGER NOT NULL DEFAULT 0,
    exit_reason TEXT,
    events_json TEXT NOT NULL DEFAULT '[]',
    updated_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_paper_status ON paper_trades(status, opened_at);
  CREATE INDEX IF NOT EXISTS idx_paper_chain_mint ON paper_trades(chain, mint, opened_at);
`);

let monitorTimer = null;
let pollBusy = false;

function isPaperEnabled() {
  if (process.env.PAPER_TRADING === '0') return false;
  return process.env.RADAR_RUNNER === 'local' || process.env.PAPER_TRADING === '1';
}

function r2(n) {
  return Math.round(Number(n || 0) * 100) / 100;
}

function fmtK(n) {
  const v = Number(n || 0);
  if (v >= 1_000_000) return `$${(v / 1_000_000).toFixed(2)}M`;
  if (v >= 1_000) return `$${(v / 1_000).toFixed(1)}K`;
  return `$${v.toFixed(0)}`;
}

function computeSmartStats(smartInside = [], fallbackHolding = 0) {
  const list = Array.isArray(smartInside) ? smartInside : [];
  const smarts = list.filter((w) => w && w.tier !== 'New Whale');
  if (smarts.length) {
    const holdingList = smarts.filter((w) => w.ok);
    const holding = holdingList.length;
    const total = smarts.length;
    const exited = Math.max(0, total - holding);
    const holdingUsd = holdingList.reduce((acc, w) => acc + Number(w.buyUsd || 0), 0);
    const tierSCount = holdingList.filter((w) => w.tier === 'S').length;
    const strongSmart = holding >= 1 && holding >= exited && (holdingUsd >= 400 || holdingUsd === 0);
    return { total, holding, exited, holdingUsd, tierSCount, strongSmart };
  }
  const holding = Number(fallbackHolding || 0);
  return { total: holding, holding, exited: 0, holdingUsd: 0, tierSCount: 0, strongSmart: holding >= 1 };
}

/**
 * Classifies whether a freshly discovered ACTIVE candidate qualifies for our top paper-trading setups.
 * Returns { id, label, slPct } or null.
 */
function classifyPaperSetup(cand) {
  if (!cand) return null;
  const c = normalizeChain(cand.chain || 'solana');
  const mcap = Number(cand.mcap || 0);
  const liq = Number(cand.liquidity || 0);
  const vol5m = Number(cand.vol5m ?? cand.volume_5m ?? 0);
  const vol1h = Number(cand.vol1h ?? cand.volume_1h ?? 0);
  const vol6h = Number(cand.vol6h ?? cand.volume_6h ?? 0);
  const ch1h = Number(cand.ch1h ?? cand.price_change_1h ?? 0);
  const ch5m = Number(cand.ch5m ?? cand.price_change_5m ?? 0);
  const score = Number(cand.score || 0);
  const cvd = Number(cand.cvdPct ?? cand.cvd_pct ?? 50);
  const dd = Math.abs(Number(cand.drawdownPct ?? cand.drawdown_pct ?? 0));
  const ageHours = Number(cand.ageHours ?? cand.age_hours ?? 0);
  const isVeteranRevival = Boolean(cand.isVeteranRevival);
  const sm = computeSmartStats(cand.smartInside || cand.walletsInside, cand.smartHoldingCount);

  // Common live-tape & safety guards
  const minVol5m = c === 'bsc' ? 400 : 500;
  const rawTop10 = cand.top10Pct ?? cand.top10_pct;
  if (c === 'solana' && rawTop10 != null && Number(rawTop10) <= 0) return null;
  if (mcap < 40000 || mcap > 850000) return null;
  if (liq < 6000) return null;
  if (ch1h <= -15 || ch5m <= -8) return null;
  if (vol5m > 0 && vol5m < minVol5m) return null;
  if (vol6h > 0 && vol1h < (vol6h / 6) * 0.35 && vol1h < 35000) return null;

  // 1. Solana Veteran Revival (14d+ old cult waking up) -> SL -30%
  // Study 01-02 (320 closed revival_events): $100–350K + ch1h>=0 -> 18.1% >=2x, +4.2% ROI30 (+8.7% ROI40);
  // $350K+ -> 6.2% >=2x, -4.7% ROI (0/10 paper entries >$350K ever reached 2x).
  if (
    c === 'solana' &&
    isVeteranRevival &&
    mcap >= 100000 && mcap <= REVIVAL_MAX_MCAP &&
    ch1h >= 0 &&
    dd <= 55 &&
    score >= 65 &&
    (cvd <= 0 || cvd >= 40) &&
    vol1h >= 8000
  ) {
    return { id: 'sol_revival', label: '🧟 Воскрешение', slPct: 0.30 };
  }

  // 2. Solana Multi-Smart / Tier-S Wallet-First -> SL -40%
  const isSolMultiSmart = c === 'solana' && sm.strongSmart && (
    sm.holding >= 2 || (sm.tierSCount >= 1 && score >= 65 && ageHours >= 3)
  );
  if (isSolMultiSmart && (cvd <= 0 || cvd >= 48) && vol1h >= 8000) {
    return { id: 'sol_wallet_first', label: '🚨 Wallet-First', slPct: 0.40 };
  }

  // 3. Solana Pullback (3h–48h, DD 15-55%, $100K-<$400K, Score >=80) -> SL -40%
  if (
    c === 'solana' &&
    !isVeteranRevival &&
    ageHours >= 3 && ageHours < MATURE_MAX_AGE_H &&
    dd >= 15 && dd <= 55 &&
    mcap >= 100000 && mcap < MATURE_MAX_MCAP &&
    score >= MATURE_MIN_SCORE &&
    (cvd <= 0 || cvd >= 48) &&
    vol1h >= 12000
  ) {
    const label = ageHours < FIRST_PULLBACK_MAX_AGE_H ? '🌊 Первый откат' : '🔥 Зрелый откат';
    return { id: 'sol_mature_pullback', label, slPct: 0.40 };
  }

  // 4. BSC Early Smart (<$250K + >=2 smarts holding) -> SL -30%
  // Disabled by default (path-exact backtest negative with SL; re-enable via PAPER_ENABLE_BSC=1 during BNB season)
  if (
    ENABLE_BSC_PAPER &&
    c === 'bsc' &&
    mcap < 250000 &&
    sm.holding >= 2 && sm.strongSmart &&
    (cvd <= 0 || cvd >= 48) &&
    vol1h >= 6000
  ) {
    return { id: 'bsc_smart_early', label: '🔥 BSC <$250K + смарты', slPct: 0.30 };
  }

  return null;
}

function getAvailableCashUsd() {
  const agg = db.prepare(`
    SELECT COALESCE(SUM(bet_usd), 0) AS spent, COALESCE(SUM(realized_usd), 0) AS returned
    FROM paper_trades
  `).get();
  return r2(START_BANKROLL_USD - Number(agg?.spent || 0) + Number(agg?.returned || 0));
}

/**
 * Shared cross-setup anti-duplicate & re-entry guard for (chain, mint).
 * Counts cooldown from trade CLOSE (COALESCE(closed_at, opened_at)), not opened_at.
 */
function canReenterPaperMint(chain, mint, now = Date.now()) {
  const rows = db.prepare(`
    SELECT id, status, setup_id, opened_at, closed_at, fill_mcap, peak_mcap, tp1_hit, realized_usd, bet_usd
    FROM paper_trades
    WHERE chain = ? AND mint = ?
    ORDER BY COALESCE(closed_at, opened_at) DESC, opened_at DESC
  `).all(chain, mint);
  if (!rows.length) return { ok: true };

  let recentLosses = 0;
  for (const r of rows) {
    if (r.status === 'OPEN') return { ok: false, reason: 'open' };
    const refAt = Number(r.closed_at || r.opened_at || 0);
    const elapsed = now - refAt;
    if (elapsed < COOLDOWN_MS) return { ok: false, reason: 'cooldown' };
    const fill = Number(r.fill_mcap || 0);
    const peak = Number(r.peak_mcap || 0);
    const hit2x = Boolean(r.tp1_hit) || (fill > 0 && peak >= fill * TP1_X);
    if (hit2x && elapsed < WIN_COOLDOWN_MS) return { ok: false, reason: 'win_cooldown' };
    if (Number(r.realized_usd || 0) <= Number(r.bet_usd || 0) && elapsed < LOSS_BAN_MS) {
      recentLosses += 1;
    }
  }
  if (recentLosses >= 2) return { ok: false, reason: 'repeat_losses' };
  return { ok: true };
}

/**
 * Returns true if the mint had any recent paper trade or sleeper wakeup within REVIVAL_DORMANCY_MS (14d).
 * Stops sol_revival from re-entering active/recently-traded coins whose signal_journal.created_at is old.
 */
function hasRecentRevivalActivity(chain, mint, now = Date.now()) {
  const since = now - REVIVAL_DORMANCY_MS;
  const pt = db.prepare(`
    SELECT 1 FROM paper_trades
    WHERE chain = ? AND mint = ? AND COALESCE(closed_at, opened_at) >= ?
    LIMIT 1
  `).get(chain, mint, since);
  if (pt) return true;
  if (chain === 'solana') {
    try {
      const sc = db.prepare(`
        SELECT 1 FROM sleeper_calls
        WHERE mint = ? AND called_at >= ?
        LIMIT 1
      `).get(mint, since);
      if (sc) return true;
    } catch { /* sleeper_calls may be absent in minimal tests */ }
  }
  return false;
}

/**
 * Called immediately inside scanner.evaluateCandidate() at discovery time when status === 'ACTIVE'.
 * Executes a simulated market buy with +2% slippage + 1% fee + $0.25 gas.
 */
function maybeOpenPaperTrade(cand, { forceEnable = false, ignorePause = false, notify = true } = {}) {
  if (!forceEnable && !isPaperEnabled()) return null;
  const setup = classifyPaperSetup(cand);
  if (!setup || (!ignorePause && PAUSED_SETUPS.has(setup.id))) return null;

  const c = normalizeChain(cand.chain || 'solana');
  const mint = normalizeAddress(cand.mint, c);
  if (!mint) return null;

  const now = Number(cand.now || Date.now());

  const entryMcap = Number(cand.mcap || 0);
  if (!(entryMcap > 0)) return null;

  // Prevent duplicate open trade or re-entry within cooldown / win-cooldown / repeat-loss ban
  if (!canReenterPaperMint(c, mint, now).ok) return null;

  // Revival requires real 14d dormancy across our own trades and sleeper wakeups too,
  // not just signal_journal.created_at (which stays frozen at first-ever discovery).
  if (setup.id === 'sol_revival' && hasRecentRevivalActivity(c, mint, now)) return null;

  // Historical ATH & fresh-discovery guard:
  // - Inspect ALL prior signal_journal rows (ignoring any row inserted on this exact tick <=60s ago)
  //   plus signals.ath_mcap so duplicate/stale waves can never mask earlier history.
  // - Within the same 72h wave: enforce MAX_SIGNAL_AGE_MIN (30m) for already-mature / TG-alerted setups,
  //   or MAX_MATURE_WAIT_MIN (6h) for immature (<3h / score <65) tokens maturing for the first time.
  // - After 72h (multi-wave re-entries): leave second waves strictly to `sol_revival` (14d+ Воскрешение).
  //   Block `sol_mature_pullback` (and `bsc_smart_early`) from re-entering prior journal waves or entering
  //   any token down >65% from its full observed historical ATH (even if 24h OHLCV only shows a small pullback).
  try {
    let histAthMcap = Number(cand.athMcap || 0);
    try {
      const sigAth = db.prepare(`
        SELECT ath_mcap FROM signals
        WHERE mint = ? AND COALESCE(chain, 'solana') = ?
        LIMIT 1
      `).get(mint, c);
      if (sigAth && Number(sigAth.ath_mcap || 0) > histAthMcap) {
        histAthMcap = Number(sigAth.ath_mcap);
      }
    } catch { /* signals table may be absent in minimal tests */ }

    const allJRows = db.prepare(`
      SELECT score, stream_label, entry_mcap, peak_mcap, max_x, created_at, factors_json FROM signal_journal
      WHERE mint = ? AND COALESCE(chain, 'solana') = ?
      ORDER BY created_at ASC
    `).all(mint, c);

    // Exclude a brand-new row inserted milliseconds ago on this scan if checking prior history
    const priorRows = allJRows.filter((r) => (now - Number(r.created_at || 0)) > 60_000);
    let histMaxX = 1;
    for (const r of priorRows) {
      const e = Number(r.entry_mcap || 0);
      const p = Number(r.peak_mcap || 0);
      if (p > histAthMcap) histAthMcap = p;
      if (e > histAthMcap) histAthMcap = e;
      const rx = Math.max(Number(r.max_x || 1), e > 0 && p > 0 ? p / e : 1);
      if (rx > histMaxX) histMaxX = rx;
    }

    const ddFromHistAthPct = histAthMcap > 0
      ? Math.max(0, ((histAthMcap - entryMcap) / histAthMcap) * 100)
      : 0;

    // Non-revival pullback/early setups must never buy a token down >65% from its full observed ATH
    if (setup.id === 'sol_mature_pullback' || setup.id === 'bsc_smart_early') {
      if (ddFromHistAthPct > 65) return null;
    }

    if (priorRows.length > 0) {
      const jRow = priorRows[priorRows.length - 1];
      const signalAgeMin = (now - Number(jRow.created_at)) / 60000;
      const withinSameWave = signalAgeMin >= -5 && signalAgeMin < 72 * 60;
      if (withinSameWave) {
        let jf = {};
        try { jf = JSON.parse(jRow.factors_json || '{}'); } catch {}
        const jEntry = Number(jRow.entry_mcap || 0);
        const jPeak = Number(jRow.peak_mcap || 0);
        const tgAlertAt = Number(jf.tgAlertAt || 0);
        const initScore = Number(jRow.score || 0);
        const initAgeH = jf.ageHours != null ? Number(jf.ageHours) : 99;
        const wasAlreadyMatureSetup = Boolean(jf.isVeteranRevival) || (initScore >= 65 && initAgeH >= 3);

        // Always block entries that already bled >15% below initial discovery
        if (jEntry > 0 && entryMcap < jEntry * 0.85) return null;

        if (tgAlertAt > 0) {
          const tgAgeMin = (now - tgAlertAt) / 60000;
          if (tgAgeMin > MAX_SIGNAL_AGE_MIN) return null;
          const tgBase = Number(jf.tgAlertMcap || jEntry || 0);
          if (tgBase > 0 && (entryMcap < tgBase * 0.85 || entryMcap > tgBase * 1.15)) return null;
          if (jEntry > 0 && jPeak >= jEntry * 1.35 && entryMcap < jPeak * 0.80) return null;
        } else if (wasAlreadyMatureSetup) {
          if (signalAgeMin > MAX_SIGNAL_AGE_MIN) return null;
          if (jEntry > 0 && entryMcap > jEntry * 1.15) return null;
          if (jEntry > 0 && jPeak >= jEntry * 1.35 && entryMcap < jPeak * 0.80) return null;
        } else {
          // Immature journal entry maturing into a valid setup for the first time
          if (signalAgeMin > MAX_MATURE_WAIT_MIN) return null;
        }
      } else if (signalAgeMin >= 72 * 60) {
        // Multi-day re-entry after a prior journal wave:
        // Leave second waves strictly to 14d+ Воскрешение (`sol_revival`) AFTER real dormancy (>=14d since prior wave).
        if (setup.id === 'sol_mature_pullback' || setup.id === 'bsc_smart_early') {
          return null;
        }
        if (setup.id === 'sol_revival' && signalAgeMin < 14 * 24 * 60) {
          return null;
        }
        // For Wallet-First, still block dead-cat bounces on tokens that already pumped 3x+ and dumped >65%
        if (setup.id === 'sol_wallet_first' && histMaxX >= 3.0 && ddFromHistAthPct > 65) {
          return null;
        }
      }
    }
  } catch { /* signal_journal may be absent in minimal tests */ }

  // Enforce active-risk cap (trades before 2x TP1) and total open cap
  const openStats = db.prepare(`
    SELECT
      COUNT(*) AS total_open,
      SUM(CASE WHEN tp1_hit = 0 THEN 1 ELSE 0 END) AS risk_open
    FROM paper_trades WHERE status = 'OPEN'
  `).get();
  if (Number(openStats?.risk_open || 0) >= MAX_ACTIVE_RISK) return null;
  if (Number(openStats?.total_open || 0) >= MAX_TOTAL_OPEN) return null;

  const cash = getAvailableCashUsd();
  if (cash < BET_USD) return null;

  const fillMcap = entryMcap * (1 + ENTRY_SLIPPAGE);
  const entryFee = r2(BET_USD * SWAP_FEE_PCT + GAS_FEE_USD);
  const netCostUsd = r2(Math.max(0.01, BET_USD - entryFee));
  const symbol = String(cand.symbol || 'TOKEN').slice(0, 24);
  const events = [{
    at: now,
    type: 'BUY',
    mcap: Math.round(entryMcap),
    fillMcap: Math.round(fillMcap),
    share: 1.0,
    usd: BET_USD,
    fee: entryFee,
    ch1h: Number(Number(cand.ch1h ?? cand.price_change_1h ?? 0).toFixed(1)),
    dd: Number(Math.abs(Number(cand.drawdownPct ?? cand.drawdown_pct ?? 0)).toFixed(1)),
    ageH: Number(Number(cand.ageHours ?? cand.age_hours ?? 0).toFixed(1)),
    cvd: Number(Number(cand.cvdPct ?? cand.cvd_pct ?? 50).toFixed(1)),
    vol1h: Math.round(Number(cand.vol1h ?? cand.volume_1h ?? 0))
  }];

  const info = db.prepare(`
    INSERT INTO paper_trades (
      chain, mint, symbol, setup_id, setup_label, score,
      opened_at, closed_at, status,
      entry_mcap, fill_mcap, cur_mcap, peak_mcap, min_mcap,
      sl_pct, bet_usd, net_cost_usd, remaining_share, realized_usd, fees_usd,
      tp1_hit, tp2_hit, tp3_hit, exit_reason, events_json, updated_at
    ) VALUES (
      ?, ?, ?, ?, ?, ?,
      ?, NULL, 'OPEN',
      ?, ?, ?, ?, ?,
      ?, ?, ?, 1.0, 0, ?,
      0, 0, 0, NULL, ?, ?
    )
  `).run(
    c, mint, symbol, setup.id, setup.label, Math.round(Number(cand.score || 0)),
    now,
    entryMcap, fillMcap, entryMcap, entryMcap, entryMcap,
    setup.slPct, BET_USD, netCostUsd, entryFee,
    JSON.stringify(events), now
  );

  const id = Number(info.lastInsertRowid);
  try {
    addLog(
      'paper',
      `[PAPER] BUY $${symbol} (${c === 'bsc' ? 'BNB' : 'SOL'}) @ ${fmtK(entryMcap)} (fill ${fmtK(fillMcap)}, $${BET_USD}, SL -${Math.round(setup.slPct * 100)}%, ${setup.label})`
    );
  } catch {}

  const opened = {
    id,
    chain: c,
    mint,
    symbol,
    setup,
    setupLabel: setup.label,
    slPct: setup.slPct,
    score: Math.round(Number(cand.score || 0)),
    entryMcap,
    fillMcap,
    betUsd: BET_USD,
    entryFee,
    liquidity: Number(cand.liquidity || 0),
    vol1h: Number(cand.vol1h ?? cand.volume_1h ?? 0),
    vol5m: Number(cand.vol5m ?? cand.volume_5m ?? 0),
    ch1h: Number(cand.ch1h ?? cand.price_change_1h ?? 0),
    cvdPct: Number(cand.cvdPct ?? cand.cvd_pct ?? 50),
    drawdownPct: Math.abs(Number(cand.drawdownPct ?? cand.drawdown_pct ?? 0)),
    ageHours: Number(cand.ageHours ?? cand.age_hours ?? 0),
    smartHoldingCount: Number(cand.smartHoldingCount || 0)
  };
  if (notify) {
    sendPaperOpenAlert(opened).catch(() => {});
  }

  return opened;
}

/**
 * Called by sleeperRadar.runSleeperPass() whenever a verified sleeper wakeup fires.
 * Enforces the tightened sleeper thresholds (1st wave >= $250K, entry $40K-$150K, liq >= $20K),
 * cooldown, active-risk cap, and bankroll checks, then executes the same $50 simulated buy.
 */
function maybeOpenSleeperPaperTrade(call, { forceEnable = false, ignorePause = false, notify = true } = {}) {
  if (!forceEnable && !isPaperEnabled()) return null;
  if (!ignorePause && PAUSED_SETUPS.has('sol_sleeper')) return null;
  if (!call) return null;

  const c = 'solana';
  const mint = normalizeAddress(call.mint, c);
  if (!mint) return null;

  const now = Number(call.now || Date.now());
  const entryMcap = Number(call.entryMcap || 0);
  const firstWavePeak = Number(call.firstWavePeak || 0);
  const liq = Number(call.liq || 0);
  const vol1h = Number(call.vol1h || 0);
  const vol5m = Number(call.vol5m || 0);
  const ch1h = Number(call.ch1h || 0);
  const buyRatio = Number(call.buyRatio ?? 50);
  const fromLowX = Number(call.fromLowX || 1);
  const ageHours = Number(call.ageHours || 0);

  if (!(entryMcap >= SLEEPER_MIN_MCAP && entryMcap <= SLEEPER_MAX_MCAP)) return null;
  if (firstWavePeak < SLEEPER_MIN_PEAK_MCAP) return null;
  if (liq < SLEEPER_MIN_LIQ) return null;
  if (vol1h < SLEEPER_MIN_VOL1H) return null;
  if (vol5m > 0 && vol5m < 500) return null;
  if (ch1h <= -15 || ch1h > SLEEPER_MAX_CH1H) return null;
  if (fromLowX > SLEEPER_MAX_FROM_LOW_X) return null;
  if (buyRatio > 0 && buyRatio < 50) return null;

  // Prevent duplicate open trade or re-entry within cooldown / win-cooldown / repeat-loss ban
  if (!canReenterPaperMint(c, mint, now).ok) return null;

  // Enforce active-risk cap and total open cap
  const openStats = db.prepare(`
    SELECT
      COUNT(*) AS total_open,
      SUM(CASE WHEN tp1_hit = 0 THEN 1 ELSE 0 END) AS risk_open
    FROM paper_trades WHERE status = 'OPEN'
  `).get();
  if (Number(openStats?.risk_open || 0) >= MAX_ACTIVE_RISK) return null;
  if (Number(openStats?.total_open || 0) >= MAX_TOTAL_OPEN) return null;

  const cash = getAvailableCashUsd();
  if (cash < BET_USD) return null;

  const setup = { id: 'sol_sleeper', label: '🌱 Спящий', slPct: SLEEPER_SL_PCT };
  const fillMcap = entryMcap * (1 + ENTRY_SLIPPAGE);
  const entryFee = r2(BET_USD * SWAP_FEE_PCT + GAS_FEE_USD);
  const netCostUsd = r2(Math.max(0.01, BET_USD - entryFee));
  const symbol = String(call.symbol || 'TOKEN').slice(0, 24);
  const ddFromPeak = firstWavePeak > 0
    ? Math.max(0, ((firstWavePeak - entryMcap) / firstWavePeak) * 100)
    : 0;

  const events = [{
    at: now,
    type: 'BUY',
    mcap: Math.round(entryMcap),
    fillMcap: Math.round(fillMcap),
    share: 1.0,
    usd: BET_USD,
    fee: entryFee,
    ch1h: Number(ch1h.toFixed(1)),
    dd: Number(ddFromPeak.toFixed(1)),
    ageH: Number(ageHours.toFixed(1)),
    cvd: Number(buyRatio.toFixed(1)),
    vol1h: Math.round(vol1h),
    firstWavePeak: Math.round(firstWavePeak),
    fromLowX: Number(fromLowX.toFixed(2))
  }];

  const info = db.prepare(`
    INSERT INTO paper_trades (
      chain, mint, symbol, setup_id, setup_label, score,
      opened_at, closed_at, status,
      entry_mcap, fill_mcap, cur_mcap, peak_mcap, min_mcap,
      sl_pct, bet_usd, net_cost_usd, remaining_share, realized_usd, fees_usd,
      tp1_hit, tp2_hit, tp3_hit, exit_reason, events_json, updated_at
    ) VALUES (
      ?, ?, ?, ?, ?, 0,
      ?, NULL, 'OPEN',
      ?, ?, ?, ?, ?,
      ?, ?, ?, 1.0, 0, ?,
      0, 0, 0, NULL, ?, ?
    )
  `).run(
    c, mint, symbol, setup.id, setup.label,
    now,
    entryMcap, fillMcap, entryMcap, entryMcap, entryMcap,
    setup.slPct, BET_USD, netCostUsd, entryFee,
    JSON.stringify(events), now
  );

  const id = Number(info.lastInsertRowid);
  try {
    addLog(
      'paper',
      `[PAPER] BUY $${symbol} (SOL) @ ${fmtK(entryMcap)} (fill ${fmtK(fillMcap)}, $${BET_USD}, SL -${Math.round(setup.slPct * 100)}%, ${setup.label}, 1w ${fmtK(firstWavePeak)}, ${fromLowX.toFixed(1)}x off low)`
    );
  } catch {}

  const opened = {
    id,
    chain: c,
    mint,
    symbol,
    setup,
    setupLabel: setup.label,
    slPct: setup.slPct,
    score: 0,
    firstWavePeak,
    fromLowX,
    entryMcap,
    fillMcap,
    betUsd: BET_USD,
    entryFee,
    liquidity: liq,
    vol1h,
    vol5m,
    ch1h,
    cvdPct: buyRatio,
    drawdownPct: ddFromPeak,
    ageHours,
    smartHoldingCount: 0
  };
  if (notify) {
    sendPaperOpenAlert(opened).catch(() => {});
  }

  return opened;
}

function executeSellLeg(trade, shareToSell, execMcap, legType, now) {
  const share = Math.min(Number(trade.remaining_share || 0), Number(shareToSell || 0));
  if (share <= 0.0001) return { netOut: 0, fee: 0 };

  const fillMcap = Number(trade.fill_mcap || trade.entry_mcap || 1);
  const ratio = Math.max(0, Number(execMcap || 0) / fillMcap);
  const gross = Number(trade.net_cost_usd || 0) * share * ratio;
  const fee = gross > 0 ? r2(Math.min(gross, gross * SWAP_FEE_PCT + GAS_FEE_USD)) : 0;
  const netOut = r2(Math.max(0, gross - fee));

  trade.remaining_share = Math.max(0, Math.round((Number(trade.remaining_share) - share) * 10000) / 10000);
  trade.realized_usd = r2(Number(trade.realized_usd || 0) + netOut);
  trade.fees_usd = r2(Number(trade.fees_usd || 0) + fee);
  trade.events.push({
    at: now,
    type: legType,
    mcap: Math.round(Number(execMcap || 0)),
    x: Number((Number(execMcap || 0) / fillMcap).toFixed(2)),
    share: Number(share.toFixed(2)),
    usd: netOut,
    fee
  });
  return { netOut, fee };
}

/**
 * Evaluates a single open trade against a live market snapshot { mcap, liquidity }.
 * Pure DB update helper (also directly unit-testable with synthetic prices).
 */
function processTradeTick(row, liveMcap, liveLiq = null, now = Date.now(), { notify = true } = {}) {
  const trade = { ...row };
  try { trade.events = JSON.parse(row.events_json || '[]'); } catch { trade.events = []; }
  if (!Array.isArray(trade.events)) trade.events = [];
  const prevEventCount = trade.events.length;

  const fillMcap = Number(trade.fill_mcap || trade.entry_mcap || 1);
  const ageH = (now - Number(trade.opened_at || now)) / 3600000;
  const validPrice = Number.isFinite(liveMcap) && liveMcap > 0;
  const deadLiq = liveLiq !== null && Number.isFinite(liveLiq) && liveLiq < 500;

  let curMcap = validPrice ? liveMcap : Number(trade.cur_mcap || fillMcap);
  if (deadLiq) curMcap = 0;

  trade.cur_mcap = curMcap;
  if (curMcap > Number(trade.peak_mcap || 0)) trade.peak_mcap = curMcap;
  if (curMcap > 0 && (Number(trade.min_mcap || 0) <= 0 || curMcap < Number(trade.min_mcap))) {
    trade.min_mcap = curMcap;
  }

  const x = fillMcap > 0 ? curMcap / fillMcap : 0;
  const slLevel = 1 - Number(trade.sl_pct || 0.40);
  const logs = [];

  // 1) Dead / rugged pool (liq < $500 after 5 min)
  if (deadLiq && ageH >= 0.08) {
    executeSellLeg(trade, trade.remaining_share, 0, 'RUG', now);
    trade.status = 'CLOSED';
    trade.closed_at = now;
    trade.exit_reason = trade.tp1_hit ? 'TP1 → RUG' : 'RUG (нет ликвы)';
    logs.push(`RUG $${trade.symbol}: закрыт в $0 (итог ${fmtPnl(trade)})`);
  } else if (validPrice) {
    // 2) Stop-Loss (only BEFORE TP1 @ 2x; fills honestly at live gapped-down market price minus exit slippage)
    const peakXPreTp1 = fillMcap > 0 ? Number(trade.peak_mcap || fillMcap) / fillMcap : 1;
    const protectActive = peakXPreTp1 >= PRE_TP1_PROTECT_TRIGGER_X && PRE_TP1_PROTECT_FLOOR_X > slLevel;
    if (!trade.tp1_hit && protectActive && x <= PRE_TP1_PROTECT_FLOOR_X) {
      const execMcap = curMcap * (1 - EXIT_SLIPPAGE);
      executeSellLeg(trade, trade.remaining_share, execMcap, 'PROTECT_SL', now);
      trade.status = 'CLOSED';
      trade.closed_at = now;
      trade.exit_reason = `Защита -${Math.round((1 - PRE_TP1_PROTECT_FLOOR_X) * 100)}% (${x.toFixed(2)}x / пик ${peakXPreTp1.toFixed(2)}x)`;
      logs.push(`PROTECT_SL $${trade.symbol} @ ${fmtK(curMcap)} (${x.toFixed(2)}x после пика ${peakXPreTp1.toFixed(2)}x, итог ${fmtPnl(trade)})`);
    } else if (!trade.tp1_hit && x <= slLevel) {
      const execMcap = curMcap * (1 - EXIT_SLIPPAGE);
      executeSellLeg(trade, trade.remaining_share, execMcap, 'SL', now);
      trade.status = 'CLOSED';
      trade.closed_at = now;
      trade.exit_reason = `SL -${Math.round(Number(trade.sl_pct) * 100)}% (${Math.round((x - 1) * 100)}%)`;
      logs.push(`SL $${trade.symbol} @ ${fmtK(curMcap)} (${x.toFixed(2)}x, итог ${fmtPnl(trade)})`);
    } else {
      // 3) TP Ladder (conservative limit-order fills: capped at exact target X minus exit slippage)
      if (!trade.tp1_hit && x >= TP1_X && trade.remaining_share > 0) {
        const targetMcap = fillMcap * TP1_X * (1 - EXIT_SLIPPAGE);
        executeSellLeg(trade, TP1_SHARE, targetMcap, 'TP1 2x', now);
        trade.tp1_hit = 1;
        logs.push(`TP1 2x $${trade.symbol}: продано 50% (осталось ${Math.round(trade.remaining_share * 100)}%)`);
      }
      if (!trade.tp2_hit && x >= TP2_X && trade.remaining_share > 0) {
        const targetMcap = fillMcap * TP2_X * (1 - EXIT_SLIPPAGE);
        executeSellLeg(trade, TP2_SHARE, targetMcap, 'TP2 4x', now);
        trade.tp2_hit = 1;
        logs.push(`TP2 4x $${trade.symbol}: продано 40% (хвост ${Math.round(trade.remaining_share * 100)}%)`);
      }
      if (!trade.tp3_hit && x >= TP3_X && trade.remaining_share > 0) {
        const targetMcap = fillMcap * TP3_X * (1 - EXIT_SLIPPAGE);
        executeSellLeg(trade, trade.remaining_share, targetMcap, 'TP3 10x', now);
        trade.tp3_hit = 1;
        trade.status = 'CLOSED';
        trade.closed_at = now;
        trade.exit_reason = 'TP 10x HIT!';
        logs.push(`TP3 10x $${trade.symbol}: хвост продан! Итог ${fmtPnl(trade)}`);
      }

      // 3b) Post-TP1 trailing stop (-40% from peak, floor 1.0x BE) active between 2x and 4x.
      // Protects 50% remaining share against rugs/fades (87.5% of 4x+ runners stay within -40% of peak).
      // Once TP2 (4x) locks in 90% of the trade, the 10% moonbag stays free to run to 10x.
      if (trade.status === 'OPEN' && trade.tp1_hit && !trade.tp2_hit && trade.remaining_share > 0) {
        const peakX = fillMcap > 0 ? Math.max(TP1_X, Number(trade.peak_mcap || fillMcap) / fillMcap) : TP1_X;
        const trailStopX = Math.max(POST_TP1_FLOOR_X, peakX * (1 - POST_TP1_TRAIL_DD));
        if (x <= trailStopX) {
          const execMcap = curMcap * (1 - EXIT_SLIPPAGE);
          executeSellLeg(trade, trade.remaining_share, execMcap, 'TRAIL_SL', now);
          trade.status = 'CLOSED';
          trade.closed_at = now;
          trade.exit_reason = `Трейл -${Math.round(POST_TP1_TRAIL_DD * 100)}% (${x.toFixed(2)}x / пик ${peakX.toFixed(2)}x)`;
          logs.push(`TRAIL_SL $${trade.symbol} @ ${fmtK(curMcap)} (${x.toFixed(2)}x от пика ${peakX.toFixed(2)}x, итог ${fmtPnl(trade)})`);
        }
      }

      // 3c) Moonbag trailing stop after TP2 (-50% from peak, floor 2.0x), creeps up while the price rises
      if (trade.status === 'OPEN' && trade.tp2_hit && !trade.tp3_hit && trade.remaining_share > 0) {
        const peakX = fillMcap > 0 ? Math.max(TP2_X, Number(trade.peak_mcap || fillMcap) / fillMcap) : TP2_X;
        const tailStopX = Math.max(MOONBAG_FLOOR_X, peakX * (1 - MOONBAG_TRAIL_DD));
        if (x <= tailStopX) {
          const execMcap = curMcap * (1 - EXIT_SLIPPAGE);
          executeSellLeg(trade, trade.remaining_share, execMcap, 'TRAIL_SL', now);
          trade.status = 'CLOSED';
          trade.closed_at = now;
          trade.exit_reason = `TP 4x + хвост по трейлу (${x.toFixed(2)}x / пик ${peakX.toFixed(2)}x)`;
          logs.push(`TAIL_TRAIL $${trade.symbol} @ ${fmtK(curMcap)} (${x.toFixed(2)}x от пика ${peakX.toFixed(2)}x, итог ${fmtPnl(trade)})`);
        }
      }

      // 4) Timeouts & dead-moonbag cleanup
      if (trade.status === 'OPEN') {
        if (!trade.tp1_hit && ageH >= MAX_HOLD_PRE_TP1_H) {
          const execMcap = curMcap * (1 - EXIT_SLIPPAGE);
          executeSellLeg(trade, trade.remaining_share, execMcap, 'TIMEOUT', now);
          trade.status = 'CLOSED';
          trade.closed_at = now;
          trade.exit_reason = `Таймаут ${MAX_HOLD_PRE_TP1_H}ч (${x.toFixed(2)}x)`;
          logs.push(`TIMEOUT $${trade.symbol} @ ${x.toFixed(2)}x (итог ${fmtPnl(trade)})`);
        } else if (trade.tp1_hit && ((x <= 0.12 && ageH >= 24) || ageH >= MAX_HOLD_MOONBAG_H)) {
          const execMcap = curMcap * (1 - EXIT_SLIPPAGE);
          executeSellLeg(trade, trade.remaining_share, execMcap, 'CLOSE_TAIL', now);
          trade.status = 'CLOSED';
          trade.closed_at = now;
          trade.exit_reason = trade.tp2_hit
            ? (x <= 0.12 ? 'TP 4x + хвост 0' : 'TP 4x + хвост закрыт')
            : (x <= 0.12 ? 'TP 2x + остаток 0' : 'TP 2x + таймаут');
          logs.push(`CLOSE $${trade.symbol} (${trade.exit_reason}, итог ${fmtPnl(trade)})`);
        }
      }
    }
  }

  db.prepare(`
    UPDATE paper_trades SET
      status = ?, closed_at = ?, cur_mcap = ?, peak_mcap = ?, min_mcap = ?,
      remaining_share = ?, realized_usd = ?, fees_usd = ?,
      tp1_hit = ?, tp2_hit = ?, tp3_hit = ?, exit_reason = ?, events_json = ?, updated_at = ?
    WHERE id = ?
  `).run(
    trade.status, trade.closed_at || null, trade.cur_mcap, trade.peak_mcap, trade.min_mcap,
    trade.remaining_share, trade.realized_usd, trade.fees_usd,
    trade.tp1_hit, trade.tp2_hit, trade.tp3_hit, trade.exit_reason || null,
    JSON.stringify(trade.events), now, trade.id
  );

  for (const msg of logs) {
    try { addLog('paper', `[PAPER] ${msg}`); } catch {}
  }

  if (notify && trade.events.length > prevEventCount) {
    const newEvents = trade.events.slice(prevEventCount);
    const cash = trade.status === 'CLOSED' ? getAvailableCashUsd() : null;
    for (const ev of newEvents) {
      sendPaperEventAlert(trade, ev, cash).catch(() => {});
    }
  }

  return trade;
}

function fmtPnl(trade) {
  const pnl = r2(Number(trade.realized_usd || 0) - Number(trade.bet_usd || 0));
  return `${pnl >= 0 ? '+' : ''}$${pnl.toFixed(2)}`;
}

function purgeInvalidPaperTrades() {
  if (!PURGED_MINTS || !PURGED_MINTS.size) return 0;
  let removed = 0;
  const del = db.prepare('DELETE FROM paper_trades WHERE mint = ? OR LOWER(mint) = ?');
  for (const m of PURGED_MINTS) {
    const info = del.run(m, String(m).toLowerCase());
    removed += Number(info?.changes || 0);
  }
  if (removed > 0) {
    try { addLog('paper', `[PAPER] Удалено ${removed} невалидных сделок (чёрный список / опасный контракт)`); } catch {}
  }
  return removed;
}

/**
 * Fetches live DexScreener prices for all OPEN paper positions and updates SL / TP / PnL.
 * Makes 0 network calls when there are no open trades.
 */
async function updatePaperPositions() {
  if (pollBusy) return { skipped: true };
  purgeInvalidPaperTrades();
  const openRows = db.prepare(`SELECT * FROM paper_trades WHERE status = 'OPEN' ORDER BY opened_at ASC`).all();
  if (!openRows.length) return { checked: 0, closed: 0 };

  pollBusy = true;
  try {
    const now = Date.now();
    const byChain = new Map();
    for (const r of openRows) {
      const c = normalizeChain(r.chain || 'solana');
      if (!byChain.has(c)) byChain.set(c, []);
      byChain.get(c).push(r);
    }

    let checked = 0;
    let closed = 0;

    for (const [c, rows] of byChain.entries()) {
      const mints = [...new Set(rows.map((r) => normalizeAddress(r.mint, c)).filter(Boolean))];
      let dexMap = new Map();
      try {
        dexMap = await getDexTokensBatch(mints, c);
      } catch {
        continue;
      }

      for (const r of rows) {
        const mint = normalizeAddress(r.mint, c);
        const pair = dexMap.get(mint);
        if (!pair || pair._suspectPrice) continue;
        const liveMcap = Number(pair.marketCap || pair.fdv || 0);
        const liveLiq = Number(pair.liquidity?.usd ?? NaN);
        const res = processTradeTick(r, liveMcap, Number.isFinite(liveLiq) ? liveLiq : null, now);
        checked++;
        if (res.status === 'CLOSED') closed++;
      }
    }

    return { checked, closed };
  } finally {
    pollBusy = false;
  }
}

function startPaperMonitor() {
  if (!isPaperEnabled() || monitorTimer) return;
  const ms = Math.max(15, POLL_SEC) * 1000;
  monitorTimer = setInterval(() => {
    updatePaperPositions().catch(() => {});
  }, ms);
  if (typeof monitorTimer.unref === 'function') monitorTimer.unref();
}

function stopPaperMonitor() {
  if (monitorTimer) {
    clearInterval(monitorTimer);
    monitorTimer = null;
  }
}

function enrichTradeRow(r) {
  const fillMcap = Number(r.fill_mcap || r.entry_mcap || 1);
  const curMcap = Number(r.cur_mcap || fillMcap);
  const peakMcap = Number(r.peak_mcap || fillMcap);
  const curX = fillMcap > 0 ? Number((curMcap / fillMcap).toFixed(2)) : 0;
  const peakX = fillMcap > 0 ? Number((peakMcap / fillMcap).toFixed(2)) : 0;
  const remShare = Number(r.remaining_share || 0);
  const markValUsd = r.status === 'OPEN' && remShare > 0
    ? r2(Number(r.net_cost_usd || 0) * remShare * (curMcap / fillMcap))
    : 0;
  const totalValUsd = r2(Number(r.realized_usd || 0) + markValUsd);
  const pnlUsd = r2(totalValUsd - Number(r.bet_usd || 0));
  const pnlPct = Number(r.bet_usd || 0) > 0 ? Number(((pnlUsd / Number(r.bet_usd)) * 100).toFixed(1)) : 0;
  let events = [];
  try { events = JSON.parse(r.events_json || '[]'); } catch {}

  const trailStopX = (r.status === 'OPEN' && r.tp1_hit && !r.tp2_hit)
    ? Number(Math.max(POST_TP1_FLOOR_X, Math.max(TP1_X, peakX) * (1 - POST_TP1_TRAIL_DD)).toFixed(2))
    : (r.status === 'OPEN' && r.tp2_hit && !r.tp3_hit)
      ? Number(Math.max(MOONBAG_FLOOR_X, Math.max(TP2_X, peakX) * (1 - MOONBAG_TRAIL_DD)).toFixed(2))
      : null;

  return {
    id: r.id,
    chain: r.chain,
    mint: r.mint,
    symbol: r.symbol,
    setupId: r.setup_id,
    setupLabel: r.setup_label,
    score: r.score,
    status: r.status,
    openedAt: r.opened_at,
    closedAt: r.closed_at || null,
    entryMcap: Math.round(Number(r.entry_mcap || 0)),
    fillMcap: Math.round(fillMcap),
    curMcap: Math.round(curMcap),
    peakMcap: Math.round(peakMcap),
    curX,
    peakX,
    slPct: Number(r.sl_pct || 0.40),
    trailStopX,
    betUsd: r2(r.bet_usd),
    remainingShare: remShare,
    realizedUsd: r2(r.realized_usd),
    markValUsd,
    feesUsd: r2(r.fees_usd),
    pnlUsd,
    pnlPct,
    tp1Hit: Boolean(r.tp1_hit),
    tp2Hit: Boolean(r.tp2_hit),
    tp3Hit: Boolean(r.tp3_hit),
    exitReason: r.exit_reason || null,
    events,
    updatedAt: r.updated_at
  };
}

function getPaperSnapshot({ forceInclude = false } = {}) {
  if (!forceInclude && !isPaperEnabled()) return null;

  const rows = db.prepare(`SELECT * FROM paper_trades ORDER BY opened_at DESC LIMIT 200`).all();
  const all = rows.map(enrichTradeRow);
  const open = all.filter((t) => t.status === 'OPEN');
  const closed = all.filter((t) => t.status === 'CLOSED');

  const cashUsd = getAvailableCashUsd();
  const openValueUsd = r2(open.reduce((acc, t) => acc + t.markValUsd, 0));
  const equityUsd = r2(cashUsd + openValueUsd);
  const totalPnlUsd = r2(equityUsd - START_BANKROLL_USD);
  const totalPnlPct = START_BANKROLL_USD > 0 ? Number(((totalPnlUsd / START_BANKROLL_USD) * 100).toFixed(1)) : 0;

  const aggClosed = db.prepare(`
    SELECT
      COUNT(*) AS cnt,
      COALESCE(SUM(realized_usd - bet_usd), 0) AS pnl,
      SUM(CASE WHEN realized_usd > bet_usd THEN 1 ELSE 0 END) AS wins,
      SUM(CASE WHEN realized_usd <= bet_usd THEN 1 ELSE 0 END) AS losses,
      COALESCE(SUM(fees_usd), 0) AS fees
    FROM paper_trades WHERE status = 'CLOSED'
  `).get();
  const aggOpenFees = db.prepare(`SELECT COALESCE(SUM(fees_usd), 0) AS fees FROM paper_trades WHERE status = 'OPEN'`).get();

  const realizedPnlUsd = r2(aggClosed?.pnl || 0);
  const unrealizedPnlUsd = r2(open.reduce((acc, t) => acc + t.pnlUsd, 0));
  const totalFeesUsd = r2(Number(aggClosed?.fees || 0) + Number(aggOpenFees?.fees || 0));
  const closedCount = Number(aggClosed?.cnt || 0);
  const wins = Number(aggClosed?.wins || 0);
  const losses = Number(aggClosed?.losses || 0);
  const winrate = closedCount > 0 ? Math.round((wins / closedCount) * 100) : 0;
  const activeRiskCount = open.filter((t) => !t.tp1Hit).length;

  // Per-setup breakdown (all trades, open + closed)
  const setupMap = new Map();
  for (const t of all) {
    const cur = setupMap.get(t.setupId) || {
      id: t.setupId,
      label: t.setupLabel,
      paused: PAUSED_SETUPS.has(t.setupId),
      total: 0,
      open: 0,
      closed: 0,
      wins: 0,
      pnlUsd: 0
    };
    cur.total++;
    if (t.status === 'OPEN') cur.open++;
    else {
      cur.closed++;
      if (t.pnlUsd > 0) cur.wins++;
    }
    cur.pnlUsd = r2(cur.pnlUsd + t.pnlUsd);
    setupMap.set(t.setupId, cur);
  }

  return {
    enabled: true,
    updatedAt: Date.now(),
    config: {
      startBankrollUsd: START_BANKROLL_USD,
      betUsd: BET_USD,
      maxActiveRisk: MAX_ACTIVE_RISK,
      maxTotalOpen: MAX_TOTAL_OPEN,
      maxSignalAgeMin: MAX_SIGNAL_AGE_MIN,
      entrySlippagePct: Math.round(ENTRY_SLIPPAGE * 1000) / 10,
      exitSlippagePct: Math.round(EXIT_SLIPPAGE * 1000) / 10,
      feePct: Math.round(SWAP_FEE_PCT * 1000) / 10,
      gasUsd: GAS_FEE_USD
    },
    cashUsd,
    openValueUsd,
    equityUsd,
    totalPnlUsd,
    totalPnlPct,
    realizedPnlUsd,
    unrealizedPnlUsd,
    feesUsd: totalFeesUsd,
    openCount: open.length,
    activeRiskCount,
    closedCount,
    wins,
    losses,
    winrate,
    bySetup: [...setupMap.values()].sort((a, b) => b.pnlUsd - a.pnlUsd),
    open: open.slice(0, 30),
    closed: closed.slice(0, 60)
  };
}

module.exports = {
  classifyPaperSetup,
  canReenterPaperMint,
  hasRecentRevivalActivity,
  maybeOpenPaperTrade,
  maybeOpenSleeperPaperTrade,
  processTradeTick,
  purgeInvalidPaperTrades,
  updatePaperPositions,
  startPaperMonitor,
  stopPaperMonitor,
  getPaperSnapshot,
  isPaperEnabled
};
