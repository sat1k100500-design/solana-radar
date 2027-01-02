'use strict';

/**
 * Sleeper / Re-Accumulation Radar (Solana, pre-trend wakeup detector).
 *
 * Watches tokens that already had a real first wave ($50K+ MCap), dumped >=55% into a base,
 * and are forgotten by DexScreener/GeckoTerminal trends — auto-fed from:
 *   1) curve_migrations (every Pump.fun -> PumpSwap migration with peak_24h >= $50K)
 *   2) signals & signal_journal (every token ever scanned or manually checked)
 *   3) direct hook from checkSingleToken() for manual lookups
 *
 * Scans candidates in cheap 30-mint DexScreener batches (~10-15 reqs per pass, 0 Helius credits),
 * detects early demand wakeups ($40K-$300K, >=1.7x off trough, accelerating volume & buy flow),
 * logs calls + price paths into SQLite (`sleeper_calls`, `sleeper_path`), and fires a Telegram alert.
 */

const { db, addLog } = require('./db');
const { PURGED_MINTS, normalizeAddress, isBlacklistedMint } = require('./config');
const { getDexTokensBatch, getGeckoOhlcv } = require('./providers');
const { sendSleeperWakeupAlert } = require('./telegram');
const { maybeOpenSleeperPaperTrade } = require('./paperTrader');

const MAX_WATCH_AGE_DAYS = Number(process.env.SLEEPER_MAX_AGE_DAYS || 28);
const MIN_REST_HOURS = Number(process.env.SLEEPER_MIN_REST_H || 16);
const MIN_FIRST_WAVE_MCAP = Number(process.env.SLEEPER_MIN_PEAK_MCAP || 50_000);
const MAX_FIRST_WAVE_MCAP = Number(process.env.SLEEPER_MAX_PEAK_MCAP || 5_000_000);
const WAKE_MIN_FIRST_WAVE_MCAP = Number(process.env.SLEEPER_WAKE_MIN_PEAK_MCAP || 250_000);
const DUMP_RATIO_MAX = 0.45; // must drop >=55% from first-wave peak (min_mcap <= 45% of peak)
const WAKE_MIN_MCAP = Number(process.env.SLEEPER_WAKE_MIN_MCAP || 40_000);
const WAKE_MAX_MCAP = Number(process.env.SLEEPER_WAKE_MAX_MCAP || 150_000);
const WAKE_MIN_LIQ = Number(process.env.SLEEPER_WAKE_MIN_LIQ || 20_000);
const WAKE_MIN_VOL1H = Number(process.env.SLEEPER_WAKE_MIN_VOL1H || 8_000);
const WAKE_MIN_VOL5M = Number(process.env.SLEEPER_WAKE_MIN_VOL5M || 500);
const WAKE_MIN_FROM_LOW_X = Number(process.env.SLEEPER_MIN_FROM_LOW_X || 1.7);
const WAKE_COOLDOWN_MS = Number(process.env.SLEEPER_COOLDOWN_H || 168) * 3600 * 1000; // 7d per mint (was 72h)
const TRACK_HOURS = 96;
const MAX_BATCH_PER_PASS = Number(process.env.SLEEPER_MAX_BATCH || 420);

db.exec(`
  CREATE TABLE IF NOT EXISTS sleeper_watch (
    mint TEXT PRIMARY KEY,
    symbol TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'migration',
    created_at INTEGER NOT NULL,
    first_wave_peak REAL NOT NULL DEFAULT 0,
    min_mcap REAL NOT NULL DEFAULT 0,
    low_seen_at INTEGER,
    top10_pct REAL,
    last_mcap REAL NOT NULL DEFAULT 0,
    last_liq REAL NOT NULL DEFAULT 0,
    last_vol5m REAL NOT NULL DEFAULT 0,
    last_vol1h REAL NOT NULL DEFAULT 0,
    last_vol6h REAL NOT NULL DEFAULT 0,
    last_ch1h REAL NOT NULL DEFAULT 0,
    last_ch6h REAL NOT NULL DEFAULT 0,
    last_ch24h REAL NOT NULL DEFAULT 0,
    last_buy_ratio REAL NOT NULL DEFAULT 0,
    dumped INTEGER NOT NULL DEFAULT 0,
    stage TEXT NOT NULL DEFAULT 'SLEEPING',
    last_called_at INTEGER,
    last_checked_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_sleeper_watch_stage ON sleeper_watch(stage, dumped, last_checked_at);

  CREATE TABLE IF NOT EXISTS sleeper_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mint TEXT NOT NULL,
    symbol TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'migration',
    called_at INTEGER NOT NULL,
    first_wave_peak REAL NOT NULL DEFAULT 0,
    trough_mcap REAL NOT NULL DEFAULT 0,
    from_low_x REAL NOT NULL DEFAULT 1,
    entry_mcap REAL NOT NULL,
    entry_liq REAL NOT NULL DEFAULT 0,
    entry_vol1h REAL NOT NULL DEFAULT 0,
    entry_vol5m REAL NOT NULL DEFAULT 0,
    entry_ch1h REAL NOT NULL DEFAULT 0,
    entry_ch6h REAL NOT NULL DEFAULT 0,
    entry_buy_ratio REAL NOT NULL DEFAULT 50,
    cur_mcap REAL NOT NULL,
    peak_mcap REAL NOT NULL,
    min_mcap REAL NOT NULL,
    max_x REAL NOT NULL DEFAULT 1,
    max_dd_pct REAL NOT NULL DEFAULT 0,
    verdict TEXT NOT NULL DEFAULT 'ACTIVE',
    closed_at INTEGER,
    updated_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_sleeper_calls_mint ON sleeper_calls(mint, called_at);
  CREATE INDEX IF NOT EXISTS idx_sleeper_calls_open ON sleeper_calls(closed_at, called_at);

  CREATE TABLE IF NOT EXISTS sleeper_path (
    call_id INTEGER NOT NULL,
    ts INTEGER NOT NULL,
    mcap REAL NOT NULL,
    liq REAL NOT NULL DEFAULT 0,
    vol1h REAL NOT NULL DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_sleeper_path_call ON sleeper_path(call_id, ts);
`);

// Base verified from hourly candles of the pool (2026-12-15): the imported min_mcap had no timestamp and was often the
// low right after migration, BEFORE the first wave (ADAM: "503K → 35.9K" while it never traded at 35K after the peak).
for (const [col, type] of [['true_peak', 'REAL'], ['peak_at', 'INTEGER'], ['trough_after', 'REAL'], ['trough_at', 'INTEGER'], ['base_checked_at', 'INTEGER'], ['base_err', 'TEXT']]) {
  try { db.exec(`ALTER TABLE sleeper_watch ADD COLUMN ${col} ${type}`); } catch { /* exists */ }
}
const BASE_TTL_MS = 2 * 3600_000;
const MAX_BASE_CHECKS_PER_PASS = Number(process.env.SLEEPER_MAX_BASE_CHECKS || 8);

let scanBusy = false;

function isIgnoredMint(mint) {
  if (!mint) return true;
  const m = String(mint).trim();
  if (!m || m.length < 30) return true;
  if (PURGED_MINTS.has(m) || PURGED_MINTS.has(m.toLowerCase())) return true;
  if (isBlacklistedMint(m, 'solana')) return true;
  return false;
}

function r1(n) { return Math.round(Number(n || 0) * 10) / 10; }
function r2(n) { return Math.round(Number(n || 0) * 100) / 100; }

function upsertSleeperWatch({
  mint,
  symbol = '',
  name = '',
  source = 'radar',
  createdAt = Date.now(),
  peakMcap = 0,
  minMcap = 0,
  curMcap = 0,
  top10Pct = null
}) {
  const m = normalizeAddress(mint, 'solana');
  if (isIgnoredMint(m)) return false;
  const peak = Number(peakMcap || 0);
  if (!(peak >= MIN_FIRST_WAVE_MCAP && peak <= MAX_FIRST_WAVE_MCAP)) return false;
  if (top10Pct != null && Number(top10Pct) > 42) return false;

  const now = Date.now();
  const minCand = [Number(minMcap || 0), Number(curMcap || 0)].filter((v) => v > 0);
  const initMin = minCand.length ? Math.min(...minCand) : peak;
  const isDumped = initMin > 0 && initMin <= peak * DUMP_RATIO_MAX ? 1 : 0;

  const existing = db.prepare('SELECT mint, first_wave_peak, min_mcap, dumped, created_at, symbol, name, source, top10_pct FROM sleeper_watch WHERE mint = ?').get(m);
  if (!existing) {
    db.prepare(`
      INSERT INTO sleeper_watch (
        mint, symbol, name, source, created_at, first_wave_peak, min_mcap, low_seen_at,
        top10_pct, last_mcap, dumped, stage, last_checked_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'SLEEPING', 0, ?)
    `).run(
      m,
      String(symbol || 'TOKEN').slice(0, 24),
      String(name || '').slice(0, 60),
      source,
      Number(createdAt || now),
      peak,
      initMin,
      now,
      top10Pct != null ? Number(top10Pct) : null,
      Number(curMcap || initMin || 0),
      isDumped,
      now
    );
    return true;
  }

  const nextPeak = Math.max(Number(existing.first_wave_peak || 0), peak);
  const prevMin = Number(existing.min_mcap || 0);
  const nextMin = prevMin > 0 && initMin > 0 ? Math.min(prevMin, initMin) : (prevMin || initMin);
  const nextDumped = (existing.dumped || (nextMin > 0 && nextMin <= nextPeak * DUMP_RATIO_MAX)) ? 1 : 0;
  const nextCreated = Math.min(Number(existing.created_at || now), Number(createdAt || now));

  db.prepare(`
    UPDATE sleeper_watch SET
      symbol = CASE WHEN symbol = '' OR symbol = 'TOKEN' THEN ? ELSE symbol END,
      name = CASE WHEN name = '' THEN ? ELSE name END,
      created_at = ?,
      first_wave_peak = ?,
      min_mcap = ?,
      top10_pct = COALESCE(?, top10_pct),
      dumped = ?,
      updated_at = ?
    WHERE mint = ?
  `).run(
    String(symbol || existing.symbol || 'TOKEN').slice(0, 24),
    String(name || existing.name || '').slice(0, 60),
    nextCreated,
    nextPeak,
    nextMin,
    top10Pct != null ? Number(top10Pct) : null,
    nextDumped,
    now,
    m
  );
  return false;
}

/**
 * Public hook called by scanner.checkSingleToken() so any SOL token the user inspects
 * manually is immediately enrolled in the sleeper watchlist.
 */
function registerSleeperCandidate(signal) {
  if (!signal || (signal.chain && signal.chain !== 'solana')) return false;
  const peak = Math.max(Number(signal.ath_mcap || signal.athMcap || 0), Number(signal.mcap || 0));
  if (!(peak >= MIN_FIRST_WAVE_MCAP)) return false;
  const ageH = Number(signal.age_hours || signal.ageHours || 0);
  const createdAt = ageH > 0 ? Date.now() - ageH * 3600 * 1000 : Number(signal.first_seen_at || Date.now());
  return upsertSleeperWatch({
    mint: signal.mint,
    symbol: signal.symbol || 'TOKEN',
    name: signal.name || '',
    source: 'manual',
    createdAt,
    peakMcap: peak,
    minMcap: Number(signal.mcap || 0),
    curMcap: Number(signal.mcap || 0),
    top10Pct: signal.top10_pct != null ? Number(signal.top10_pct) : null
  });
}

/**
 * Syncs newly graduated migrations + scanned/journaled tokens into sleeper_watch.
 * Runs cheaply on local SQLite (no external API calls).
 */
function syncSleeperUniverse() {
  const now = Date.now();
  const minCreated = now - MAX_WATCH_AGE_DAYS * 24 * 3600 * 1000;
  let added = 0;

  // 1. Pump.fun -> PumpSwap migrations from curve_migrations
  try {
    const migs = db.prepare(`
      SELECT mint, symbol, name, migrated_at, peak_24h, min_mcap, cur_mcap, m_top10
      FROM curve_migrations
      WHERE migrated_at >= ?
        AND peak_24h >= ? AND peak_24h <= ?
        AND (m_top10 IS NULL OR m_top10 <= 40)
        AND COALESCE(invalid, 0) = 0
      ORDER BY migrated_at DESC
      LIMIT 1200
    `).all(minCreated, MIN_FIRST_WAVE_MCAP, MAX_FIRST_WAVE_MCAP);
    for (const r of migs) {
      if (upsertSleeperWatch({
        mint: r.mint,
        symbol: r.symbol,
        name: r.name,
        source: 'migration',
        createdAt: Number(r.migrated_at || now),
        peakMcap: Number(r.peak_24h || 0),
        minMcap: 0, // curve_migrations.min_mcap has no time: often the post-migration low BEFORE the peak
        curMcap: Number(r.cur_mcap || 0),
        top10Pct: r.m_top10 != null ? Number(r.m_top10) : null
      })) added++;
    }
  } catch { /* curve_migrations may be absent in minimal tests */ }

  // 2. All SOL signals we ever scanned or manually checked (ACTIVE or REJECTED)
  try {
    const sigs = db.prepare(`
      SELECT mint, symbol, name, first_seen_at, age_hours, ath_mcap, mcap, top10_pct
      FROM signals
      WHERE COALESCE(chain, 'solana') = 'solana'
        AND first_seen_at >= ?
        AND MAX(COALESCE(ath_mcap, 0), COALESCE(mcap, 0)) >= ?
        AND MAX(COALESCE(ath_mcap, 0), COALESCE(mcap, 0)) <= ?
        AND (top10_pct IS NULL OR top10_pct <= 42)
      ORDER BY first_seen_at DESC
      LIMIT 600
    `).all(minCreated, MIN_FIRST_WAVE_MCAP, MAX_FIRST_WAVE_MCAP);
    for (const r of sigs) {
      const peak = Math.max(Number(r.ath_mcap || 0), Number(r.mcap || 0));
      const born = Number(r.age_hours || 0) > 0
        ? Math.min(Number(r.first_seen_at || now), now - Number(r.age_hours) * 3600 * 1000)
        : Number(r.first_seen_at || now);
      if (upsertSleeperWatch({
        mint: r.mint,
        symbol: r.symbol,
        name: r.name,
        source: 'radar',
        createdAt: born,
        peakMcap: peak,
        minMcap: Number(r.mcap || 0),
        curMcap: Number(r.mcap || 0),
        top10Pct: r.top10_pct != null ? Number(r.top10_pct) : null
      })) added++;
    }
  } catch {}

  // 3. Signal journal entries (covers historical peaks even if signal row was pruned)
  try {
    const jRows = db.prepare(`
      SELECT mint, symbol, created_at, entry_mcap, peak_mcap, min_mcap, current_mcap
      FROM signal_journal
      WHERE COALESCE(chain, 'solana') = 'solana'
        AND created_at >= ?
        AND MAX(COALESCE(peak_mcap, 0), COALESCE(entry_mcap, 0)) >= ?
        AND MAX(COALESCE(peak_mcap, 0), COALESCE(entry_mcap, 0)) <= ?
      ORDER BY created_at DESC
      LIMIT 600
    `).all(minCreated, MIN_FIRST_WAVE_MCAP, MAX_FIRST_WAVE_MCAP);
    for (const r of jRows) {
      const peak = Math.max(Number(r.peak_mcap || 0), Number(r.entry_mcap || 0));
      if (upsertSleeperWatch({
        mint: r.mint,
        symbol: r.symbol,
        name: '',
        source: 'journal',
        createdAt: Number(r.created_at || now),
        peakMcap: peak,
        minMcap: 0, // journal min can come before the journal peak
        curMcap: Number(r.current_mcap || 0),
        top10Pct: null
      })) added++;
    }
  } catch {}

  // Prune very old dead entries (>45 days without activity)
  db.prepare('DELETE FROM sleeper_watch WHERE created_at < ? AND (last_called_at IS NULL OR last_called_at < ?)').run(
    now - 45 * 24 * 3600 * 1000,
    now - 14 * 24 * 3600 * 1000
  );

  return { added };
}

function computeSleeperVerdict(maxX, maxDdPct, curMcap, entryMcap, liq) {
  const isRug = maxDdPct <= -90 || (entryMcap > 0 && curMcap > 0 && curMcap <= entryMcap * 0.10) || (liq > 0 && liq < 2500 && curMcap < 10000);
  if (isRug) {
    if (maxX >= 3) return '3x → RUG';
    if (maxX >= 2) return '2x → RUG';
    return 'RUG -90%';
  }
  if (maxX >= 5) return '5x+ HIT';
  if (maxX >= 3) return '3x+ HIT';
  if (maxX >= 2) return '2x HIT';
  return 'ACTIVE';
}

/**
 * Pure predicate evaluating whether a watched sleeper is waking up cleanly right now.
 * Exported for unit tests.
 */
function evaluateSleeperWakeup(watch, pair, now = Date.now()) {
  if (!watch || !pair) return { stage: 'SLEEPING', call: false, reason: 'no_data' };

  const mcap = Number(pair.marketCap || pair.fdv || 0);
  const liq = Number(pair.liquidity?.usd || 0);
  const vol5m = Number(pair.volume?.m5 || 0);
  const vol1h = Number(pair.volume?.h1 || 0);
  const vol6h = Number(pair.volume?.h6 || 0);
  const ch5m = Number(pair.priceChange?.m5 || 0);
  const ch1h = Number(pair.priceChange?.h1 || 0);
  const ch6h = Number(pair.priceChange?.h6 || 0);
  const buys1h = Number(pair.txns?.h1?.buys || 0);
  const sells1h = Number(pair.txns?.h1?.sells || 0);
  const totalTx1h = buys1h + sells1h;
  const buyRatio = totalTx1h > 0 ? (buys1h / totalTx1h) * 100 : 50;

  if (!(mcap > 0) || pair._suspectPrice) {
    return { stage: 'SLEEPING', call: false, reason: 'invalid_price', metrics: { mcap, liq, vol5m, vol1h, vol6h, ch1h, ch6h, buyRatio } };
  }

  // Verified base (hourly candles): the trough is measured only AFTER the first-wave peak
  const verified = Boolean(watch.base_checked_at) && Number(watch.trough_after || 0) > 0 && Number(watch.true_peak || 0) > 0;
  const peak = verified ? Number(watch.true_peak) : Number(watch.first_wave_peak || 0);
  const prevMin = verified ? Number(watch.trough_after) : Number(watch.min_mcap || 0);
  const minMcap = prevMin > 0 ? Math.min(prevMin, mcap) : mcap;
  const dumpedNow = peak > 0 && minMcap > 0 && minMcap <= peak * DUMP_RATIO_MAX;
  const dumped = verified ? dumpedNow : (Boolean(watch.dumped) || dumpedNow);
  const fromLowX = minMcap > 0 ? mcap / minMcap : 1;
  const ageHours = (now - Number(watch.created_at || now)) / 3600_000;
  const pairAgeHours = pair.pairCreatedAt ? (now - Number(pair.pairCreatedAt)) / 3600_000 : ageHours;
  const effAgeHours = Math.max(ageHours, pairAgeHours);

  const ch24h = Number(pair.priceChange?.h24 || 0);
  const metrics = { mcap, liq, vol5m, vol1h, vol6h, ch5m, ch1h, ch6h, ch24h, buys1h, sells1h, buyRatio: r1(buyRatio), peak, minMcap, dumped, verified, fromLowX: r2(fromLowX), effAgeHours: r1(effAgeHours) };

  if (mcap < 4000 || liq < 2000) {
    return { stage: 'DEAD', call: false, reason: 'dead', metrics };
  }
  if (!dumped || effAgeHours < MIN_REST_HOURS) {
    return { stage: 'SLEEPING', call: false, reason: !dumped ? 'not_dumped' : 'too_young', metrics };
  }
  if (peak < WAKE_MIN_FIRST_WAVE_MCAP) {
    return { stage: 'SLEEPING', call: false, reason: 'weak_first_wave', metrics };
  }

  // Already called recently (within 72h)
  if (watch.last_called_at && (now - Number(watch.last_called_at)) < WAKE_COOLDOWN_MS) {
    return { stage: 'CALLED', call: false, reason: 'cooldown', metrics };
  }

  // Early wakeup zone ($40K-$150K, Liq >= $20K, proven >= $250K first wave)
  const inWakeZone = mcap >= WAKE_MIN_MCAP && mcap <= WAKE_MAX_MCAP && liq >= WAKE_MIN_LIQ;
  const notOverextended = peak > 0 ? mcap <= peak * 1.45 : true;
  const bouncedOffLow = fromLowX >= WAKE_MIN_FROM_LOW_X;
  const volAccel = vol6h <= 0 || vol1h >= (vol6h / 6) * 1.35 || vol1h >= 25_000;
  const priceRising = (ch1h >= 8 || (ch6h >= 25 && ch1h >= 0)) && ch5m > -6;
  const buyPressure = totalTx1h >= 12 && buyRatio >= 50;

  const wakes = inWakeZone && notOverextended && bouncedOffLow && vol1h >= WAKE_MIN_VOL1H && vol5m >= WAKE_MIN_VOL5M && volAccel && priceRising && buyPressure;

  // "Warming up on base" watchlist (earlier visual radar before full breakout confirmation).
  // Still bleeding (6h down, 24h −30% or worse) is not warming, even after a flat hour.
  const notBleeding = ch6h >= 0 && ch1h >= -3 && ch24h >= -30;
  const isWarming = mcap >= 25_000 && mcap <= 200_000 && liq >= 15_000 && fromLowX >= 1.35 && (vol1h >= 3_000 || vol6h >= 15_000)
    && notBleeding && (ch1h >= 3 || ch6h >= 15);

  // Nothing is called or listed on an unverified base: the caller checks the candles and evaluates again
  if ((wakes || isWarming) && !verified) {
    return { stage: 'SLEEPING', call: false, reason: 'needs_base_check', needsBase: true, metrics };
  }
  if (wakes) return { stage: 'CALLED', call: true, reason: 'wakeup', metrics };
  return { stage: isWarming ? 'WAKING' : 'SLEEPING', call: false, reason: isWarming ? 'warming' : 'sleeping', metrics };
}

/**
 * First-wave peak and the trough AFTER it, from the pool's hourly candles (GeckoTerminal, free).
 * Candle bodies (open/close), not wicks: on thin pools an hourly wick is often one MEV print.
 * Prices are scaled to MCap with the live DexScreener mcap/price ratio. Cached BASE_TTL_MS; a failure is cached too.
 * @returns the watch row with true_peak / trough_after filled, or null when the base can't be verified
 */
async function verifyBase(w, pair, now = Date.now()) {
  if (w.base_checked_at && now - Number(w.base_checked_at) < BASE_TTL_MS) {
    return Number(w.trough_after || 0) > 0 ? w : null;
  }
  const save = db.prepare(`UPDATE sleeper_watch SET true_peak = ?, peak_at = ?, trough_after = ?, trough_at = ?, base_checked_at = ?, base_err = ? WHERE mint = ?`);
  const pool = pair?.pairAddress;
  const price = Number(pair?.priceUsd || 0);
  const mcap = Number(pair?.marketCap || pair?.fdv || 0);
  // A failure (mostly GeckoTerminal 429) is retried after 15 min, not after the full 2h TTL
  const fail = (err) => { save.run(null, null, null, null, now - BASE_TTL_MS + 15 * 60_000, err, w.mint); return null; };
  if (!pool || !(price > 0) || !(mcap > 0)) return fail('no pool/price');
  let candles = [];
  try { candles = await getGeckoOhlcv(pool, 1, 1000, 'solana', 'hour'); } catch { /* below */ }
  if (!Array.isArray(candles) || candles.length < 6) return fail(`candles ${candles?.length || 0}`);
  const scale = mcap / price;
  let pi = 0;
  let pv = 0;
  candles.forEach((c, i) => { const top = Math.max(Number(c[1]), Number(c[4])); if (top > pv) { pv = top; pi = i; } });
  let tv = Infinity;
  let ti = -1;
  for (let i = pi + 1; i < candles.length; i++) {
    const bot = Math.min(Number(candles[i][1]), Number(candles[i][4]));
    if (bot < tv) { tv = bot; ti = i; }
  }
  const truePeak = pv * scale;
  let trough = ti >= 0 ? tv * scale : mcap;
  let troughAt = ti >= 0 ? Number(candles[ti][0]) * 1000 : now;
  if (mcap < trough) { trough = mcap; troughAt = now; }
  if (!(truePeak > 0) || !(trough > 0)) return fail('bad candles');
  const peakAt = Number(candles[pi][0]) * 1000;
  save.run(truePeak, peakAt, trough, troughAt, now, null, w.mint);
  return { ...w, true_peak: truePeak, peak_at: peakAt, trough_after: trough, trough_at: troughAt, base_checked_at: now, base_err: null };
}

async function runSleeperScan({ notify = true } = {}) {
  if (scanBusy) return { skipped: true, reason: 'busy' };
  scanBusy = true;
  const now = Date.now();

  try {
    const syncRes = syncSleeperUniverse();

    // Pick candidates to check:
    // 1. All open sleeper_calls (< 96h) so their peak/min/verdict stay accurate
    const openCalls = db.prepare(`
      SELECT * FROM sleeper_calls
      WHERE closed_at IS NULL
      ORDER BY called_at DESC
    `).all();
    const openCallMints = new Set(openCalls.map((c) => c.mint));

    // 2. Active sleepers from sleeper_watch (prioritize dumped & waking, skip old DEAD tokens for 6h)
    const deadRecheckBefore = now - 6 * 3600 * 1000;
    const minCreated = now - MAX_WATCH_AGE_DAYS * 24 * 3600 * 1000;
    const watchRows = db.prepare(`
      SELECT * FROM sleeper_watch
      WHERE created_at >= ?
        AND (stage != 'DEAD' OR last_checked_at < ?)
      ORDER BY
        CASE stage WHEN 'WAKING' THEN 0 WHEN 'SLEEPING' THEN 1 WHEN 'CALLED' THEN 2 ELSE 3 END ASC,
        dumped DESC,
        last_checked_at ASC
      LIMIT ?
    `).all(minCreated, deadRecheckBefore, MAX_BATCH_PER_PASS);

    const mintsToFetch = [...new Set([
      ...openCallMints,
      ...watchRows.map((r) => r.mint)
    ])];

    if (!mintsToFetch.length) {
      return { added: syncRes.added, checked: 0, woken: 0, warming: 0, openUpdated: 0 };
    }

    const dexMap = await getDexTokensBatch(mintsToFetch, 'solana');

    let woken = 0;
    let warming = 0;
    let updatedWatch = 0;
    let baseChecks = 0;
    // A new low after the verified peak lowers the trough; a new high above the verified peak forces a fresh candle check
    const updBase = db.prepare(`
      UPDATE sleeper_watch SET
        trough_at = CASE WHEN trough_after > 0 AND ? < trough_after THEN ? ELSE trough_at END,
        trough_after = CASE WHEN trough_after > 0 AND ? < trough_after THEN ? ELSE trough_after END,
        base_checked_at = CASE WHEN true_peak > 0 AND ? > true_peak THEN NULL ELSE base_checked_at END
      WHERE mint = ?
    `);

    const updWatch = db.prepare(`
      UPDATE sleeper_watch SET
        symbol = COALESCE(NULLIF(?, ''), symbol),
        min_mcap = ?,
        low_seen_at = CASE WHEN ? < min_mcap OR min_mcap <= 0 THEN ? ELSE low_seen_at END,
        last_mcap = ?,
        last_liq = ?,
        last_vol5m = ?,
        last_vol1h = ?,
        last_vol6h = ?,
        last_ch1h = ?,
        last_ch6h = ?,
        last_ch24h = ?,
        last_buy_ratio = ?,
        dumped = ?,
        stage = ?,
        last_called_at = COALESCE(?, last_called_at),
        last_checked_at = ?,
        updated_at = ?
      WHERE mint = ?
    `);

    const insCall = db.prepare(`
      INSERT INTO sleeper_calls (
        mint, symbol, source, called_at, first_wave_peak, trough_mcap, from_low_x,
        entry_mcap, entry_liq, entry_vol1h, entry_vol5m, entry_ch1h, entry_ch6h, entry_buy_ratio,
        cur_mcap, peak_mcap, min_mcap, max_x, max_dd_pct, verdict, closed_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1.0, 0, 'ACTIVE', NULL, ?)
    `);

    const insPath = db.prepare(`
      INSERT INTO sleeper_path (call_id, ts, mcap, liq, vol1h) VALUES (?, ?, ?, ?, ?)
    `);

    // Exclude tokens currently in an active open paper trade from triggering duplicate sleeper call noise
    const openPaperMints = new Set();
    try {
      for (const r of db.prepare("SELECT mint FROM paper_trades WHERE chain = 'solana' AND status = 'OPEN'").all()) {
        openPaperMints.add(r.mint);
      }
    } catch {}

    for (const w of watchRows) {
      const pair = dexMap.get(w.mint);
      if (!pair) {
        db.prepare('UPDATE sleeper_watch SET last_checked_at = ? WHERE mint = ?').run(now, w.mint);
        continue;
      }
      updatedWatch++;
      let evalRes = evaluateSleeperWakeup(w, pair, now);
      if (evalRes.needsBase && baseChecks < MAX_BASE_CHECKS_PER_PASS) {
        if (!(w.base_checked_at && now - Number(w.base_checked_at) < BASE_TTL_MS)) baseChecks++;
        const verifiedRow = await verifyBase(w, pair, now);
        if (verifiedRow) evalRes = evaluateSleeperWakeup(verifiedRow, pair, now);
      }
      const m = evalRes.metrics || {};
      const sym = String(pair.baseToken?.symbol || w.symbol || 'TOKEN').slice(0, 24);
      const ch24h = Number(pair.priceChange?.h24 || 0);

      let calledAt = null;
      let nextStage = evalRes.stage;

      if (evalRes.call && !openPaperMints.has(w.mint)) {
        const info = insCall.run(
          w.mint,
          sym,
          w.source,
          now,
          Number(m.peak || w.first_wave_peak || 0),
          Number(m.minMcap || 0),
          Number(m.fromLowX || 1),
          Number(m.mcap || 0),
          Number(m.liq || 0),
          Number(m.vol1h || 0),
          Number(m.vol5m || 0),
          r1(m.ch1h),
          r1(m.ch6h),
          r1(m.buyRatio),
          Number(m.mcap || 0),
          Number(m.mcap || 0),
          Number(m.mcap || 0),
          now
        );
        const callId = Number(info.lastInsertRowid);
        insPath.run(callId, now, Number(m.mcap || 0), Number(m.liq || 0), Number(m.vol1h || 0));
        calledAt = now;
        woken++;
        addLog(
          'sleeper',
          `🌱 Пробуждение $${sym} @ $${(m.mcap / 1000).toFixed(1)}K (1-я волна $${(Number(m.peak || w.first_wave_peak) / 1000).toFixed(0)}K → дно $${(m.minMcap / 1000).toFixed(1)}K, ${m.fromLowX}x от дна, Vol1h $${(m.vol1h / 1000).toFixed(1)}K)`,
          'info'
        );

        try {
          const openedPaper = maybeOpenSleeperPaperTrade({
            mint: w.mint,
            symbol: sym,
            firstWavePeak: Number(m.peak || w.first_wave_peak || 0),
            troughMcap: Number(m.minMcap || 0),
            fromLowX: Number(m.fromLowX || 1),
            entryMcap: Number(m.mcap || 0),
            liq: Number(m.liq || 0),
            vol1h: Number(m.vol1h || 0),
            vol5m: Number(m.vol5m || 0),
            ch1h: r1(m.ch1h),
            buyRatio: r1(m.buyRatio),
            ageHours: Number(m.effAgeHours || 0),
            now
          }, { notify });
          if (openedPaper) openPaperMints.add(w.mint);
        } catch (e) {
          addLog('sleeper', `[PAPER] Ошибка открытия сделки по $${sym}: ${e.message}`, 'warn');
        }

        if (notify) {
          Promise.resolve(sendSleeperWakeupAlert({
            id: callId,
            mint: w.mint,
            symbol: sym,
            source: w.source,
            firstWavePeak: Number(m.peak || w.first_wave_peak || 0),
            troughMcap: Number(m.minMcap || 0),
            fromLowX: Number(m.fromLowX || 1),
            entryMcap: Number(m.mcap || 0),
            liq: Number(m.liq || 0),
            vol1h: Number(m.vol1h || 0),
            vol5m: Number(m.vol5m || 0),
            ch1h: r1(m.ch1h),
            ch6h: r1(m.ch6h),
            buys1h: Number(m.buys1h || 0),
            sells1h: Number(m.sells1h || 0),
            buyRatio: r1(m.buyRatio),
            ageHours: Number(m.effAgeHours || 0)
          })).catch(() => {});
        }
      } else if (evalRes.stage === 'WAKING') {
        warming++;
      } else if (evalRes.call && openPaperMints.has(w.mint)) {
        nextStage = 'WAKING';
        warming++;
      }

      updWatch.run(
        sym,
        Number(m.minMcap || w.min_mcap || 0),
        Number(m.mcap || 0),
        now,
        Number(m.mcap || 0),
        Number(m.liq || 0),
        Number(m.vol5m || 0),
        Number(m.vol1h || 0),
        Number(m.vol6h || 0),
        r1(m.ch1h),
        r1(m.ch6h),
        r1(ch24h),
        r1(m.buyRatio),
        m.dumped ? 1 : 0,
        nextStage,
        calledAt,
        now,
        now,
        w.mint
      );
      if (Number(m.mcap) > 0 && evalRes.reason !== 'invalid_price') {
        const mc = Number(m.mcap);
        updBase.run(mc, now, mc, mc, mc, w.mint);
      }
    }

    // Update outcomes & path for all open sleeper_calls
    let openUpdated = 0;
    const updCall = db.prepare(`
      UPDATE sleeper_calls SET
        cur_mcap = ?, peak_mcap = ?, min_mcap = ?, max_x = ?, max_dd_pct = ?,
        verdict = ?, closed_at = ?, updated_at = ?
      WHERE id = ?
    `);
    for (const c of openCalls) {
      const pair = dexMap.get(c.mint);
      const ageH = (now - Number(c.called_at || now)) / 3600_000;
      const curMcap = pair && !pair._suspectPrice ? Number(pair.marketCap || pair.fdv || 0) : Number(c.cur_mcap || 0);
      const curLiq = pair ? Number(pair.liquidity?.usd || 0) : 0;
      const curVol1h = pair ? Number(pair.volume?.h1 || 0) : 0;
      if (!(curMcap > 0)) {
        if (ageH >= TRACK_HOURS) {
          db.prepare('UPDATE sleeper_calls SET closed_at = ?, updated_at = ? WHERE id = ?').run(now, now, c.id);
        }
        continue;
      }

      const entry = Number(c.entry_mcap || curMcap);
      const peak = Math.max(Number(c.peak_mcap || entry), curMcap);
      const min = Math.min(Number(c.min_mcap || entry), curMcap);
      const maxX = entry > 0 ? r2(peak / entry) : 1;
      const maxDd = entry > 0 ? r1(((min - entry) / entry) * 100) : 0;
      const verdict = computeSleeperVerdict(maxX, maxDd, curMcap, entry, curLiq);
      const closedAt = (ageH >= TRACK_HOURS || verdict.includes('RUG')) ? now : null;

      updCall.run(curMcap, peak, min, maxX, maxDd, verdict, closedAt, now, c.id);
      insPath.run(c.id, now, curMcap, curLiq, curVol1h);
      openUpdated++;
    }

    return {
      added: syncRes.added,
      checked: updatedWatch,
      woken,
      warming,
      openUpdated
    };
  } finally {
    scanBusy = false;
  }
}

function getSleeperSnapshot() {
  const counts = db.prepare(`
    SELECT
      COUNT(*) AS total,
      SUM(CASE WHEN dumped = 1 THEN 1 ELSE 0 END) AS dumped,
      SUM(CASE WHEN stage = 'WAKING' THEN 1 ELSE 0 END) AS waking,
      SUM(CASE WHEN stage = 'DEAD' THEN 1 ELSE 0 END) AS dead,
      MAX(last_checked_at) AS last_checked
    FROM sleeper_watch
  `).get() || {};

  const calls = db.prepare(`
    SELECT * FROM sleeper_calls
    ORDER BY called_at DESC
    LIMIT 60
  `).all();

  const totalCalls = calls.length;
  const hit2x = calls.filter((c) => Number(c.max_x || 0) >= 2).length;
  const hit3x = calls.filter((c) => Number(c.max_x || 0) >= 3).length;
  const rugs = calls.filter((c) => String(c.verdict || '').includes('RUG')).length;

  const wakingRows = db.prepare(`
    SELECT mint, symbol, source, created_at, COALESCE(true_peak, first_wave_peak) AS first_wave_peak, COALESCE(trough_after, min_mcap) AS min_mcap,
           peak_at, trough_at, last_mcap, last_liq, last_vol1h, last_vol6h, last_ch1h, last_ch6h, last_buy_ratio, last_checked_at
    FROM sleeper_watch
    WHERE stage = 'WAKING' AND dumped = 1 AND last_mcap >= 25000 AND trough_after > 0
    ORDER BY last_vol1h DESC
    LIMIT 20
  `).all();

  return {
    updatedAt: Number(counts.last_checked || Date.now()),
    watchTotal: Number(counts.total || 0),
    watchDumped: Number(counts.dumped || 0),
    watchWaking: Number(counts.waking || 0),
    watchDead: Number(counts.dead || 0),
    stats: {
      total: totalCalls,
      hit2x,
      hit3x,
      rugs,
      hit2xPct: totalCalls ? Math.round((hit2x / totalCalls) * 100) : 0,
      hit3xPct: totalCalls ? Math.round((hit3x / totalCalls) * 100) : 0,
      rugPct: totalCalls ? Math.round((rugs / totalCalls) * 100) : 0
    },
    calls: calls.map((c) => ({
      id: c.id,
      mint: c.mint,
      symbol: c.symbol,
      source: c.source,
      calledAt: c.called_at,
      firstWavePeak: Math.round(c.first_wave_peak || 0),
      troughMcap: Math.round(c.trough_mcap || 0),
      fromLowX: r2(c.from_low_x),
      entryMcap: Math.round(c.entry_mcap || 0),
      entryLiq: Math.round(c.entry_liq || 0),
      entryVol1h: Math.round(c.entry_vol1h || 0),
      entryCh1h: r1(c.entry_ch1h),
      entryBuyRatio: r1(c.entry_buy_ratio),
      curMcap: Math.round(c.cur_mcap || 0),
      peakMcap: Math.round(c.peak_mcap || 0),
      minMcap: Math.round(c.min_mcap || 0),
      curX: c.entry_mcap > 0 ? r2(c.cur_mcap / c.entry_mcap) : 1,
      maxX: r2(c.max_x),
      maxDdPct: r1(c.max_dd_pct),
      verdict: c.verdict,
      closedAt: c.closed_at
    })),
    warming: wakingRows.map((w) => ({
      mint: w.mint,
      symbol: w.symbol,
      source: w.source,
      createdAt: w.created_at,
      firstWavePeak: Math.round(w.first_wave_peak || 0),
      minMcap: Math.round(w.min_mcap || 0),
      peakAt: w.peak_at,
      troughAt: w.trough_at,
      mcap: Math.round(w.last_mcap || 0),
      fromLowX: w.min_mcap > 0 ? r2(w.last_mcap / w.min_mcap) : 1,
      liq: Math.round(w.last_liq || 0),
      vol1h: Math.round(w.last_vol1h || 0),
      ch1h: r1(w.last_ch1h),
      ch6h: r1(w.last_ch6h),
      buyRatio: r1(w.last_buy_ratio),
      checkedAt: w.last_checked_at
    }))
  };
}

module.exports = {
  syncSleeperUniverse,
  registerSleeperCandidate,
  evaluateSleeperWakeup,
  runSleeperScan,
  getSleeperSnapshot
};
