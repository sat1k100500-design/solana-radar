'use strict';

/**
 * Revival radar — statistics only (no Telegram, no paper trades, no scoring).
 *
 * The market scan only sees coins that are already trending, so it met ~2 old coins a day, usually late.
 * This module keeps its own list of coins older than 14 days, re-checks the whole list every ~10 min in cheap
 * 30-mint Dexscreener batches, and logs every volume wake-up with a price path:
 *   ok      — passed all wake rules
 *   rej     — volume woke up, but a rule failed (reasons are stored: the rules are a hypothesis, this tests them)
 *   control — random old coin with no wake-up, ~12 a day: without it "wake-ups make money" can't be told from "old coins do"
 * Each event is followed for 72h; the paper ladder is computed with a −30% and a −40% stop on the same path.
 * List sources: Jupiter verified list (1 request / 12h), Jupiter top lists (1 request / pass), our own history and every
 * pair other modules fetched. 0 Helius credits.
 */

const { db, addLog } = require('./db');
const { getDexTokensBatch, peekDexPairs } = require('./providers');
const { fetchJson } = require('./rateLimiter');
const { isBlacklistedMint } = require('./config');

const DAY = 86400_000;
const TICK_MS = 5 * 60_000; // price points of open events
const PASS_MS = 10 * 60_000; // full list
const VERIFIED_MS = 12 * 3600_000;
const IDLE_RECHECK_MS = 6 * 3600_000; // coins outside the useful range
const TRACK_MS = 72 * 3600_000;
const COOLDOWN_MS = 48 * 3600_000;
const CONTROL_EVERY_MS = 2 * 3600_000;
const MIN_AGE_MS = 14 * DAY;
const FIT = { minMcap: 100_000, maxMcap: 850_000, minLiq: 15_000 };
const WAKE = { minVol1h: 5000, volX: 2, maxCh1h: 60, maxCh24h: 150, minCh1h: -10 };
const MAX_PER_PASS = 1500;
const JUP = 'https://lite-api.jup.ag/tokens/v2';
const JUP_LISTS = ['toporganicscore', 'toptraded', 'toptrending'].flatMap((c) => ['1h', '6h', '24h'].map((w) => `${c}/${w}`));
const BAD_TAGS = new Set(['stocks', 'rwa', 'xstocks', 'prestocks', 'pre-ipo', 'equities', 'commodities', 'tessera', 'ondo', 'backpack',
  'stable', 'yb', 'lst', 'original-lst', 'major', 'jup-lend-earn']);
const BAD_NAME = /xstock|securities|prestock|tokenized|wrapped|wormhole|\(portal\)|staked sol/i;

db.exec(`
  CREATE TABLE IF NOT EXISTS revival_watch (
    mint TEXT PRIMARY KEY, symbol TEXT NOT NULL DEFAULT '', source TEXT NOT NULL, added_at INTEGER NOT NULL,
    created_at INTEGER, excluded TEXT, jup_at INTEGER NOT NULL DEFAULT 0, jup_json TEXT,
    mcap REAL, liq REAL, vol1h REAL, vol24h REAL, ch1h REAL, ch24h REAL, vol_x REAL,
    last_checked INTEGER NOT NULL DEFAULT 0, last_ok_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS revival_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, mint TEXT NOT NULL, symbol TEXT NOT NULL, kind TEXT NOT NULL, reasons TEXT,
    at INTEGER NOT NULL, source TEXT, seen_before INTEGER NOT NULL DEFAULT 0, age_days REAL,
    entry_mcap REAL NOT NULL, entry_liq REAL, features_json TEXT,
    cur_mcap REAL, max_x REAL NOT NULL DEFAULT 1, min_x REAL NOT NULL DEFAULT 1, last_at INTEGER,
    roi30 REAL, roi40 REAL, hit2 INTEGER, closed_at INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_revival_events_mint ON revival_events(mint, at);
  CREATE INDEX IF NOT EXISTS idx_revival_events_open ON revival_events(closed_at, at);
  CREATE TABLE IF NOT EXISTS revival_path (
    event_id INTEGER NOT NULL, ts INTEGER NOT NULL, mcap REAL NOT NULL, liq REAL, vol1h REAL, PRIMARY KEY (event_id, ts)
  ) WITHOUT ROWID;
`);

const num = (v) => (Number.isFinite(Number(v)) ? Number(v) : 0);
const state = { busy: false, lastPass: 0, lastVerified: 0, listIdx: 0, jupOkAt: 0, jupError: null };

// ---------- list ----------

const qAdd = db.prepare(`
  INSERT INTO revival_watch (mint, symbol, source, added_at, created_at, excluded, jup_at, jup_json, last_ok_at)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT(mint) DO UPDATE SET
    created_at = CASE WHEN excluded.created_at IS NULL THEN created_at
                      WHEN created_at IS NULL OR excluded.created_at < created_at THEN excluded.created_at ELSE created_at END,
    excluded = CASE WHEN excluded.jup_at > 0 THEN excluded.excluded ELSE revival_watch.excluded END,
    jup_json = COALESCE(excluded.jup_json, jup_json),
    jup_at = MAX(jup_at, excluded.jup_at)
`);

/** Why a token can never be a revival (stock, stablecoin, bridged…), or null. */
function exclusionReason(t) {
  const tag = (t.tags || []).find((k) => BAD_TAGS.has(String(k).toLowerCase()));
  if (tag) return `tag:${tag}`;
  if (BAD_NAME.test(String(t.name || ''))) return 'name';
  if (t.mintAuthority) return 'mint authority';
  return null;
}

function addFromJup(t, source, now) {
  if (!t?.id || isBlacklistedMint(t.id, 'solana')) return false;
  const created = Date.parse(t.firstPool?.createdAt || t.createdAt || '') || null;
  const info = {
    holders: t.holderCount ?? null, top: t.audit?.topHoldersPercentage ?? null, organic: t.organicScore ?? null,
    verified: Boolean(t.isVerified), launchpad: t.launchpad || null, freeze: Boolean(t.freezeAuthority)
  };
  qAdd.run(t.id, String(t.symbol || '').slice(0, 24), source, now, created, exclusionReason(t), now, JSON.stringify(info), now);
  return true;
}

const worthListing = (mcap, liq, created, now) => mcap >= 40_000 && mcap <= 3_000_000 && liq >= 8000 && created && now - created >= MIN_AGE_MS - DAY;

async function jupFetch(url) {
  try {
    const d = await fetchJson(url, { retries: 0, timeoutMs: 45_000 });
    if (!Array.isArray(d)) throw new Error('unexpected Jupiter response');
    state.jupOkAt = Date.now();
    state.jupError = null;
    return d;
  } catch (err) {
    state.jupError = String(err?.message || err).slice(0, 120);
    return null;
  }
}

function addTokens(list, source, now) {
  let n = 0;
  db.exec('BEGIN');
  try {
    for (const t of list) {
      const created = Date.parse(t.firstPool?.createdAt || t.createdAt || '');
      if (worthListing(num(t.mcap), num(t.liquidity), created, now) && addFromJup(t, source, now)) n++;
    }
    db.exec('COMMIT');
  } catch (err) { db.exec('ROLLBACK'); throw err; }
  return n;
}

async function refreshList(now) {
  if (now - state.lastVerified >= VERIFIED_MS) {
    const v = await jupFetch(`${JUP}/tag?query=verified`);
    if (v) { state.lastVerified = now; addTokens(v, 'jup:verified', now); }
  } else {
    const key = JUP_LISTS[state.listIdx++ % JUP_LISTS.length];
    const l = await jupFetch(`${JUP}/${key}?limit=100`);
    if (l) addTokens(l, `jup:${key.split('/')[0]}`, now);
  }

  // Our own history: everything the radar or the sleeper list already met
  const own = db.prepare(`
    SELECT mint, symbol, first_seen_at - CAST(COALESCE(age_hours, 0) * 3600000 AS INTEGER) AS created FROM signals WHERE COALESCE(chain, 'solana') = 'solana'
    UNION ALL SELECT mint, symbol, created_at FROM signal_journal WHERE COALESCE(chain, 'solana') = 'solana'
  `).all();
  try { own.push(...db.prepare('SELECT mint, symbol, created_at AS created FROM sleeper_watch WHERE last_mcap >= 40000').all()); } catch { /* table is created by sleeperRadar */ }
  for (const r of own) if (r.created && now - r.created >= MIN_AGE_MS - DAY && !isBlacklistedMint(r.mint, 'solana')) qAdd.run(r.mint, r.symbol || '', 'radar', now, r.created, null, 0, null, now);
  // …and every pair fetched by the other modules since the last pass
  for (const p of peekDexPairs('solana')) {
    if (worthListing(num(p.marketCap || p.fdv), num(p.liquidity?.usd), p.pairCreatedAt, now)) {
      qAdd.run(p.baseToken.address, String(p.baseToken.symbol || '').slice(0, 24), 'dex', now, p.pairCreatedAt, null, 0, null, now);
    }
  }

  // Tags for coins that did not come from Jupiter (stocks and stablecoins must not get into the stats)
  const bare = db.prepare('SELECT mint FROM revival_watch WHERE jup_at = 0 ORDER BY mcap >= 100000 DESC, last_checked DESC LIMIT 100').all().map((r) => r.mint);
  if (bare.length) {
    const info = await jupFetch(`${JUP}/search?query=${bare.join(',')}`);
    if (info) {
      for (const t of info) addFromJup(t, 'radar', now);
      const known = new Set(info.map((t) => t.id));
      const mark = db.prepare('UPDATE revival_watch SET jup_at = ? WHERE mint = ?');
      for (const m of bare) if (!known.has(m)) mark.run(now, m);
    }
  }
  db.prepare('DELETE FROM revival_watch WHERE last_ok_at < ?').run(now - 45 * DAY);
}

// ---------- wake-up rules ----------

/** Volume of the last hour vs the coin's own average hour over the previous 23h. */
function readPair(pair) {
  const vol1h = num(pair.volume?.h1);
  const vol24h = num(pair.volume?.h24);
  const base = Math.max(1, (vol24h - vol1h) / 23);
  return {
    mcap: num(pair.marketCap || pair.fdv), liq: num(pair.liquidity?.usd), vol1h, vol24h, vol6h: num(pair.volume?.h6), vol5m: num(pair.volume?.m5),
    volX: Math.min(999, vol1h / base), ch5m: num(pair.priceChange?.m5), ch1h: num(pair.priceChange?.h1), ch6h: num(pair.priceChange?.h6), ch24h: num(pair.priceChange?.h24),
    buys1h: num(pair.txns?.h1?.buys), sells1h: num(pair.txns?.h1?.sells)
  };
}

const isFit = (m, created, now) => created && now - created >= MIN_AGE_MS && m.mcap >= FIT.minMcap && m.mcap <= FIT.maxMcap && m.liq >= FIT.minLiq;
const isAwake = (m) => m.vol1h >= WAKE.minVol1h && m.volX >= WAKE.volX;

function wakeRejects(m) {
  const r = [];
  if (m.buys1h <= m.sells1h) r.push('продаж не меньше покупок');
  if (m.ch1h > WAKE.maxCh1h || m.ch24h > WAKE.maxCh24h) r.push('цена уже улетела');
  if (m.ch1h < WAKE.minCh1h) r.push('цена падает');
  return r;
}

const qLastEvent = db.prepare('SELECT MAX(at) AS at FROM revival_events WHERE mint = ? AND (kind = ? OR kind = ?)');
const qSeen = db.prepare(`SELECT EXISTS(SELECT 1 FROM signals WHERE mint = ?) OR EXISTS(SELECT 1 FROM signal_journal WHERE mint = ?) AS seen`);
const qPoint = db.prepare('INSERT OR IGNORE INTO revival_path (event_id, ts, mcap, liq, vol1h) VALUES (?, ?, ?, ?, ?)');

function openEvent(w, m, kind, reasons, now) {
  const features = { ...m, volX: Number(m.volX.toFixed(2)), jup: w.jup_json ? JSON.parse(w.jup_json) : null };
  const id = Number(db.prepare(`
    INSERT INTO revival_events (mint, symbol, kind, reasons, at, source, seen_before, age_days, entry_mcap, entry_liq, features_json, cur_mcap, last_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(w.mint, w.symbol, kind, reasons.join(', ') || null, now, w.source, qSeen.get(w.mint, w.mint).seen, (now - w.created_at) / DAY,
    m.mcap, m.liq, JSON.stringify(features), m.mcap, now).lastInsertRowid);
  qPoint.run(id, now, m.mcap, m.liq, m.vol1h);
  return id;
}

// ---------- outcomes ----------

/** Paper Trader ladder on a list of MCaps (entry = first). Returns profit per $1 bet, 1% fee and 2% entry slippage included. */
function ladderRoi(mcaps, sl) {
  const e = mcaps[0] * 1.02;
  let rem = 1;
  let cash = -1.01;
  let peak = 1;
  let tp1 = false;
  let tp2 = false;
  const sell = (share, x) => { cash += share * x * 0.99; rem -= share; };
  for (let i = 1; i < mcaps.length && rem > 1e-9; i++) {
    const x = mcaps[i] / e;
    peak = Math.max(peak, x);
    if (!tp1) {
      if (x <= 1 - sl) { sell(rem, x); break; }
      if (x >= 2) { sell(0.5, x); tp1 = true; }
    }
    if (tp1 && !tp2) {
      if (x >= 4) { sell(0.4, x); tp2 = true; } else if (x <= Math.max(1, peak * 0.6)) { sell(rem, x); break; }
    }
    if (tp2 && (x >= 10 || x <= Math.max(2, peak * 0.5))) { sell(rem, x); break; }
  }
  if (rem > 1e-9) sell(rem, mcaps[mcaps.length - 1] / e);
  return cash;
}

function outcome(eventId) {
  const pts = db.prepare('SELECT mcap FROM revival_path WHERE event_id = ? ORDER BY ts').all(eventId).map((p) => p.mcap);
  if (!pts.length) return null;
  let hit2 = 0;
  for (const p of pts) {
    if (p <= pts[0] * 0.6) break;
    if (p >= pts[0] * 2) { hit2 = 1; break; }
  }
  return { roi30: ladderRoi(pts, 0.3), roi40: ladderRoi(pts, 0.4), hit2 };
}

function trackOpen(open, dexMap, now) {
  const upd = db.prepare('UPDATE revival_events SET cur_mcap = ?, max_x = ?, min_x = ?, last_at = ? WHERE id = ?');
  const close = db.prepare('UPDATE revival_events SET roi30 = ?, roi40 = ?, hit2 = ?, closed_at = ? WHERE id = ?');
  for (const e of open) {
    const pair = dexMap.get(e.mint);
    if (pair && !pair._suspectPrice && now > e.at) {
      const m = readPair(pair);
      // A drained pool keeps showing the old MCap: nobody can sell at it
      const mcap = m.liq < 1500 && e.entry_liq >= 10_000 ? Math.min(m.mcap, e.entry_mcap * 0.05) : m.mcap;
      if (mcap > 0) {
        const x = mcap / e.entry_mcap;
        qPoint.run(e.id, now, mcap, m.liq, m.vol1h);
        upd.run(mcap, Math.max(e.max_x, x), Math.min(e.min_x, x), now, e.id);
      }
    }
    if (now - e.at >= TRACK_MS) {
      const o = outcome(e.id);
      if (o) close.run(o.roi30, o.roi40, o.hit2, now, e.id);
    }
  }
}

// ---------- passes ----------

async function runRevivalTick(now = Date.now()) {
  if (state.busy) return { skipped: true };
  state.busy = true;
  try {
    const open = db.prepare('SELECT * FROM revival_events WHERE closed_at IS NULL').all();
    const full = now - state.lastPass >= PASS_MS - 30_000;
    let rows = [];
    if (full) {
      state.lastPass = now;
      await refreshList(now);
      rows = db.prepare(`
        SELECT * FROM revival_watch
        WHERE excluded IS NULL AND (last_checked = 0 OR last_checked < ? OR (mcap BETWEEN 60000 AND 1500000 AND liq >= 8000))
        ORDER BY last_checked LIMIT ?
      `).all(now - IDLE_RECHECK_MS, MAX_PER_PASS);
    }
    const dexMap = await getDexTokensBatch([...new Set([...open.map((e) => e.mint), ...rows.map((r) => r.mint)])], 'solana');
    const at = Date.now();
    const res = { list: rows.length, priced: 0, open: open.length, ok: 0, rej: 0, control: 0 };
    db.exec('BEGIN');
    try {
      trackOpen(open, dexMap, at);
      const upd = db.prepare(`
        UPDATE revival_watch SET symbol = ?, created_at = ?, mcap = ?, liq = ?, vol1h = ?, vol24h = ?, ch1h = ?, ch24h = ?, vol_x = ?,
          last_checked = ?, last_ok_at = CASE WHEN ? THEN ? ELSE last_ok_at END WHERE mint = ?`);
      const calm = [];
      for (const w of rows) {
        const pair = dexMap.get(w.mint);
        if (!pair || pair._suspectPrice) continue; // missing = no pair or a failed request; retried on the next pass
        const m = readPair(pair);
        w.symbol = String(pair.baseToken?.symbol || w.symbol).slice(0, 24);
        w.created_at = Math.min(w.created_at || Infinity, num(pair.pairCreatedAt) || Infinity);
        if (!Number.isFinite(w.created_at)) w.created_at = null;
        res.priced++;
        upd.run(w.symbol, w.created_at, m.mcap, m.liq, m.vol1h, m.vol24h, m.ch1h, m.ch24h, m.volX, at, m.mcap >= 40_000 && m.liq >= 5000 ? 1 : 0, at, w.mint);
        // jup_at = 0 → tags not checked yet: it may be a stock
        if (!w.jup_at || !isFit(m, w.created_at, at)) continue;
        if (!isAwake(m)) { calm.push([w, m]); continue; }
        const rejects = wakeRejects(m);
        const kind = rejects.length ? 'rej' : 'ok';
        // A rejected wake-up may still turn into a good one; the opposite adds nothing
        if (at - num(qLastEvent.get(w.mint, 'ok', kind).at) < COOLDOWN_MS) continue;
        openEvent(w, m, kind, rejects, at);
        res[kind]++;
        if (kind === 'ok') addLog('revival', `🧟 Проснулась $${w.symbol} @ $${Math.round(m.mcap / 1000)}K: объём ×${m.volX.toFixed(1)}, 1ч ${m.ch1h.toFixed(0)}%`, 'info');
      }
      const lastControl = num(db.prepare("SELECT MAX(at) AS at FROM revival_events WHERE kind = 'control'").get().at);
      if (calm.length && at - lastControl >= CONTROL_EVERY_MS) {
        const free = calm.filter(([w]) => at - num(db.prepare('SELECT MAX(at) AS at FROM revival_events WHERE mint = ?').get(w.mint).at) >= TRACK_MS);
        if (free.length) {
          const [w, m] = free[Math.floor(Math.random() * free.length)];
          openEvent(w, m, 'control', [], at);
          res.control++;
        }
      }
      db.exec('COMMIT');
    } catch (err) { db.exec('ROLLBACK'); throw err; }
    if (full && state.jupError) res.jup = state.jupError;
    return res;
  } finally { state.busy = false; }
}

function startRevivalRadar() {
  const tick = () => runRevivalTick()
    .then((r) => { if (r.list) console.log('[revival]', JSON.stringify(r)); })
    .catch((err) => { console.log('[revival] ✗', err?.message || err); });
  setTimeout(tick, 45_000);
  setInterval(tick, TICK_MS);
}

// ---------- site ----------

function groupStats(rows) {
  const avg = (a) => (a.length ? Number(((a.reduce((x, y) => x + y, 0) / a.length) * 100).toFixed(1)) : null);
  const n = rows.length;
  const side = (k) => {
    const v = rows.map((r) => r[k]).sort((a, b) => b - a);
    return { roi: avg(v), roiNoTop2: n > 2 ? avg(v.slice(2)) : null };
  };
  return {
    n, pct2x: n ? Math.round((rows.filter((r) => r.hit2).length / n) * 100) : null,
    pctDead: n ? Math.round((rows.filter((r) => r.min_x <= 0.2).length / n) * 100) : null, sl30: side('roi30'), sl40: side('roi40')
  };
}

function getRevivalSnapshot() {
  const now = Date.now();
  const w = db.prepare(`
    SELECT COUNT(*) AS total, SUM(excluded IS NOT NULL) AS excluded, MAX(last_checked) AS checked,
      SUM(excluded IS NULL AND created_at <= ? AND mcap BETWEEN ? AND ? AND liq >= ?) AS fit
    FROM revival_watch`).get(now - MIN_AGE_MS, FIT.minMcap, FIT.maxMcap, FIT.minLiq);
  if (!w.total) return null;
  const closed = db.prepare('SELECT kind, hit2, min_x, roi30, roi40 FROM revival_events WHERE closed_at IS NOT NULL').all();
  const openCnt = {};
  for (const r of db.prepare('SELECT kind, COUNT(*) AS n FROM revival_events WHERE closed_at IS NULL GROUP BY kind').all()) openCnt[r.kind] = r.n;
  const stats = {};
  for (const k of ['ok', 'rej', 'control']) stats[k] = { ...groupStats(closed.filter((r) => r.kind === k)), open: openCnt[k] || 0 };
  const recent = db.prepare("SELECT * FROM revival_events WHERE kind != 'control' ORDER BY at DESC LIMIT 40").all().map((e) => {
    const f = JSON.parse(e.features_json || '{}');
    return {
      mint: e.mint, symbol: e.symbol, kind: e.kind, reasons: e.reasons, at: e.at, seen: Boolean(e.seen_before), ageDays: Math.round(e.age_days),
      entry: Math.round(e.entry_mcap), cur: Math.round(e.cur_mcap), maxX: Number(e.max_x.toFixed(2)), minX: Number(e.min_x.toFixed(2)),
      volX: f.volX, vol1h: Math.round(f.vol1h || 0), ch1h: f.ch1h, buys: f.buys1h, sells: f.sells1h, closed: Boolean(e.closed_at)
    };
  });
  return {
    updatedAt: w.checked || now, since: db.prepare('SELECT MIN(at) AS at FROM revival_events').get().at,
    list: { total: w.total, excluded: w.excluded || 0, fit: w.fit || 0 }, stats, recent, jupError: state.jupError
  };
}

module.exports = { startRevivalRadar, runRevivalTick, getRevivalSnapshot, ladderRoi, exclusionReason, wakeRejects, readPair, isAwake };
