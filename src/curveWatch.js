'use strict';

/**
 * «До миграции» — experimental pump.fun bonding-curve watcher (Solana, local PC runner only, no Telegram).
 *
 * Sources (all free):
 *   - PumpPortal websocket: new token creations + migrations (trade stream is paid, not used)
 *   - Dexscreener: curve MCap / txns / volume for each new token (lists pump.fun curve pairs ~1–2 min after launch)
 *   - Helius RPC (key from settings): top holders, dev share, our smart wallets among holders — only for finalists
 *   - token metadata URI (IPFS): socials — only for finalists
 *
 * Pipeline: every new token is polled for ~25 min; tokens that reach the curve "final stretch" keep being polled;
 * those passing the activity filter get a Helius holder check; passing all filters → a recorded call whose outcome
 * (migration, peak X, rug) is tracked for 72h. Results go to the snapshot as chains.solana.curve.
 */

const fs = require('node:fs');
const path = require('node:path');
const { db, getSettings, addLog } = require('./db');
const { getDexTokensBatch } = require('./providers');
const { startPumpCreateFeed } = require('./pumpCreateFeed');
const { enqueueEarly } = require('./earlyTrades');
const instaWatch = require('./instaWatch');
const migrationPath = require('./migrationPath');

const WS_URL = 'wss://pumpportal.fun/api/data';
const K_CURVE = 30 * 1_073_000_000 / 1e9; // vSol * vTokens / 1e9 (initial 30 SOL / 1.073B virtual tokens)
const REAL_SOL_TO_COMPLETE = 85; // vSol goes 30 → ~115 SOL when the curve completes
const SUPPLY = 1_000_000_000;

// Filter parameters (shown on the site as well)
const P = {
  pollNewMin: 25,          // poll every new token for this long; then only those that reached minTrackProgress
  minTrackProgress: 25,    // % curve fill to keep tracking after pollNewMin
  maxTrackHours: 6,        // stop tracking un-called curve tokens after this
  progressMin: 40,         // call zone: curve fill 40..92%
  progressMax: 92,
  maxAgeMin: 90,           // token not older than 90 min at the call
  minBuys5m: 25,
  minBuySellRatio: 1.15,   // buys5m / sells5m
  minVol5mUsd: 2000,
  minChg5m: -10,
  minBuys1h: 80,
  maxTop10Pct: 30,         // top-10 holders excluding the bonding curve
  maxSingleHolderPct: 8,
  maxDevPct: 6,
  minScore: 60,
  outcomeHours: 72
};

db.exec(`
  CREATE TABLE IF NOT EXISTS curve_tokens (
    mint TEXT PRIMARY KEY,
    symbol TEXT, name TEXT, creator TEXT, bonding_curve TEXT, dev_buy_sol REAL, uri TEXT,
    created_at INTEGER, migrated_at INTEGER,
    last_checked INTEGER, mcap REAL, progress REAL, max_progress REAL,
    buys5m INTEGER, sells5m INTEGER, buys1h INTEGER, sells1h INTEGER, vol5m REAL, vol1h REAL, chg5m REAL,
    holders_checked_at INTEGER, top10_pct REAL, max_holder_pct REAL, dev_pct REAL, smart_holders INTEGER, smart_list TEXT,
    socials TEXT, socials_checked INTEGER DEFAULT 0,
    score INTEGER, stage TEXT, reject_reason TEXT,
    signal_at INTEGER, signal_mcap REAL, signal_progress REAL, signal_score INTEGER,
    post_peak_mcap REAL, post_min_mcap REAL, post_cur_mcap REAL,
    dead INTEGER DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_curve_created ON curve_tokens(created_at);
  CREATE INDEX IF NOT EXISTS idx_curve_signal ON curve_tokens(signal_at);

  CREATE TABLE IF NOT EXISTS early_funder_hits (
    funder TEXT NOT NULL,
    mint TEXT NOT NULL,
    buyers_funded INTEGER DEFAULT 1,
    total_pct REAL DEFAULT 0,
    is_creator INTEGER DEFAULT 0,
    seen_at INTEGER NOT NULL,
    PRIMARY KEY (funder, mint)
  );
  CREATE INDEX IF NOT EXISTS idx_efh_funder ON early_funder_hits(funder, seen_at);
  CREATE INDEX IF NOT EXISTS idx_efh_seen ON early_funder_hits(seen_at);
`);
// Activity at the moment of the call (the live columns are overwritten by later polls)
for (const col of ['signal_buys5m INTEGER', 'signal_sells5m INTEGER', 'signal_vol5m REAL', 'signal_buys1h INTEGER',
  'signal_sells1h INTEGER', 'signal_chg5m REAL', 'signal_age_min REAL', 'score_version INTEGER',
  'src TEXT', 'e5_json TEXT', 'e15_json TEXT', 'rv_base REAL', 'revived_at INTEGER', 'early_json TEXT']) {
  try { db.exec(`ALTER TABLE curve_tokens ADD COLUMN ${col}`); } catch { /* exists */ }
}

function recordEarlyFunders(mint, creator, out, seenAt = Date.now()) {
  if (!out || !Array.isArray(out.wallets) || !out.wallets.length) return 0;
  const byFunder = new Map();
  for (const w of out.wallets) {
    const f = typeof w.f === 'string' ? w.f.trim() : '';
    // Only store full Solana base58 addresses (skip legacy 6-char prefixes and CEX-tagged rows)
    if (f.length < 32 || w.cex) continue;
    const prev = byFunder.get(f) || { buyers: 0, pct: 0 };
    prev.buyers += 1;
    prev.pct += Number(w.pct || 0);
    byFunder.set(f, prev);
  }
  if (!byFunder.size) return 0;
  const up = db.prepare(`
    INSERT INTO early_funder_hits (funder, mint, buyers_funded, total_pct, is_creator, seen_at)
    VALUES (?, ?, ?, ?, ?, ?)
    ON CONFLICT(funder, mint) DO UPDATE SET
      buyers_funded = excluded.buyers_funded,
      total_pct = excluded.total_pct,
      is_creator = excluded.is_creator,
      seen_at = MAX(early_funder_hits.seen_at, excluded.seen_at)
  `);
  for (const [funder, agg] of byFunder.entries()) {
    up.run(funder, mint, agg.buyers, Number(agg.pct.toFixed(2)), creator && funder === creator ? 1 : 0, seenAt);
  }
  return byFunder.size;
}

// Revival sweep: a token written off as dead can come back (2026-12-11: $Punch sat at 2% for 20 min, was marked
// dead, then a CTO pushed it to migration in 32 min and +16x after it; 38 of 436 seen migrations were such revivals).
// Every 2 min the bonding curves of dead tokens young enough to be called are read straight from chain (free
// mainnet-beta RPC, 100 accounts per call, ~12 calls). Progress = share of the 793.1M real tokens sold; the first
// reading is the baseline (it includes the dev buy), and +10 points over it un-deads the token for 30 min.
const REVIVE_RPC = 'https://api.mainnet-beta.solana.com';
const REVIVE_EVERY_MS = 120_000;
const REVIVE_WINDOW_MS = 30 * 60_000;
const REVIVE_GAIN = 10;
const REVIVE_MIN_PROGRESS = 15;
let reviveAt = 0;
async function reviveSweep(now) {
  const rows = db.prepare(`SELECT mint, symbol, bonding_curve, rv_base FROM curve_tokens
    WHERE dead = 1 AND signal_at IS NULL AND migrated_at IS NULL AND bonding_curve IS NOT NULL AND created_at >= ?`)
    .all(now - P.maxAgeMin * 60_000);
  const setBase = db.prepare('UPDATE curve_tokens SET rv_base = ? WHERE mint = ?');
  const revive = db.prepare('UPDATE curve_tokens SET dead = 0, rv_base = ?, revived_at = ? WHERE mint = ?');
  let revived = 0;
  for (let i = 0; i < rows.length; i += 100) {
    const chunk = rows.slice(i, i + 100);
    const res = await fetch(REVIVE_RPC, {
      method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(8000),
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getMultipleAccounts',
        params: [chunk.map((r) => r.bonding_curve), { encoding: 'base64', dataSlice: { offset: 24, length: 25 }, commitment: 'confirmed' }] })
    });
    const vals = (await res.json())?.result?.value;
    if (!Array.isArray(vals)) break;
    vals.forEach((acc, k) => {
      const r = chunk[k];
      const b = acc?.data?.[0] ? Buffer.from(acc.data[0], 'base64') : null;
      if (!b || b.length < 25 || b[24]) return; // closed, foreign layout or already complete (migration path handles it)
      const prog = Math.max(0, (793.1e6 - Number(b.readBigUInt64LE(0)) / 1e6) / 793.1e6 * 100);
      if (r.rv_base == null) { setBase.run(prog, r.mint); return; }
      if (prog >= REVIVE_MIN_PROGRESS && prog - r.rv_base >= REVIVE_GAIN) {
        revive.run(prog, now, r.mint);
        revived++;
        addLog('curve', `Ожил: $${r.symbol} — кривая ${r.rv_base.toFixed(0)}% → ${prog.toFixed(0)}%, снова на мониторинге`);
      }
    });
  }
  return revived;
}
// Price path of every call after the signal (peak/min alone don't say whether a stop or a take-profit came first;
// needed to backtest exits honestly before any auto-buying). A point is written when MCap moved ≥0.5% or every 10 min.
db.exec(`
  CREATE TABLE IF NOT EXISTS curve_call_path (
    mint TEXT NOT NULL, ts INTEGER NOT NULL, mcap REAL, buys5m INTEGER, sells5m INTEGER, vol5m REAL, migrated INTEGER,
    PRIMARY KEY (mint, ts)
  ) WITHOUT ROWID;
`);
const pathLast = new Map(); // mint → { ts, mcap } of the last stored point
let pathPrunedAt = 0;
const insPath = db.prepare('INSERT OR IGNORE INTO curve_call_path (mint, ts, mcap, buys5m, sells5m, vol5m, migrated) VALUES (?, ?, ?, ?, ?, ?, ?)');
function recordCallPath(t, now) {
  const last = pathLast.get(t.mint);
  const mcap = Number(t.mcap || 0);
  if (last && now - last.ts < 600_000 && last.mcap > 0 && Math.abs(mcap / last.mcap - 1) < 0.005) return;
  insPath.run(t.mint, now, Math.round(mcap), t.buys5m, t.sells5m, Math.round(Number(t.vol5m || 0)), t.migrated_at ? 1 : 0);
  pathLast.set(t.mint, { ts: now, mcap });
}
const YOUNG_CHECKPOINTS_MIN = [2, 5, 9, 14, 20, 25];
const HOT_PROGRESS = 8;
const SCORE_VERSION = 2; // 1 = until 2026-12-10 (top-10 penalty, socials weight); 2 = top-10 bonus, no socials

/*
 * Every real pump.fun migration (PumpPortal "migrate" event), called by us or not, tracked for 24h.
 * Purpose: learn what separates runners from duds at/just after migration. The base for X is the fixed
 * curve-completion MCap (vSol 115 SOL), so every token is measured from the same point.
 * curve_feed_hourly: how much of pump.fun the feed actually sees (share of migrations whose launch we caught)
 * and how long the socket was down (incl. runner restarts).
 */
db.exec(`
  CREATE TABLE IF NOT EXISTS curve_migrations (
    mint TEXT PRIMARY KEY, symbol TEXT, name TEXT, migrated_at INTEGER, source TEXT, in_feed INTEGER,
    created_at INTEGER, ttm_min REAL, dev_buy_sol REAL, curve_called INTEGER, curve_top10 REAL, curve_buys1h INTEGER, curve_sells1h INTEGER, curve_vol1h REAL,
    pair_address TEXT, dex_id TEXT, base_mcap REAL,
    m_checked_at INTEGER, m_mcap REAL, m_liq REAL, m_buys5m INTEGER, m_sells5m INTEGER, m_buys1h INTEGER, m_sells1h INTEGER, m_vol1h REAL, m_socials INTEGER,
    m_top10 REAL, m_max_holder REAL, m_holders_checked INTEGER DEFAULT 0,
    mcap_30m REAL, buys1h_30m INTEGER, sells1h_30m INTEGER, vol1h_30m REAL,
    peak_1h REAL, peak_6h REAL, peak_24h REAL, peak_at INTEGER, min_mcap REAL, cur_mcap REAL, last_checked INTEGER, done INTEGER DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_curve_mig_at ON curve_migrations(migrated_at);
  CREATE TABLE IF NOT EXISTS curve_feed_hourly (
    hour INTEGER PRIMARY KEY, creates INTEGER DEFAULT 0, migrations INTEGER DEFAULT 0, migrations_in_feed INTEGER DEFAULT 0,
    down_sec INTEGER DEFAULT 0, reconnects INTEGER DEFAULT 0, last_msg_at INTEGER
  );
`);
for (const col of ['pair_created_at INTEGER', 'invalid TEXT', 'e5_json TEXT', 'e15_json TEXT', 'launch_src TEXT', 'peak_post30m REAL', 'mig_early_json TEXT', 'm_top20 REAL', 'm_pack_n INTEGER', 'm_pack_pct REAL']) {
  try { db.exec(`ALTER TABLE curve_migrations ADD COLUMN ${col}`); } catch { /* exists */ }
}

/** True when curve_migrations.invalid flags a fake/painted MCap, honeypot, or single-holder pool (must be excluded from curve_tokens stats & Top-10). */
function isFakeCurveInvalid(reason) {
  return Boolean(reason && /нарисован|ханипот|один кошелёк|нет ликвидности/i.test(String(reason)));
}

/**
 * PumpPortal's "migrate" stream also fires for hand-made PumpSwap pools (old tokens, one-wallet supply, fake MCap).
 * Those are not pump.fun graduations: keep them out of the study. Returns a reason or ''.
 */
function migrationInvalidReason(r, pair, maxHolder) {
  if (pair.dexId === 'pumpfun') {
    // Dexscreener can lag a few minutes behind a real graduation; only give up if the curve pair is still the main one
    return Date.now() - Number(r.migrated_at) > 20 * 60_000 ? 'не мигрировал — пул так и не появился' : '';
  }
  if (pair.dexId !== 'pumpswap') return `не PumpSwap (${pair.dexId || '?'})`;
  const created = Number(pair.pairCreatedAt || 0);
  if (created > 0 && Math.abs(created - Number(r.migrated_at)) > 30 * 60_000) return 'старый пул — не свежая миграция';
  const mcap = Number(pair.marketCap || pair.fdv || 0);
  const liq = Number(pair.liquidity?.usd || 0);
  if (!(liq > 0)) return 'нет ликвидности';
  if (mcap > 0 && liq / mcap < 0.03) return `капа нарисована: ликвидность ${((liq / mcap) * 100).toFixed(1)}% от капы`;
  if (Number(maxHolder) > 50) return `один кошелёк держит ${Number(maxHolder).toFixed(0)}%`;
  // A graduation opens at the curve-completion MCap (~411 SOL); a pool that is already 6x+ above it within
  // 15 min was seeded at a made-up price
  const firstMcap = Number(r.m_mcap || mcap);
  const firstAt = Number(r.m_checked_at || Date.now());
  if (Number(r.base_mcap) > 0 && firstAt - Number(r.migrated_at) < 15 * 60_000 && firstMcap > Number(r.base_mcap) * 6) {
    return `стартовал с нарисованной капы ($${Math.round(firstMcap / 1000)}K)`;
  }
  const b1h = Number(pair.txns?.h1?.buys || 0);
  const s1h = Number(pair.txns?.h1?.sells || 0);
  if (b1h >= 40 && s1h <= b1h * 0.03) return `продаж нет (${b1h}/${s1h}) — похоже на ханипот`;
  return '';
}
const MIG_MCAP_SOL = (30 + REAL_SOL_TO_COMPLETE) ** 2 / K_CURVE; // curve-completion MCap in SOL (~411)

// Feed counters are kept in memory and flushed once a minute (creates arrive several per second)
const feedAcc = { creates: 0, migrations: 0, inFeed: 0, downMs: 0, reconnects: 0 };
let disconnectedAt = 0;
let firstOpen = true;
function hourOf(ts) { return Math.floor(ts / 3600_000) * 3600_000; }
function flushFeedCounters() {
  const now = Date.now();
  db.prepare(`
    INSERT INTO curve_feed_hourly (hour, creates, migrations, migrations_in_feed, down_sec, reconnects, last_msg_at)
    VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(hour) DO UPDATE SET creates = creates + excluded.creates, migrations = migrations + excluded.migrations,
      migrations_in_feed = migrations_in_feed + excluded.migrations_in_feed, down_sec = down_sec + excluded.down_sec,
      reconnects = reconnects + excluded.reconnects, last_msg_at = MAX(COALESCE(last_msg_at, 0), excluded.last_msg_at)
  `).run(hourOf(now), feedAcc.creates, feedAcc.migrations, feedAcc.inFeed, Math.round(feedAcc.downMs / 1000), feedAcc.reconnects, wsState.lastMsgAt || 0);
  Object.assign(feedAcc, { creates: 0, migrations: 0, inFeed: 0, downMs: 0, reconnects: 0 });
}

function recordMigration(mint, now, source, pair) {
  if (db.prepare('SELECT 1 FROM curve_migrations WHERE mint = ?').get(mint)) return false;
  const c = db.prepare('SELECT * FROM curve_tokens WHERE mint = ?').get(mint);
  db.prepare(`
    INSERT OR IGNORE INTO curve_migrations (mint, symbol, name, migrated_at, source, in_feed, created_at, ttm_min, dev_buy_sol, curve_called,
      curve_top10, curve_buys1h, curve_sells1h, curve_vol1h)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(mint, c?.symbol || pair?.baseToken?.symbol || '', c?.name || pair?.baseToken?.name || '', now, source, c ? 1 : 0,
    c?.created_at ?? null, c ? (now - c.created_at) / 60000 : null, c?.dev_buy_sol ?? null, c?.signal_at ? 1 : 0,
    c?.top10_pct ?? null, c?.buys1h ?? null, c?.sells1h ?? null, c?.vol1h ?? null);
  if (c) db.prepare('UPDATE curve_migrations SET e5_json = ?, e15_json = ?, launch_src = ? WHERE mint = ?').run(c.e5_json ?? null, c.e15_json ?? null, c.src ?? null, mint);
  try { instaWatch.onMigration(mint, now, c); } catch { /* stats only */ }
  return Boolean(c);
}

const wsState = { connected: false, lastMsgAt: 0, connectedAt: 0, reconnects: 0, creates: [], migrations: [] };
const createsBySource = {}; // unique inserts per source since start (which feed saw a launch first)

/** One launch from any source; INSERT OR IGNORE dedupes chain logs vs PumpPortal. */
function insertCreate(t, source) {
  const res = db.prepare(`
    INSERT OR IGNORE INTO curve_tokens (mint, symbol, name, creator, bonding_curve, dev_buy_sol, uri, created_at, progress, max_progress, stage, src)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 'new', ?)
  `).run(t.mint, String(t.symbol || '').slice(0, 32), String(t.name || '').slice(0, 64), t.creator || '',
    t.bondingCurve || '', Number(t.devBuySol || 0), String(t.uri || '').slice(0, 300), Date.now(), source);
  if (res.changes) {
    pushRecent(wsState.creates, Date.now());
    feedAcc.creates++;
    createsBySource[source] = (createsBySource[source] || 0) + 1;
  }
}
let ws = null;
let pollTimer = null;
let pollBusy = false;
let stopped = false;

function pushRecent(arr, ts) {
  arr.push(ts);
  const cutoff = Date.now() - 3600_000;
  while (arr.length && arr[0] < cutoff) arr.shift();
}

function connectWs() {
  if (stopped) return;
  try {
    ws = new WebSocket(WS_URL);
  } catch (e) {
    setTimeout(connectWs, 15_000);
    return;
  }
  ws.onopen = () => {
    const now = Date.now();
    if (firstOpen) {
      // Gap since the previous process last heard the socket (runner restart / PC sleep), capped at 6h
      firstOpen = false;
      try {
        const last = db.prepare('SELECT MAX(last_msg_at) AS t FROM curve_feed_hourly').get()?.t || 0;
        if (last > 0 && now - last < 6 * 3600_000) feedAcc.downMs += now - last;
      } catch {}
    } else if (disconnectedAt) {
      feedAcc.downMs += now - disconnectedAt;
    }
    disconnectedAt = 0;
    wsState.connected = true;
    wsState.connectedAt = now;
    wsState.lastMsgAt = now;
    ws.send(JSON.stringify({ method: 'subscribeNewToken' }));
    ws.send(JSON.stringify({ method: 'subscribeMigration' }));
  };
  ws.onmessage = (ev) => {
    wsState.lastMsgAt = Date.now();
    let m;
    try { m = JSON.parse(ev.data); } catch { return; }
    if (!m || m.message || m.errors) return;
    if (m.txType === 'create' && m.mint) {
      if (m.pool && m.pool !== 'pump') return;
      insertCreate({ mint: m.mint, symbol: m.symbol, name: m.name, creator: m.traderPublicKey, bondingCurve: m.bondingCurveKey,
        devBuySol: m.solAmount, uri: m.uri }, 'pumpportal');
    } else if (m.txType === 'migrate' && m.mint) {
      pushRecent(wsState.migrations, Date.now());
      db.prepare('UPDATE curve_tokens SET migrated_at = COALESCE(migrated_at, ?) WHERE mint = ?').run(Date.now(), m.mint);
      try {
        const known = db.prepare('SELECT 1 FROM curve_migrations WHERE mint = ?').get(m.mint);
        if (!known) {
          feedAcc.migrations++;
          if (recordMigration(m.mint, Date.now(), 'ws', null)) feedAcc.inFeed++;
        }
      } catch {}
    }
  };
  ws.onclose = () => {
    if (wsState.connected) disconnectedAt = wsState.lastMsgAt || Date.now(); // silent stretch before a watchdog close counts too
    wsState.connected = false;
    wsState.reconnects++;
    feedAcc.reconnects++;
    if (!stopped) setTimeout(connectWs, 10_000);
  };
  ws.onerror = () => { try { ws.close(); } catch {} };
}

function watchdog() {
  // Silent socket for 3 min (pump.fun launches every few seconds) → force reconnect
  if (ws && wsState.connected && Date.now() - wsState.lastMsgAt > 180_000) {
    try { ws.close(); } catch {}
  }
}

function curveProgressFromMcapSol(mcapSol) {
  if (!(mcapSol > 0)) return 0;
  const vSol = Math.sqrt(mcapSol * K_CURVE);
  return Math.max(0, Math.min(100, ((vSol - 30) / REAL_SOL_TO_COMPLETE) * 100));
}

const heliusGate = require('./heliusGate');
async function heliusRpc(apiKey, method, params) {
  try { return await heliusGate.heliusRpc(apiKey, method, params, 'live'); } catch { return null; }
}

let smartCache = { at: 0, set: new Set() };
function getSmartWalletSet() {
  if (Date.now() - smartCache.at < 600_000) return smartCache.set;
  const rows = db.prepare(`
    SELECT address FROM wallets
    WHERE COALESCE(chain, 'solana') = 'solana' AND is_banned = 0
      AND (
        tier IN ('S', 'A', 'CEX')
        OR (score >= 85 AND tokens_hit >= 2 AND COALESCE(median_x, 0) >= 2)
      )
  `).all();
  smartCache = { at: Date.now(), set: new Set(rows.map((r) => r.address)) };
  return smartCache.set;
}

/** Top holders excluding the bonding curve: top-10 %, largest single holder %, dev %, our smart wallets among them. */
async function checkHolders(row, apiKey) {
  const largest = await heliusRpc(apiKey, 'getTokenLargestAccounts', [row.mint]);
  const accs = largest?.result?.value || [];
  if (!accs.length) return null;
  const info = await heliusRpc(apiKey, 'getMultipleAccounts', [accs.map((a) => a.address), { encoding: 'jsonParsed' }]);
  const infos = info?.result?.value || [];
  const smartSet = getSmartWalletSet();
  const holders = [];
  for (let i = 0; i < accs.length; i++) {
    const owner = infos[i]?.data?.parsed?.info?.owner || '';
    if (!owner || owner === row.bonding_curve) continue;
    holders.push({ owner, pct: (Number(accs[i].uiAmount || 0) / SUPPLY) * 100 });
  }
  const top10 = holders.slice(0, 10).reduce((s, h) => s + h.pct, 0);
  const maxHolder = holders.length ? Math.max(...holders.map((h) => h.pct)) : 0;
  const dev = holders.find((h) => h.owner === row.creator);
  const smart = holders.filter((h) => smartSet.has(h.owner)).map((h) => h.owner);
  return {
    top10: Number(top10.toFixed(1)),
    maxHolder: Number(maxHolder.toFixed(1)),
    devPct: Number((dev ? dev.pct : 0).toFixed(1)),
    smart
  };
}

/** Socials from token metadata, or null if it could not be fetched (ipfs.io / dweb.link no longer serve JSON). */
async function fetchSocials(uri) {
  const out = { twitter: '', telegram: '', website: '' };
  if (!uri) return out;
  const m = uri.match(/\/ipfs\/([^/?#]+)/);
  const urls = m
    ? [`https://pump.mypinata.cloud/ipfs/${m[1]}`, `https://4everland.io/ipfs/${m[1]}`, `https://gateway.pinata.cloud/ipfs/${m[1]}`]
    : [uri];
  for (const u of urls) {
    try {
      const res = await fetch(u, { signal: AbortSignal.timeout(6000) });
      if (!res.ok) continue;
      const j = await res.json();
      out.twitter = String(j.twitter || j.extensions?.twitter || '').slice(0, 200);
      out.telegram = String(j.telegram || j.extensions?.telegram || '').slice(0, 200);
      out.website = String(j.website || j.extensions?.website || '').slice(0, 200);
      return out;
    } catch {}
  }
  return null;
}

function scoreToken(r) {
  let score = 50;
  const ageMin = Math.max(1, (Date.now() - r.created_at) / 60000);
  const speed = r.progress / ageMin; // % of curve per minute
  if (speed >= 3) score += 15; else if (speed >= 1.5) score += 8;
  const ratio = r.buys5m / Math.max(1, r.sells5m);
  if (ratio >= 1.5) score += 8;
  if (r.vol5m >= 5000) score += 7;
  score += Math.min(24, 12 * Number(r.smart_holders || 0));
  // 2026-12-10, 121 matured calls: top-10 >=22% → 31% reached 2x, <15% → 3% (holders with size are what
  // drags a token to migration; the hard caps maxTop10Pct/maxSingleHolderPct still cut single-wallet bundles).
  // Socials predicted nothing (2+ links 15% vs 1 link 19%) → no weight. Dev buy >=20 SOL = a launch farm (6%).
  const top10 = Number(r.top10_pct || 0);
  if (top10 >= 22) score += 10;
  else if (top10 >= 15) score += 3;
  else if (top10 > 0) score -= 8;
  if (Number(r.dev_buy_sol || 0) >= 20) score -= 8;
  if (Number(r.dev_pct || 0) > 3) score -= 6;
  return Math.max(0, Math.min(100, Math.round(score)));
}

async function pollCurve() {
  if (pollBusy) return { skipped: 'busy' };
  pollBusy = true;
  const now = Date.now();
  const stats = { polled: 0, finalists: 0, holderChecks: 0, calls: 0 };
  try {
    // Housekeeping: drop un-called tokens older than 24h
    db.prepare('DELETE FROM curve_tokens WHERE signal_at IS NULL AND created_at < ?').run(now - 72 * 3600_000);
    if (now - pathPrunedAt > 3600_000) { pathPrunedAt = now; db.prepare('DELETE FROM curve_call_path WHERE ts < ?').run(now - 30 * 86400_000); }
    if (now - reviveAt > REVIVE_EVERY_MS) {
      reviveAt = now;
      try { stats.revived = await reviveSweep(now); } catch { /* RPC down: next sweep */ }
    }
    // Early buyers of fresh calls (bundle / fresh wallets / shared funder), read from chain in the background
    for (const r of db.prepare('SELECT mint, bonding_curve, creator, signal_at FROM curve_tokens WHERE signal_at >= ? AND early_json IS NULL AND bonding_curve IS NOT NULL').all(now - 30 * 60_000)) {
      enqueueEarly(r, (out) => {
        db.prepare('UPDATE curve_tokens SET early_json = ? WHERE mint = ?').run(JSON.stringify(out), r.mint);
        try { recordEarlyFunders(r.mint, r.creator, out, Number(r.signal_at || Date.now())); } catch {}
      });
    }
    const reviving = (r) => r.revived_at && now - r.revived_at < REVIVE_WINDOW_MS;

    const rows = db.prepare(`
      SELECT * FROM curve_tokens
      WHERE dead = 0 AND (
        (signal_at IS NULL AND created_at >= ?) OR
        (signal_at IS NOT NULL AND signal_at >= ? AND (signal_at >= ? OR COALESCE(last_checked, 0) < ?))
      )
      ORDER BY created_at DESC
      LIMIT 4000
    `).all(now - P.maxTrackHours * 3600_000, now - P.outcomeHours * 3600_000, now - 6 * 3600_000, now - 600_000);

    const due = rows.filter((r) => {
      if (r.signal_at) return true;
      const ageMin = (now - r.created_at) / 60000;
      if (ageMin <= P.pollNewMin) {
        // ~2400 launches/h since the chain feed: young tokens are checked at fixed ages, every minute only once
        // they show life (curve ≥ HOT_PROGRESS)
        if (Number(r.max_progress || 0) >= HOT_PROGRESS) return true;
        const lastAge = r.last_checked ? (r.last_checked - r.created_at) / 60000 : -1;
        return YOUNG_CHECKPOINTS_MIN.some((cp) => cp > lastAge && cp <= ageMin);
      }
      return Number(r.max_progress || 0) >= P.minTrackProgress || r.migrated_at || reviving(r);
    });
    // Un-called tokens that never reached the tracking threshold → dead
    const deadIds = rows.filter((r) => !r.signal_at && !r.migrated_at && (now - r.created_at) / 60000 > P.pollNewMin && Number(r.max_progress || 0) < P.minTrackProgress && !reviving(r));
    const markDead = db.prepare('UPDATE curve_tokens SET dead = 1 WHERE mint = ?');
    for (const r of deadIds) markDead.run(r.mint);

    if (!due.length) return stats;
    const dex = await getDexTokensBatch(due.map((r) => r.mint), 'solana');
    const settings = getSettings();
    const upd = db.prepare(`
      UPDATE curve_tokens SET last_checked = ?, mcap = ?, progress = ?, max_progress = ?,
        buys5m = ?, sells5m = ?, buys1h = ?, sells1h = ?, vol5m = ?, vol1h = ?, chg5m = ?,
        post_peak_mcap = ?, post_min_mcap = ?, post_cur_mcap = ?, stage = ?, reject_reason = ?, score = ?
      WHERE mint = ?
    `);

    for (const r of due) {
      const pair = dex.get(r.mint);
      const ageMin = (now - r.created_at) / 60000;
      if (!pair) {
        if (ageMin > 12 && !r.signal_at && !reviving(r)) markDead.run(r.mint);
        continue;
      }
      if (pair._suspectPrice) continue;
      stats.polled++;
      const mcap = Number(pair.marketCap || pair.fdv || 0);
      const priceUsd = Number(pair.priceUsd || 0);
      const priceNative = Number(pair.priceNative || 0);
      const solUsd = priceNative > 0 ? priceUsd / priceNative : 0;
      const migrated = Boolean(r.migrated_at) || (pair.dexId && pair.dexId !== 'pumpfun');
      const progress = migrated ? 100 : (solUsd > 0 ? curveProgressFromMcapSol(mcap / solUsd) : 0);
      const t = {
        ...r,
        mcap,
        progress: Number(progress.toFixed(1)),
        max_progress: Math.max(Number(r.max_progress || 0), progress),
        buys5m: Number(pair.txns?.m5?.buys || 0),
        sells5m: Number(pair.txns?.m5?.sells || 0),
        buys1h: Number(pair.txns?.h1?.buys || 0),
        sells1h: Number(pair.txns?.h1?.sells || 0),
        vol5m: Number(pair.volume?.m5 || 0),
        vol1h: Number(pair.volume?.h1 || 0),
        chg5m: Number(pair.priceChange?.m5 || 0)
      };
      // Extra guard: if a called token jumps >5x to >$500K on 0 volume / <=2 dust txns, ignore phantom tick
      const prevMcap = Number(r.post_cur_mcap || r.mcap || 0);
      if (r.signal_at && mcap > 500_000 && t.vol5m < 50 && (t.buys5m + t.sells5m) <= 2 && prevMcap > 0 && mcap > prevMcap * 5) {
        continue;
      }
      // Painted-MCap guard matching curve_migrations (<3% liquidity of market cap after migration)
      const liqUsd = Number(pair.liquidity?.usd || 0);
      if (r.signal_at && migrated && mcap > 0 && liqUsd > 0 && liqUsd / mcap < 0.03) {
        continue;
      }
      for (const [col, minAge] of [['e5_json', 5], ['e15_json', 14]]) {
        if (!r[col] && ageMin >= minAge && ageMin < minAge + 10) {
          const snap = JSON.stringify({ age: Number(ageMin.toFixed(1)), mcap: Math.round(mcap), prog: t.progress, b5: t.buys5m, s5: t.sells5m,
            v5: Math.round(t.vol5m), b1h: t.buys1h, s1h: t.sells1h, v1h: Math.round(t.vol1h), chg5: t.chg5m });
          db.prepare(`UPDATE curve_tokens SET ${col} = ? WHERE mint = ?`).run(snap, r.mint);
        }
      }
      if (migrated && !r.migrated_at) {
        db.prepare('UPDATE curve_tokens SET migrated_at = ? WHERE mint = ?').run(now, r.mint);
        t.migrated_at = now;
      }
      // WS missed the migrate event → still track it (not counted in feed coverage)
      if (migrated && pair.dexId === 'pumpswap') { try { recordMigration(r.mint, Number(t.migrated_at || now), 'poll', pair); } catch {} }

      let stage = r.signal_at ? 'called' : 'watch';
      let reject = '';
      if (!r.signal_at) {
        if (migrated) { stage = 'missed'; reject = 'мигрировал до сигнала'; }
        else if (t.progress < P.progressMin) reject = `кривая ${t.progress.toFixed(0)}% < ${P.progressMin}%`;
        else if (t.progress > P.progressMax) reject = `кривая ${t.progress.toFixed(0)}% > ${P.progressMax}%`;
        else if (ageMin > P.maxAgeMin) reject = `возраст ${Math.round(ageMin)} мин`;
        else if (t.buys5m < P.minBuys5m) reject = `покупок 5м ${t.buys5m}`;
        else if (t.buys5m < t.sells5m * P.minBuySellRatio) reject = `покупки/продажи ${t.buys5m}/${t.sells5m}`;
        else if (t.vol5m < P.minVol5mUsd) reject = `объём 5м $${Math.round(t.vol5m)}`;
        else if (t.chg5m < P.minChg5m) reject = `падает ${t.chg5m}% за 5м`;
        else if (t.buys1h < P.minBuys1h) reject = `покупок 1ч ${t.buys1h}`;
        else stage = 'finalist';
      }

      if (stage === 'finalist') {
        stats.finalists++;
        // Holder check via Helius (cached 3 min per token)
        if (settings.heliusApiKey && (!r.holders_checked_at || now - r.holders_checked_at > 180_000)) {
          try {
            const h = await checkHolders(r, settings.heliusApiKey);
            stats.holderChecks++;
            if (h) {
              db.prepare('UPDATE curve_tokens SET holders_checked_at = ?, top10_pct = ?, max_holder_pct = ?, dev_pct = ?, smart_holders = ?, smart_list = ? WHERE mint = ?')
                .run(now, h.top10, h.maxHolder, h.devPct, h.smart.length, JSON.stringify(h.smart.slice(0, 10)), r.mint);
              Object.assign(t, { holders_checked_at: now, top10_pct: h.top10, max_holder_pct: h.maxHolder, dev_pct: h.devPct, smart_holders: h.smart.length });
            }
          } catch {}
        }
        if (!r.socials_checked) {
          const soc = await fetchSocials(r.uri);
          const checked = soc ? 1 : 2; // 1 = metadata read, 2 = metadata unavailable (no penalty)
          db.prepare('UPDATE curve_tokens SET socials = ?, socials_checked = ? WHERE mint = ?').run(JSON.stringify(soc || {}), checked, r.mint);
          t.socials = JSON.stringify(soc || {});
          t.socials_checked = checked;
        }
        if (!t.holders_checked_at) { stage = 'watch'; reject = 'нет проверки держателей (Helius)'; }
        else if (Number(t.top10_pct) > P.maxTop10Pct) { stage = 'watch'; reject = `топ-10 ${t.top10_pct}%`; }
        else if (Number(t.max_holder_pct) > P.maxSingleHolderPct) { stage = 'watch'; reject = `крупный держатель ${t.max_holder_pct}%`; }
        else if (Number(t.dev_pct) > P.maxDevPct) { stage = 'watch'; reject = `дев держит ${t.dev_pct}%`; }
      }

      t.score = scoreToken(t);
      if (stage === 'finalist' && t.score < P.minScore) { stage = 'watch'; reject = `score ${t.score} < ${P.minScore}`; }

      if (stage === 'finalist' && !r.signal_at) {
        db.prepare(`UPDATE curve_tokens SET signal_at = ?, signal_mcap = ?, signal_progress = ?, signal_score = ?,
          signal_buys5m = ?, signal_sells5m = ?, signal_vol5m = ?, signal_buys1h = ?, signal_sells1h = ?, signal_chg5m = ?,
          signal_age_min = ?, score_version = ? WHERE mint = ?`)
          .run(now, mcap, t.progress, t.score, t.buys5m, t.sells5m, t.vol5m, t.buys1h, t.sells1h, t.chg5m,
            (now - r.created_at) / 60000, SCORE_VERSION, r.mint);
        t.signal_at = now;
        t.signal_mcap = mcap;
        stage = 'called';
        stats.calls++;
        addLog('curve', `До миграции: $${t.symbol} @ $${(mcap / 1000).toFixed(1)}K, кривая ${t.progress.toFixed(0)}%, score ${t.score}`);
      }

      const isCalled = Boolean(t.signal_at);
      const peak = isCalled ? Math.max(Number(r.post_peak_mcap || 0), mcap) : null;
      const minM = isCalled ? (Number(r.post_min_mcap || 0) > 0 ? Math.min(Number(r.post_min_mcap), mcap || Infinity) : mcap) : null;
      upd.run(now, mcap, t.progress, t.max_progress, t.buys5m, t.sells5m, t.buys1h, t.sells1h, t.vol5m, t.vol1h, t.chg5m,
        peak, minM, isCalled ? mcap : null, isCalled ? 'called' : stage, reject, t.score, r.mint);
      if (isCalled && mcap > 0) { try { recordCallPath(t, now); } catch {} }
      if (stage === 'missed') markDead.run(r.mint); // migrated without our call → nothing more to track
    }
    return stats;
  } finally {
    pollBusy = false;
  }
}

const INCINERATOR = '1nc1nerator11111111111111111111111111111111';
const WSOL = 'So11111111111111111111111111111111111111112';
/** Holder concentration right after migration (excluding the PumpSwap pool and burned tokens), cheap RPC through the Helius gate. */
async function checkMigrationHolders(mint, poolAddress, apiKey) {
  if (!heliusGate.heliusAvailable('rpc', 'bulk')) return null;
  let largest, info;
  try { largest = await heliusGate.heliusRpc(apiKey, 'getTokenLargestAccounts', [mint], 'bulk'); } catch { return null; }
  const accs = largest?.result?.value || [];
  if (!accs.length) return null;
  try { info = await heliusGate.heliusRpc(apiKey, 'getMultipleAccounts', [accs.map((a) => a.address), { encoding: 'jsonParsed' }], 'bulk'); } catch { return null; }
  const infos = info?.result?.value || [];
  const holders = [];
  let burned = 0;
  for (let i = 0; i < accs.length; i++) {
    const owner = infos[i]?.data?.parsed?.info?.owner || '';
    if (owner === INCINERATOR) { burned += Number(accs[i].uiAmount || 0); continue; }
    if (!owner || owner === poolAddress) continue;
    holders.push(Number(accs[i].uiAmount || 0));
  }
  const circulating = Math.max(1, SUPPLY - burned);
  for (let i = 0; i < holders.length; i++) holders[i] = (holders[i] / circulating) * 100;
  if (!holders.length) return null;
  holders.sort((a, b) => b - a);
  // "Packs": holders with near-identical balances (±3%). 2026-12-20: one-minute collapses were single sells by 12+ wallets
  // holding near-identical amounts (FINGER: 12 × 0.6M), invisible in top-10 / max holder
  let packN = 0;
  let packPct = 0;
  for (const b of holders) {
    if (b < 0.05) continue;
    const grp = holders.filter((v) => Math.abs(v / b - 1) <= 0.03);
    const s = grp.reduce((x, y) => x + y, 0);
    if (grp.length > packN || (grp.length === packN && s > packPct)) { packN = grp.length; packPct = s; }
  }
  return {
    top10: Number(holders.slice(0, 10).reduce((s, v) => s + v, 0).toFixed(1)), maxHolder: Number(Math.max(...holders).toFixed(1)),
    top20: Number(holders.slice(0, 20).reduce((s, v) => s + v, 0).toFixed(1)), packN, packPct: Number(packPct.toFixed(1))
  };
}

/**
 * 2026-12-20: about a third of real graduations fall >80% between two one-minute samples (median ~9 min after a 2-min entry):
 * single sells by 12+ wallets holding near-identical amounts, or one wallet with ~60% of supply; top-10 / max holder miss most.
 * For every real (1B-supply) migration, right after its first check: what the early curve buyers, the slot 0–2 bundle and the
 * dev still hold (free RPC; top-20 and equal-size packs come from the Helius holder check). Statistics only: to test whether
 * this predicts the collapse.
 */
function queueMigrationEarly(now) {
  const rows = db.prepare(`
    SELECT m.mint, m.migrated_at, m.pair_address, t.bonding_curve, t.creator
    FROM curve_migrations m JOIN curve_tokens t ON t.mint = m.mint
    WHERE m.migrated_at >= ? AND m.invalid IS NULL AND m.supply > 0 AND m.supply < 1.05e9 AND m.m_checked_at IS NOT NULL
      AND m.mig_early_json IS NULL AND t.bonding_curve IS NOT NULL AND m.pair_address IS NOT NULL AND m.pair_address != ''
  `).all(now - 6 * 60_000);
  for (const r of rows) {
    enqueueEarly({
      mint: r.mint, bonding_curve: r.bonding_curve, creator: r.creator, signal_at: r.migrated_at, maxPages: 25,
      holdings: true, skipWallets: true, front: true, key: 'm' + r.mint
    }, (out) => {
      const at = out?.holdCheckedAt || Date.now();
      db.prepare('UPDATE curve_migrations SET mig_early_json = ? WHERE mint = ?')
        .run(JSON.stringify({ ...out, lagSec: Math.round((at - r.migrated_at) / 1000) }), r.mint);
    });
  }
  return rows.length;
}

let migBusy = false;
/**
 * Poll tracked migrations: every 3 min in the first hour, 10 min until 6h, 30 min until 24h, then done.
 * On top of that, a price point every minute of the first hour goes to mig_path (statistics only); the study
 * columns (peaks, min, current) keep the 3/10/30-min cadence so they stay comparable with the 12-16 study.
 */
async function pollMigrations() {
  if (migBusy) return null;
  migBusy = true;
  const now = Date.now();
  try {
    db.prepare('DELETE FROM curve_migrations WHERE migrated_at < ?').run(now - 14 * 86400_000);
    db.prepare('DELETE FROM early_funder_hits WHERE seen_at < ?').run(now - 30 * 86400_000);
    db.prepare('UPDATE curve_migrations SET done = 1 WHERE done = 0 AND migrated_at < ?').run(now - 24 * 3600_000);
    try { migrationPath.prunePaths(now); } catch { /* stats only */ }
    // Profile flags (hot theme / junk / early dump) — statistics only; also backfills older rows a batch at a time
    try { require('./migrationFlags').backfillFlags(200); } catch { /* stats only */ }
    // 2B-supply launches are marked invalid (and no longer polled) as soon as their supply is read
    try { await require('./migrationFlags').checkSupplies(200); } catch { /* stats only */ }
    try { queueMigrationEarly(now); } catch { /* stats only */ }
    // All open rows, no LIMIT: ~600–900 migrations are open at once (24h each), and a LIMIT 400 silently stopped
    // polling everything older than ~12–16h (so peak_24h / cur_mcap really ended there).
    const rows = db.prepare('SELECT * FROM curve_migrations WHERE done = 0 ORDER BY migrated_at DESC').all();
    let lastSample = new Map();
    try { lastSample = migrationPath.lastSampleMap(now); } catch { /* stats only */ }
    const due = rows.filter((r) => {
      const age = now - r.migrated_at;
      if (age < 90_000) return false; // give Dexscreener a moment to list the PumpSwap pair
      const every = age < 3600_000 ? 180_000 : age < 6 * 3600_000 ? 600_000 : 1800_000;
      r.fullDue = now - Number(r.last_checked || 0) >= every;
      r.minuteDue = migrationPath.isMinuteDue(r, now, lastSample);
      return r.fullDue || r.minuteDue;
    });
    if (!due.length) return { polled: 0 };
    const dex = await getDexTokensBatch(due.map((r) => r.mint), 'solana');
    const apiKey = getSettings().heliusApiKey;
    // SOL/USD from SOL-quoted pairs only (priceNative is in the quote token)
    const solPrices = [...dex.values()]
      .filter((p) => p?.quoteToken?.address === WSOL && Number(p.priceNative) > 0)
      .map((p) => Number(p.priceUsd) / Number(p.priceNative))
      .sort((a, b) => a - b);
    const batchSolUsd = solPrices.length ? solPrices[Math.floor(solPrices.length / 2)] : 0;
    let polled = 0;
    let sampled = 0;
    for (const r of due) {
      const pair = dex.get(r.mint);
      const age = now - r.migrated_at;
      if (!pair) {
        if (!r.fullDue) continue; // a per-minute sample only: nothing to record
        if (age > 2 * 3600_000 && !r.m_checked_at) db.prepare('UPDATE curve_migrations SET done = 1, last_checked = ? WHERE mint = ?').run(now, r.mint);
        else db.prepare('UPDATE curve_migrations SET last_checked = ? WHERE mint = ?').run(now, r.mint);
        continue;
      }
      if (pair._suspectPrice) continue;
      try { migrationPath.recordPoint(r, pair, now); sampled++; } catch { /* stats only */ }
      if (!r.fullDue) continue; // per-minute sample only; the study columns keep their own cadence
      polled++;
      const mcap = Number(pair.marketCap || pair.fdv || 0);
      const solUsd = batchSolUsd;
      const u = { last_checked: now, cur_mcap: mcap };
      if (!r.symbol && pair.baseToken?.symbol) { u.symbol = String(pair.baseToken.symbol).slice(0, 32); u.name = String(pair.baseToken.name || '').slice(0, 64); }
      if (!r.m_checked_at) {
        Object.assign(u, {
          m_checked_at: now, m_mcap: mcap, m_liq: Number(pair.liquidity?.usd || 0),
          m_buys5m: Number(pair.txns?.m5?.buys || 0), m_sells5m: Number(pair.txns?.m5?.sells || 0),
          m_buys1h: Number(pair.txns?.h1?.buys || 0), m_sells1h: Number(pair.txns?.h1?.sells || 0), m_vol1h: Number(pair.volume?.h1 || 0),
          m_socials: (pair.info?.socials || []).length + (pair.info?.websites || []).length,
          pair_address: pair.pairAddress || '', dex_id: pair.dexId || ''
        });
      }
      if (!(Number(r.base_mcap) > 0) && solUsd > 0) u.base_mcap = MIG_MCAP_SOL * solUsd;
      if (!r.m_holders_checked && apiKey && age >= 180_000) {
        const h = await checkMigrationHolders(r.mint, pair.pairAddress || r.pair_address, apiKey);
        if (h) Object.assign(u, { m_top10: h.top10, m_max_holder: h.maxHolder, m_top20: h.top20, m_pack_n: h.packN, m_pack_pct: h.packPct, m_holders_checked: 1 });
      }
      if (r.mcap_30m == null && age >= 30 * 60_000) {
        Object.assign(u, { mcap_30m: mcap, buys1h_30m: Number(pair.txns?.h1?.buys || 0), sells1h_30m: Number(pair.txns?.h1?.sells || 0), vol1h_30m: Number(pair.volume?.h1 || 0) });
      }
      if (r.pair_created_at == null && pair.pairCreatedAt) u.pair_created_at = Number(pair.pairCreatedAt);
      const invalid = migrationInvalidReason(r, pair, u.m_max_holder ?? r.m_max_holder);
      if (invalid) { u.invalid = invalid; u.done = 1; }
      const prevPeak = Math.max(Number(r.peak_1h || 0), Number(r.peak_6h || 0), Number(r.peak_24h || 0));
      if (age <= 3600_000) u.peak_1h = Math.max(Number(r.peak_1h || 0), mcap);
      if (age <= 6 * 3600_000) u.peak_6h = Math.max(Number(r.peak_6h || 0), Number(u.peak_1h || 0), mcap);
      u.peak_24h = Math.max(Number(r.peak_24h || 0), Number(u.peak_6h || 0), mcap);
      if (age >= 30 * 60_000) u.peak_post30m = Math.max(Number(r.peak_post30m || 0), mcap);
      if (mcap > prevPeak) u.peak_at = now;
      u.min_mcap = Number(r.min_mcap || 0) > 0 ? Math.min(Number(r.min_mcap), mcap || Infinity) : mcap;
      if (u.m_checked_at && !u.invalid) {
        try { Object.assign(u, require('./migrationFlags').computeFlags({ ...r, ...u })); } catch { /* stats only */ }
      }
      const keys = Object.keys(u);
      db.prepare(`UPDATE curve_migrations SET ${keys.map((k) => `${k} = ?`).join(', ')} WHERE mint = ?`).run(...keys.map((k) => u[k]), r.mint);
    }
    return { polled, sampled };
  } finally {
    migBusy = false;
  }
}

function getMigrationSnapshot(now) {
  const feedRows = db.prepare('SELECT * FROM curve_feed_hourly WHERE hour >= ?').all(hourOf(now) - 23 * 3600_000);
  const sum = (k) => feedRows.reduce((s, r) => s + Number(r[k] || 0), 0);
  const migs24 = sum('migrations');
  // Coverage over real graduations only (the hourly counter also counts hand-made pools)
  const wsReal = db.prepare(`SELECT COUNT(*) AS n, SUM(in_feed) AS f FROM curve_migrations
    WHERE source = 'ws' AND invalid IS NULL AND m_checked_at IS NOT NULL AND migrated_at >= ?`).get(now - 24 * 3600_000);
  const coverage = {
    hours: feedRows.length, creates: sum('creates'), migrations: Number(wsReal.n || 0), migrationsInFeed: Number(wsReal.f || 0),
    coveragePct: wsReal.n ? Math.round((Number(wsReal.f || 0) / wsReal.n) * 100) : null,
    rawMigrationEvents: migs24,
    downMin: Math.round(sum('down_sec') / 60), reconnects: sum('reconnects')
  };
  const x = (r) => (Number(r.base_mcap) > 0 ? Number(r.peak_24h || 0) / Number(r.base_mcap) : null);
  const matured = db.prepare('SELECT * FROM curve_migrations WHERE m_checked_at IS NOT NULL AND invalid IS NULL AND migrated_at <= ? AND migrated_at >= ?')
    .all(now - 6 * 3600_000, now - 14 * 86400_000);
  const n = matured.length;
  const pct = (f) => (n ? Math.round((matured.filter(f).length / n) * 100) : 0);
  const recent = db.prepare('SELECT * FROM curve_migrations WHERE migrated_at >= ? AND invalid IS NULL AND m_checked_at IS NOT NULL ORDER BY COALESCE(peak_24h, 0) DESC LIMIT 40').all(now - 24 * 3600_000);
  let profile = null;
  try { profile = require('./migrationFlags').getFlagsSnapshot(now); } catch { /* stats only */ }
  let minutePath = null;
  try { minutePath = migrationPath.getPathStats(now); } catch { /* stats only */ }
  return {
    coverage,
    profile,
    minutePath,
    stats: {
      last24h: db.prepare('SELECT COUNT(*) AS c FROM curve_migrations WHERE migrated_at >= ? AND invalid IS NULL').get(now - 24 * 3600_000).c,
      excluded24h: db.prepare('SELECT COUNT(*) AS c FROM curve_migrations WHERE migrated_at >= ? AND invalid IS NOT NULL').get(now - 24 * 3600_000).c,
      matured: n,
      pct2x: pct((r) => x(r) >= 2), pct5x: pct((r) => x(r) >= 5), pct10x: pct((r) => x(r) >= 10),
      pct500k: pct((r) => Number(r.peak_24h || 0) >= 500_000),
      pctInFeed: pct((r) => r.in_feed === 1)
    },
    list: recent.map((r) => ({
      mint: r.mint, symbol: r.symbol, name: r.name, migratedAt: r.migrated_at, inFeed: r.in_feed === 1, called: r.curve_called === 1,
      ttmMin: r.ttm_min != null ? Math.round(r.ttm_min) : null, devBuySol: r.dev_buy_sol, baseMcap: r.base_mcap,
      buys1h: r.m_buys1h, sells1h: r.m_sells1h, liq: r.m_liq, top10: r.m_top10, maxHolder: r.m_max_holder,
      peakMcap: r.peak_24h, maxX: x(r) != null ? Number(x(r).toFixed(2)) : null, curMcap: r.cur_mcap
    }))
  };
}

function parseSocials(s) {
  try { const j = JSON.parse(s || '{}'); return { twitter: j.twitter || '', telegram: j.telegram || '', website: j.website || '' }; } catch { return {}; }
}

function curveVerdict(r) {
  const entry = Number(r.signal_mcap || 0);
  const x = entry > 0 ? Number(r.post_peak_mcap || entry) / entry : 1;
  const cur = Number(r.post_cur_mcap || 0);
  const hoursSince = (Date.now() - Number(r.signal_at || 0)) / 3600_000;
  if (x >= 10) return { x, verdict: '10x+' };
  if (x >= 5) return { x, verdict: '5x+' };
  if (x >= 2) return { x, verdict: cur > 0 && cur <= entry * 0.3 ? '2x → слив' : '2x' };
  if (!r.migrated_at && hoursSince > 2) return { x, verdict: 'не мигрировал' };
  if (cur > 0 && cur <= entry * 0.3) return { x, verdict: 'слив' };
  return { x, verdict: r.migrated_at ? 'мигрировал' : 'на кривой' };
}

/** Snapshot block for the site tab (null outside the local runner → caller keeps the previous block). */
function getCurveSnapshot() {
  if (process.env.RADAR_RUNNER !== 'local') return null;
  const now = Date.now();
  const live = db.prepare(`
    SELECT * FROM curve_tokens
    WHERE dead = 0 AND signal_at IS NULL AND migrated_at IS NULL AND created_at >= ? AND progress >= 25
    ORDER BY (stage = 'finalist') DESC, progress DESC
    LIMIT 30
  `).all(now - 3 * 3600_000).map((r) => ({
    mint: r.mint, symbol: r.symbol, name: r.name, ageMin: Math.round((now - r.created_at) / 60000),
    mcap: r.mcap, progress: r.progress, buys5m: r.buys5m, sells5m: r.sells5m, vol5m: r.vol5m, chg5m: r.chg5m,
    top10: r.top10_pct, devPct: r.dev_pct, smart: r.smart_holders, socials: parseSocials(r.socials),
    score: r.score, stage: r.stage, reject: r.reject_reason
  }));

  // All calls, no LIMIT: LIMIT 400 silently dropped the oldest calls (incl. the best ones) from the top-10 and stats.
  // Exclude fake/painted-MCap and honeypot tokens flagged by curve_migrations (e.g. rock 491x, Gem 436x).
  const allCalledRows = db.prepare(`
    SELECT c.*, cm.invalid AS mig_invalid
    FROM curve_tokens c
    LEFT JOIN curve_migrations cm ON cm.mint = c.mint
    WHERE c.signal_at IS NOT NULL
    ORDER BY c.signal_at DESC
  `).all();
  const calledRows = allCalledRows.filter((r) => !isFakeCurveInvalid(r.mig_invalid));
  const excludedFake = allCalledRows.length - calledRows.length;
  const calls = calledRows.map((r) => {
    const v = curveVerdict(r);
    return {
      mint: r.mint, symbol: r.symbol, name: r.name, signalAt: r.signal_at, entryMcap: r.signal_mcap,
      entryProgress: r.signal_progress, score: r.signal_score, peakMcap: r.post_peak_mcap, curMcap: r.post_cur_mcap,
      migratedAt: r.migrated_at, maxX: Number(v.x.toFixed(2)), verdict: v.verdict,
      top10: r.top10_pct, devPct: r.dev_pct, smart: r.smart_holders, socials: parseSocials(r.socials)
    };
  });
  // Stats only over calls old enough to have an outcome (≥ 2h)
  const matured = calls.filter((c) => now - c.signalAt >= 2 * 3600_000);
  const n = matured.length;
  const pct = (f) => (n ? Math.round((matured.filter(f).length / n) * 100) : 0);
  const xs = matured.map((c) => c.maxX).sort((a, b) => a - b);

  const hourAgo = now - 3600_000;
  return {
    updatedAt: now,
    feed: {
      connected: wsState.connected,
      lastMsgAt: wsState.lastMsgAt,
      createsLastHour: wsState.creates.filter((t) => t >= hourAgo).length,
      migrationsLastHour: wsState.migrations.filter((t) => t >= hourAgo).length,
      chainFeeds: chainFeed ? chainFeed.connected() : [],
      heliusFallbackOn: Boolean(chainFeed?.stats.heliusOpenSince),
      createsBySource,
      trackedNow: db.prepare('SELECT COUNT(*) AS c FROM curve_tokens WHERE dead = 0 AND signal_at IS NULL AND migrated_at IS NULL AND created_at >= ?').get(now - P.maxTrackHours * 3600_000).c
    },
    params: P,
    stats: {
      total: calls.length,
      excludedFake,
      matured: n,
      pctMigrated: pct((c) => Boolean(c.migratedAt)),
      pct2x: pct((c) => c.maxX >= 2),
      pct5x: pct((c) => c.maxX >= 5),
      pct10x: pct((c) => c.maxX >= 10),
      pctDump: pct((c) => c.verdict.includes('слив')),
      medianX: xs.length ? xs[Math.floor(xs.length / 2)] : 0,
      bestX: xs.length ? xs[xs.length - 1] : 0
    },
    live,
    calls: calls.slice(0, 80),
    topCalls: [...calls].sort((a, b) => b.maxX - a.maxX).slice(0, 10),
    migrations: getMigrationSnapshot(now),
    insta: instaWatch.getInstaSnapshot(now),
    funders: getFunderStats(now)
  };
}

function getFunderStats(now = Date.now()) {
  const rows = db.prepare(`
    SELECT h.funder, h.mint, h.buyers_funded, h.total_pct, h.is_creator, h.seen_at,
      c.symbol, c.signal_at, c.signal_mcap, c.post_peak_mcap, c.post_cur_mcap, c.migrated_at,
      cm.invalid AS mig_invalid
    FROM early_funder_hits h
    JOIN curve_tokens c ON c.mint = h.mint
    LEFT JOIN curve_migrations cm ON cm.mint = h.mint
    WHERE h.seen_at >= ?
    ORDER BY h.seen_at DESC
  `).all(now - 30 * 86400_000).filter((r) => !isFakeCurveInvalid(r.mig_invalid));

  const byFunder = new Map();
  const seenMints = new Set();
  for (const r of rows) {
    seenMints.add(r.mint);
    if (!byFunder.has(r.funder)) byFunder.set(r.funder, []);
    byFunder.get(r.funder).push(r);
  }

  let repeatFunders = 0;
  let clusterFunders = 0;
  const list = [];

  for (const [funder, items] of byFunder.entries()) {
    const tokens = items.length;
    const clusterLaunches = items.filter((x) => Number(x.buyers_funded || 0) >= 2).length;
    if (tokens >= 2) repeatFunders++;
    if (clusterLaunches >= 1) clusterFunders++;
    if (tokens < 2 && clusterLaunches < 1) continue;

    let matured = 0;
    let migrated = 0;
    let hits2x = 0;
    let hits3x = 0;
    let hits5x = 0;
    let dead = 0;
    const xs = [];
    let buyersSum = 0;
    let pctSum = 0;
    let lastSeen = 0;

    for (const x of items) {
      buyersSum += Number(x.buyers_funded || 1);
      pctSum += Number(x.total_pct || 0);
      if (Number(x.seen_at || 0) > lastSeen) lastSeen = Number(x.seen_at);
      if (x.migrated_at) migrated++;
      const entry = Number(x.signal_mcap || 0);
      const peak = Number(x.post_peak_mcap || entry || 0);
      const cur = Number(x.post_cur_mcap || 0);
      const maxX = entry > 0 ? peak / entry : 1;
      const isMatured = x.signal_at && (now - Number(x.signal_at) >= 2 * 3600_000);
      if (entry > 0 && isMatured) {
        matured++;
        xs.push(maxX);
        if (maxX >= 2) hits2x++;
        if (maxX >= 3) hits3x++;
        if (maxX >= 5) hits5x++;
        if (cur > 0 && cur / entry <= 0.2) dead++;
      }
    }
    xs.sort((a, b) => a - b);
    const medianX = xs.length ? Number(xs[Math.floor(xs.length / 2)].toFixed(2)) : null;
    const bestX = items.reduce((mx, x) => {
      const e = Number(x.signal_mcap || 0);
      const p = Number(x.post_peak_mcap || e || 0);
      return Math.max(mx, e > 0 ? p / e : 1);
    }, 1);

    list.push({
      funder,
      tokens,
      clusterLaunches,
      avgBuyers: Number((buyersSum / tokens).toFixed(1)),
      avgPct: Number((pctSum / tokens).toFixed(1)),
      matured,
      migrated,
      hits2x,
      hits3x,
      hits5x,
      dead,
      pct2x: matured ? Math.round((hits2x / matured) * 100) : null,
      pct3x: matured ? Math.round((hits3x / matured) * 100) : null,
      pctMig: Math.round((migrated / tokens) * 100),
      medianX,
      bestX: Number(bestX.toFixed(2)),
      lastSeen,
      recent: items.slice(0, 4).map((x) => {
        const e = Number(x.signal_mcap || 0);
        const p = Number(x.post_peak_mcap || e || 0);
        return {
          symbol: x.symbol || x.mint.slice(0, 4),
          mint: x.mint,
          maxX: e > 0 ? Number((p / e).toFixed(1)) : 1,
          buyers: Number(x.buyers_funded || 1),
          mig: Boolean(x.migrated_at)
        };
      })
    });
  }

  list.sort((a, b) => {
    const aRep = a.tokens >= 2 ? 1 : 0;
    const bRep = b.tokens >= 2 ? 1 : 0;
    if (bRep !== aRep) return bRep - aRep;
    if (b.hits2x !== a.hits2x) return b.hits2x - a.hits2x;
    if (b.clusterLaunches !== a.clusterLaunches) return b.clusterLaunches - a.clusterLaunches;
    if (b.tokens !== a.tokens) return b.tokens - a.tokens;
    return (b.bestX || 0) - (a.bestX || 0);
  });

  return {
    stats: {
      tokensTracked: seenMints.size,
      uniqueFunders: byFunder.size,
      repeatFunders,
      clusterFunders
    },
    list: list.slice(0, 30)
  };
}

/**
 * Remove bogus 0-volume dust-rounding spikes (e.g. $114M MCap from a 2-lamport PumpSwap dust swap)
 * from curve_call_path and recompute curve_tokens post_peak_mcap / post_cur_mcap / mcap from clean history.
 */
function healBogusCurveSpikes() {
  const affected = db.prepare(`
    SELECT DISTINCT p.mint
    FROM curve_call_path p
    WHERE p.mcap > 500000 AND COALESCE(p.vol5m, 0) < 50 AND (COALESCE(p.buys5m, 0) + COALESCE(p.sells5m, 0)) <= 2
  `).all().map((r) => r.mint);
  if (!affected.length) return 0;

  db.prepare(`
    DELETE FROM curve_call_path
    WHERE mcap > 500000 AND COALESCE(vol5m, 0) < 50 AND (COALESCE(buys5m, 0) + COALESCE(sells5m, 0)) <= 2
  `).run();

  const upd = db.prepare(`
    UPDATE curve_tokens
    SET post_peak_mcap = ?, post_cur_mcap = ?, mcap = CASE WHEN mcap > 500000 THEN ? ELSE mcap END
    WHERE mint = ?
  `);
  let healed = 0;
  for (const mint of affected) {
    const row = db.prepare('SELECT symbol, signal_mcap, post_peak_mcap, post_cur_mcap FROM curve_tokens WHERE mint = ?').get(mint);
    if (!row) continue;
    const agg = db.prepare('SELECT MAX(mcap) AS pk FROM curve_call_path WHERE mint = ?').get(mint);
    const last = db.prepare('SELECT mcap FROM curve_call_path WHERE mint = ? ORDER BY ts DESC LIMIT 1').get(mint);
    const sig = Number(row.signal_mcap || 0);
    const cleanPeak = Math.max(sig, Number(agg?.pk || 0));
    const cleanCur = Number(last?.mcap || sig);
    upd.run(cleanPeak, cleanCur, cleanCur, mint);
    healed++;
    addLog('curve', `Очищен баг капы $${row.symbol}: пик $${(Number(row.post_peak_mcap || 0) / 1e6).toFixed(2)}M → $${(cleanPeak / 1e3).toFixed(1)}K`, 'info');
  }
  return healed;
}

let chainFeed = null;
function startCurveWatch() {
  if (pollTimer) return;
  stopped = false;
  try { healBogusCurveSpikes(); } catch {}
  connectWs();
  instaWatch.startInstaWatch();
  if (process.env.CURVE_CHAIN_FEED !== '0') {
    chainFeed = startPumpCreateFeed({
      onCreate: (ev, source) => insertCreate(ev, 'chain:' + source),
      getHeliusKey: () => getSettings().heliusApiKey || '',
      chargeHelius: (credits) => heliusGate.chargeHelius(credits),
      heliusAllowed: () => heliusGate.heliusAvailable('enhanced', 'bulk')
    });
  }
  pollTimer = setInterval(() => {
    watchdog();
    try { flushFeedCounters(); } catch {}
    pollCurve()
      .then(() => pollMigrations())
      .catch((e) => addLog('curve', `poll: ${e?.message || e}`, 'error'));
  }, 60_000);
}

function stopCurveWatch() {
  stopped = true;
  if (pollTimer) clearInterval(pollTimer);
  pollTimer = null;
  instaWatch.stopInstaWatch();
  try { ws?.close(); } catch {}
  try { chainFeed?.stop(); } catch {}
  chainFeed = null;
}

module.exports = { startCurveWatch, stopCurveWatch, pollCurve, pollMigrations, flushFeedCounters, recordMigration, getCurveSnapshot, curveProgressFromMcapSol, healBogusCurveSpikes, CURVE_PARAMS: P };
