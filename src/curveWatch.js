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
`);
// Activity at the moment of the call (the live columns are overwritten by later polls)
for (const col of ['signal_buys5m INTEGER', 'signal_sells5m INTEGER', 'signal_vol5m REAL', 'signal_buys1h INTEGER',
  'signal_sells1h INTEGER', 'signal_chg5m REAL', 'signal_age_min REAL', 'score_version INTEGER']) {
  try { db.exec(`ALTER TABLE curve_tokens ADD COLUMN ${col}`); } catch { /* exists */ }
}
const SCORE_VERSION = 2; // 1 = until 2026-12-10 (top-10 penalty, socials weight); 2 = top-10 bonus, no socials

const wsState = { connected: false, lastMsgAt: 0, connectedAt: 0, reconnects: 0, creates: [], migrations: [] };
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
    wsState.connected = true;
    wsState.connectedAt = Date.now();
    wsState.lastMsgAt = Date.now();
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
      pushRecent(wsState.creates, Date.now());
      db.prepare(`
        INSERT OR IGNORE INTO curve_tokens (mint, symbol, name, creator, bonding_curve, dev_buy_sol, uri, created_at, progress, max_progress, stage)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 'new')
      `).run(m.mint, String(m.symbol || '').slice(0, 32), String(m.name || '').slice(0, 64), m.traderPublicKey || '',
        m.bondingCurveKey || '', Number(m.solAmount || 0), String(m.uri || '').slice(0, 300), Date.now());
    } else if (m.txType === 'migrate' && m.mint) {
      pushRecent(wsState.migrations, Date.now());
      db.prepare('UPDATE curve_tokens SET migrated_at = COALESCE(migrated_at, ?) WHERE mint = ?').run(Date.now(), m.mint);
    }
  };
  ws.onclose = () => {
    wsState.connected = false;
    wsState.reconnects++;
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
    WHERE COALESCE(chain, 'solana') = 'solana' AND is_banned = 0 AND tier IN ('S', 'A')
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
    db.prepare('DELETE FROM curve_tokens WHERE signal_at IS NULL AND created_at < ?').run(now - 24 * 3600_000);

    const rows = db.prepare(`
      SELECT * FROM curve_tokens
      WHERE dead = 0 AND (
        (signal_at IS NULL AND created_at >= ?) OR
        (signal_at IS NOT NULL AND signal_at >= ? AND (signal_at >= ? OR COALESCE(last_checked, 0) < ?))
      )
      ORDER BY created_at DESC
      LIMIT 600
    `).all(now - P.maxTrackHours * 3600_000, now - P.outcomeHours * 3600_000, now - 6 * 3600_000, now - 600_000);

    const due = rows.filter((r) => {
      if (r.signal_at) return true;
      const ageMin = (now - r.created_at) / 60000;
      if (ageMin <= P.pollNewMin) return true;
      return Number(r.max_progress || 0) >= P.minTrackProgress || r.migrated_at;
    });
    // Un-called tokens that never reached the tracking threshold → dead
    const deadIds = rows.filter((r) => !r.signal_at && !r.migrated_at && (now - r.created_at) / 60000 > P.pollNewMin && Number(r.max_progress || 0) < P.minTrackProgress);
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
        if (ageMin > 12 && !r.signal_at) markDead.run(r.mint);
        continue;
      }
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
      if (migrated && !r.migrated_at) {
        db.prepare('UPDATE curve_tokens SET migrated_at = ? WHERE mint = ?').run(now, r.mint);
        t.migrated_at = now;
      }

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
      if (stage === 'missed') markDead.run(r.mint); // migrated without our call → nothing more to track
    }
    return stats;
  } finally {
    pollBusy = false;
  }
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

  const calledRows = db.prepare('SELECT * FROM curve_tokens WHERE signal_at IS NOT NULL ORDER BY signal_at DESC LIMIT 400').all();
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
      trackedNow: db.prepare('SELECT COUNT(*) AS c FROM curve_tokens WHERE dead = 0 AND signal_at IS NULL AND migrated_at IS NULL AND created_at >= ?').get(now - P.maxTrackHours * 3600_000).c
    },
    params: P,
    stats: {
      total: calls.length,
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
    calls: calls.slice(0, 80)
  };
}

function startCurveWatch() {
  if (pollTimer) return;
  stopped = false;
  connectWs();
  pollTimer = setInterval(() => {
    watchdog();
    pollCurve().catch((e) => addLog('curve', `poll: ${e?.message || e}`, 'error'));
  }, 60_000);
}

function stopCurveWatch() {
  stopped = true;
  if (pollTimer) clearInterval(pollTimer);
  pollTimer = null;
  try { ws?.close(); } catch {}
}

module.exports = { startCurveWatch, stopCurveWatch, pollCurve, getCurveSnapshot, curveProgressFromMcapSol, CURVE_PARAMS: P };
