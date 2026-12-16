'use strict';

/**
 * Price path of every pump.fun migration — statistics only (no Telegram, no scoring).
 *
 * Every poll of a migration appends one point: each minute during the first hour, then the normal
 * 10 / 30-min cadence until 24h. A point is [sec since migration, MCap $, liquidity $, buys 5m, sells 5m, volume 5m $]
 * straight from the Dexscreener pair.
 * Why: the study only had a check at ~2 min and one at 30 min. Runners peak ~1h after migration, so the first
 * minutes decide the entry; this path shows how runners and dumps differ at minutes 3–15 and allows honest
 * entry/exit backtests later.
 * One compact JSON row per migration, pruned together with curve_migrations (14 days).
 */

const { db } = require('./db');

db.exec(`
  CREATE TABLE IF NOT EXISTS mig_path (
    mint TEXT PRIMARY KEY,
    migrated_at INTEGER NOT NULL,
    first_at INTEGER,
    first_t INTEGER,
    n INTEGER NOT NULL DEFAULT 0,
    n1h INTEGER NOT NULL DEFAULT 0,
    last_at INTEGER,
    pts TEXT NOT NULL DEFAULT '[]'
  );
  CREATE INDEX IF NOT EXISTS idx_mig_path_at ON mig_path(migrated_at);
`);

const MINUTE_WINDOW_MS = 3600_000; // per-minute sampling during the first hour
const MINUTE_STEP_MS = 50_000; // the poll timer fires every 60 s; allow for jitter
const KEEP_MS = 14 * 86400_000; // same as curve_migrations

const qRecent = db.prepare('SELECT mint, last_at FROM mig_path WHERE migrated_at >= ?');
const qGet = db.prepare('SELECT pts FROM mig_path WHERE mint = ?');
const qIns = db.prepare('INSERT INTO mig_path (mint, migrated_at, first_at, first_t, n, n1h, last_at, pts) VALUES (?, ?, ?, ?, 1, ?, ?, ?)');
const qUpd = db.prepare('UPDATE mig_path SET n = ?, n1h = n1h + ?, last_at = ?, pts = ? WHERE mint = ?');

/** Last sample time per mint for migrations still inside the per-minute window (one query per poll). */
function lastSampleMap(now) {
  const m = new Map();
  for (const r of qRecent.all(now - MINUTE_WINDOW_MS)) m.set(r.mint, Number(r.last_at || 0));
  return m;
}

/** True when a migration in its first hour has not been sampled for about a minute. */
function isMinuteDue(r, now, lastMap) {
  if (now - Number(r.migrated_at) >= MINUTE_WINDOW_MS) return false;
  const last = lastMap.get(r.mint) || 0;
  return now - last >= MINUTE_STEP_MS;
}

function recordPoint(r, pair, now) {
  const t = Math.round((now - Number(r.migrated_at)) / 1000);
  const p = [
    t,
    Math.round(Number(pair.marketCap || pair.fdv || 0)),
    Math.round(Number(pair.liquidity?.usd || 0)),
    Number(pair.txns?.m5?.buys || 0),
    Number(pair.txns?.m5?.sells || 0),
    Math.round(Number(pair.volume?.m5 || 0))
  ];
  const inHour = t < MINUTE_WINDOW_MS / 1000 ? 1 : 0;
  const row = qGet.get(r.mint);
  if (!row) {
    qIns.run(r.mint, Number(r.migrated_at), now, t, inHour, now, JSON.stringify([p]));
    return;
  }
  let pts;
  try { pts = JSON.parse(row.pts); } catch { pts = []; }
  if (!Array.isArray(pts)) pts = [];
  pts.push(p);
  qUpd.run(pts.length, inHour, now, JSON.stringify(pts), r.mint);
}

function prunePaths(now) {
  db.prepare('DELETE FROM mig_path WHERE migrated_at < ?').run(now - KEEP_MS);
}

/** Coverage line for the site: valid migrations with a per-minute first hour so far. */
function getPathStats(now = Date.now()) {
  const r = db.prepare(`
    SELECT COUNT(*) AS n, MIN(p.first_at) AS since,
      SUM(CASE WHEN p.migrated_at < ? AND p.first_t <= 180 AND p.n1h >= 40 THEN 1 ELSE 0 END) AS fullHour
    FROM mig_path p JOIN curve_migrations m ON m.mint = p.mint
    WHERE m.invalid IS NULL
  `).get(now - MINUTE_WINDOW_MS);
  return { migrations: Number(r.n || 0), since: r.since || null, fullHour: Number(r.fullHour || 0) };
}

module.exports = { lastSampleMap, isMinuteDue, recordPoint, prunePaths, getPathStats, MINUTE_WINDOW_MS };
