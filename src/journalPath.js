'use strict';
/**
 * Price path of every open journal call, sampled each fast cycle (~2–3 min) from the shared Dexscreener
 * batch (per-mint cache, so this adds almost no requests). The journal itself only keeps entry/peak/min/
 * current, which cannot tell whether a -60% stop or a 2x target came first; the path can.
 * A sample is stored when MCap moved >=1.5% or 10 min passed; pruned after 14 days.
 */
const { db } = require('./db');
const { getDexTokensBatch } = require('./providers');

db.exec(`
  CREATE TABLE IF NOT EXISTS journal_path (
    journal_id INTEGER NOT NULL,
    ts INTEGER NOT NULL,
    mcap REAL NOT NULL,
    liq REAL,
    PRIMARY KEY (journal_id, ts)
  );
`);

const TRACK_MS = 72 * 3600 * 1000;
const KEEP_MS = 14 * 24 * 3600 * 1000;

async function recordJournalPaths() {
  const now = Date.now();
  const open = db.prepare(`
    SELECT j.id, j.mint, COALESCE(j.chain, 'solana') AS chain,
      (SELECT mcap FROM journal_path p WHERE p.journal_id = j.id ORDER BY ts DESC LIMIT 1) AS last_mcap,
      (SELECT ts FROM journal_path p WHERE p.journal_id = j.id ORDER BY ts DESC LIMIT 1) AS last_ts
    FROM signal_journal j
    WHERE j.created_at >= ? AND j.entry_mcap > 0
  `).all(now - TRACK_MS);
  if (!open.length) return { tracked: 0, samples: 0 };

  const ins = db.prepare('INSERT OR IGNORE INTO journal_path (journal_id, ts, mcap, liq) VALUES (?, ?, ?, ?)');
  let samples = 0;
  for (const chain of ['solana', 'bsc', 'eth']) {
    const list = open.filter((r) => r.chain === chain);
    if (!list.length) continue;
    let pairs;
    try { pairs = await getDexTokensBatch([...new Set(list.map((r) => r.mint))], chain); } catch { continue; }
    for (const r of list) {
      const p = pairs.get(r.mint);
      if (!p) continue; // unknown this round (Dexscreener down / not indexed): no sample rather than a fake 0
      const liq = Number(p.liquidity?.usd || 0);
      const mcap = liq < 1000 ? 0 : Number(p.marketCap || p.fdv || 0);
      const last = Number(r.last_mcap);
      const moved = mcap === 0 ? !(Number(r.last_ts) > 0 && last === 0) : (!(last > 0) || Math.abs(mcap / last - 1) >= 0.015);
      if (moved || now - Number(r.last_ts || 0) >= 10 * 60 * 1000) {
        samples += ins.run(r.id, now, mcap, liq).changes;
      }
    }
  }
  if (Math.random() < 0.02) db.prepare('DELETE FROM journal_path WHERE ts < ?').run(now - KEEP_MS);
  return { tracked: open.length, samples };
}

module.exports = { recordJournalPaths };
