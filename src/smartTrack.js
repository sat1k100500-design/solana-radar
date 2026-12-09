'use strict';
/**
 * Forward track record for promoted smart wallets (Solana).
 *
 * A Helius audit only sees the last few hundred transactions, so a wallet can pass on a lucky week.
 * From the moment a wallet is S/A, every buy we observe becomes a "call": entry price comes from the
 * transaction itself (SOL spent / tokens received), and we follow the token afterwards.
 *   WIN  = reached +50% before falling to -50%
 *   LOSS = fell to -50% (or the pool vanished) first
 *   FLAT = neither within 24h
 * After MIN_RESOLVED calls, a wallet whose win share is below DEMOTE_BELOW is demoted to WATCH and
 * blocked from re-promotion for BLOCK_DAYS, whatever its history audit says.
 */
const { db } = require('./db');
const { getDexTokensBatch } = require('./providers');

const WIN_X = 1.5;
const LOSS_X = 0.5;
const FLAT_AFTER_MS = 24 * 3600 * 1000;
const MAX_DETECT_LAG_MS = 2 * 3600 * 1000; // older buys: we'd have missed the move between buy and detection
const MIN_RESOLVED = 6;
const WINDOW = 15; // judge on the most recent resolved calls
const DEMOTE_BELOW = 0.25;
const CONFIRM_FROM = 0.45;
const BLOCK_DAYS = 7;

db.exec(`
  CREATE TABLE IF NOT EXISTS smart_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    wallet TEXT NOT NULL,
    mint TEXT NOT NULL,
    tier TEXT,
    ts INTEGER NOT NULL,
    sol_spent REAL,
    tokens REAL,
    entry_price_sol REAL,
    entry_mcap REAL,
    peak_mcap REAL,
    min_mcap REAL,
    cur_mcap REAL,
    outcome TEXT NOT NULL DEFAULT 'OPEN',
    resolved_at INTEGER,
    updated_at INTEGER,
    UNIQUE(wallet, mint)
  );
  CREATE INDEX IF NOT EXISTS idx_smart_calls_open ON smart_calls(outcome, ts);
  CREATE INDEX IF NOT EXISTS idx_smart_calls_wallet ON smart_calls(wallet, resolved_at);
`);
for (const col of ['fwd_wins INTEGER', 'fwd_losses INTEGER', 'fwd_flats INTEGER', 'fwd_status TEXT', 'fwd_block_until INTEGER']) {
  try { db.exec(`ALTER TABLE wallets ADD COLUMN ${col}`); } catch { /* exists */ }
}

const insertCall = db.prepare(`
  INSERT OR IGNORE INTO smart_calls (wallet, mint, tier, ts, sol_spent, tokens, entry_price_sol, updated_at)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?)
`);

/** Called for every S/A buy seen in a wallet's own transactions. First buy per wallet+mint only. */
function recordSmartCall({ wallet, tier, mint, ts, solSpent, tokens }) {
  if (!wallet || !mint || !(solSpent > 0) || !(tokens > 0)) return false;
  if (!['S', 'A'].includes(tier)) return false;
  if (Date.now() - ts > MAX_DETECT_LAG_MS) return false;
  return insertCall.run(wallet, mint, tier, ts, solSpent, tokens, solSpent / tokens, Date.now()).changes > 0;
}

/** Follow open calls on Dexscreener, resolve them, then re-evaluate wallets. Cheap: batched 30/request. */
async function updateSmartCalls() {
  const now = Date.now();
  const open = db.prepare("SELECT * FROM smart_calls WHERE outcome = 'OPEN' ORDER BY ts DESC LIMIT 240").all();
  let resolved = 0;
  if (open.length) {
    let pairs = new Map();
    try { pairs = await getDexTokensBatch([...new Set(open.map((c) => c.mint))], 'solana'); } catch { return { open: open.length, resolved: 0, error: 'dex' }; }
    const upd = db.prepare(`
      UPDATE smart_calls SET entry_mcap = ?, peak_mcap = ?, min_mcap = ?, cur_mcap = ?, outcome = ?, resolved_at = ?, updated_at = ?
      WHERE id = ?
    `);
    for (const c of open) {
      const p = pairs.get(c.mint);
      const age = now - c.ts;
      let entry = Number(c.entry_mcap || 0);
      let cur = 0;
      if (p) {
        const mcap = Number(p.marketCap || p.fdv || 0);
        const priceNative = Number(p.priceNative || 0);
        const liq = Number(p.liquidity?.usd || 0);
        if (!(entry > 0) && mcap > 0 && priceNative > 0) {
          entry = mcap * (Number(c.entry_price_sol) / priceNative);
          // garbage parse (wrong decimals / multi-hop route): drop the call instead of scoring the wallet on it
          if (!(entry > 0) || entry / mcap > 20 || entry / mcap < 0.02) {
            db.prepare('DELETE FROM smart_calls WHERE id = ?').run(c.id);
            continue;
          }
        }
        cur = liq < 1000 ? 0 : mcap;
      }
      if (!(entry > 0)) {
        if (age > 3600 * 1000) { db.prepare('DELETE FROM smart_calls WHERE id = ?').run(c.id); }
        continue;
      }
      const peak = Math.max(Number(c.peak_mcap || entry), cur);
      const min = Math.min(Number(c.min_mcap || entry), cur || Number(c.min_mcap || entry));
      let outcome = 'OPEN';
      if (p && cur === 0) outcome = 'LOSS'; // pool drained
      else if (!p && age > 30 * 60 * 1000) outcome = 'LOSS'; // pair disappeared
      else if (peak / entry >= WIN_X) outcome = 'WIN';
      else if (cur > 0 && cur / entry <= LOSS_X) outcome = 'LOSS';
      else if (age > FLAT_AFTER_MS) outcome = 'FLAT';
      if (outcome !== 'OPEN') resolved++;
      upd.run(entry, peak, min, cur || Number(c.cur_mcap || 0), outcome, outcome === 'OPEN' ? null : now, now, c.id);
    }
  }
  const evalRes = evaluateWallets();
  return { open: open.length, resolved, ...evalRes };
}

function evaluateWallets() {
  const now = Date.now();
  const wallets = db.prepare(`
    SELECT DISTINCT c.wallet AS address, w.tier, w.role, w.is_manual
    FROM smart_calls c JOIN wallets w ON w.address = c.wallet
    WHERE c.outcome != 'OPEN'
  `).all();
  const recent = db.prepare(`
    SELECT outcome FROM smart_calls WHERE wallet = ? AND outcome != 'OPEN' ORDER BY resolved_at DESC LIMIT ${WINDOW}
  `);
  const setStats = db.prepare('UPDATE wallets SET fwd_wins = ?, fwd_losses = ?, fwd_flats = ?, fwd_status = ? WHERE address = ?');
  const demote = db.prepare(`
    UPDATE wallets SET tier = 'WATCH', role = ?, fwd_block_until = ? WHERE address = ? AND is_manual = 0
  `);
  let demoted = 0;
  let confirmed = 0;
  for (const w of wallets) {
    const rows = recent.all(w.address);
    const wins = rows.filter((r) => r.outcome === 'WIN').length;
    const losses = rows.filter((r) => r.outcome === 'LOSS').length;
    const flats = rows.filter((r) => r.outcome === 'FLAT').length;
    const n = rows.length;
    let status = n >= MIN_RESOLVED ? 'tracking' : 'new';
    if (n >= MIN_RESOLVED && wins / n >= CONFIRM_FROM) { status = 'confirmed'; confirmed++; }
    if (n >= MIN_RESOLVED && wins / n < DEMOTE_BELOW) {
      status = 'failed';
      if (['S', 'A'].includes(w.tier) && !w.is_manual) {
        demote.run(`Не подтвердился (${wins}/${n})`, now + BLOCK_DAYS * 86400 * 1000, w.address);
        demoted++;
      }
    }
    setStats.run(wins, losses, flats, status, w.address);
  }
  // A daily history re-audit must not undo a forward-record demotion while the block lasts
  const reblocked = db.prepare(`
    UPDATE wallets SET tier = 'WATCH'
    WHERE fwd_block_until > ? AND tier IN ('S', 'A') AND is_manual = 0
  `).run(now).changes;
  return { demoted, confirmed, reblocked };
}

module.exports = { recordSmartCall, updateSmartCalls, evaluateWallets };
