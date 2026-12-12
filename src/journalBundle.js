'use strict';
/**
 * Bundle check for main-radar (mid-cap) Solana signals of pump.fun tokens: who bought in the first slots and
 * how much of it those wallets still hold at the signal. Statistics only: scoring and Telegram are untouched.
 *
 * Why (2026-12-11): only 2 of 56 radar signals in 48h were ever curve calls, so they were never checked early;
 * at ~$200K and <1h of age the bundle is often still inside. A bundle that already sold is no threat, one that
 * still holds 30% is the next dump. Same question for revived (CTO) tokens: is the early cabal really gone?
 *
 * The bonding curve is the PDA ["bonding-curve", mint] of the pump.fun program; its history holds every
 * pre-migration trade (free RPC via earlyTrades.js, shared serial queue).
 */
const crypto = require('node:crypto');
const { db } = require('./db');
const { enqueueEarly, base58ToBytes, bytesToBase58 } = require('./earlyTrades');

const PUMP_PROGRAM = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P';
const WINDOW_MS = 3 * 3600_000;

db.exec(`
  CREATE TABLE IF NOT EXISTS journal_bundle (
    journal_id INTEGER PRIMARY KEY,
    mint TEXT NOT NULL,
    measured_at INTEGER NOT NULL,
    json TEXT
  );
`);

// ed25519: a PDA must NOT be a valid curve point
const P = 2n ** 255n - 19n;
const D = (-121665n * modInv(121666n)) % P;
function modPow(b, e) { let r = 1n; b %= P; if (b < 0n) b += P; while (e > 0n) { if (e & 1n) r = (r * b) % P; b = (b * b) % P; e >>= 1n; } return r; }
function modInv(a) { return modPow(((a % P) + P) % P, P - 2n); }
function isOnCurve(bytes) {
  const b = Buffer.from(bytes);
  b[31] &= 0x7f;
  const y = BigInt('0x' + Buffer.from(b).reverse().toString('hex'));
  if (y >= P) return false;
  const y2 = (y * y) % P;
  const u = (y2 - 1n + P) % P;
  const v = (((D + P) % P) * y2 + 1n) % P;
  const x2 = (u * modInv(v)) % P;
  return x2 === 0n || modPow(x2, (P - 1n) / 2n) === 1n;
}
function findPda(seeds, programId) {
  const prog = base58ToBytes(programId);
  for (let bump = 255; bump >= 0; bump--) {
    const h = crypto.createHash('sha256');
    for (const s of seeds) h.update(s);
    h.update(Buffer.from([bump])).update(prog).update(Buffer.from('ProgramDerivedAddress'));
    const out = h.digest();
    if (!isOnCurve(out)) return bytesToBase58(out);
  }
  return null;
}
function pumpBondingCurve(mint) {
  return findPda([Buffer.from('bonding-curve'), base58ToBytes(mint)], PUMP_PROGRAM);
}

/** Queue every fresh Solana journal signal of a pump.fun token that has no bundle record yet. */
function recordJournalBundles() {
  const now = Date.now();
  const rows = db.prepare(`
    SELECT j.id, j.mint, j.created_at FROM signal_journal j
    LEFT JOIN journal_bundle b ON b.journal_id = j.id
    WHERE COALESCE(j.chain, 'solana') = 'solana' AND j.created_at >= ? AND b.journal_id IS NULL AND j.mint LIKE '%pump'
  `).all(now - WINDOW_MS);
  const ins = db.prepare('INSERT OR REPLACE INTO journal_bundle (journal_id, mint, measured_at, json) VALUES (?, ?, ?, ?)');
  const known = db.prepare('SELECT bonding_curve, creator FROM curve_tokens WHERE mint = ?');
  let queued = 0;
  for (const r of rows) {
    const k = known.get(r.mint);
    const bc = k?.bonding_curve || pumpBondingCurve(r.mint);
    if (!bc) continue;
    enqueueEarly({ mint: r.mint, bonding_curve: bc, creator: k?.creator || null, signal_at: r.created_at, maxPages: 30, holdings: true, key: 'j' + r.id },
      (out) => ins.run(r.id, r.mint, Date.now(), JSON.stringify(out)));
    queued++;
  }
  return { queued };
}

module.exports = { recordJournalBundles, pumpBondingCurve, findPda };
