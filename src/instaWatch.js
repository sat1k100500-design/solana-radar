'use strict';
/**
 * Instant migrations: pump.fun tokens whose whole bonding curve is bought within a minute of creation
 * (usually one wallet buys ~79% of supply in the creation block, the token graduates in the same second).
 * The curve tab never sees them (they are never "on the curve"), but in 2 days of data 33% of them did ≥3x from
 * the migration price (vs 8–15% of normal graduations) and 7% did ≥10x, while 94% ended dead. Statistics only.
 *
 * Question to answer (2026-12-12): does the price run before the curve buyer dumps, i.e. is there a 2–4x window
 * after migration, and how does it line up with the moment that wallet sells?
 *
 * Everything is read straight from chain over free RPC, no Dexscreener: the PumpSwap pool is a PDA of the mint,
 * its two vaults give the price, and the curve buyers' token accounts give what they still hold.
 * Polled every 10 s for the first 10 min, 20 s until 30 min, 1 min until 2 h, 5 min until 6 h.
 */
const { db, addLog } = require('./db');
const { rpc, curveSignatures, walletInfo, tradesFromLogs, base58ToBytes, bytesToBase58 } = require('./earlyTrades');
const { findPda, pumpBondingCurve } = require('./journalBundle');
const { parseCreateLogs } = require('./pumpCreateFeed');

const PUMP_PROGRAM = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P';
const AMM_PROGRAM = 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA';
const WSOL = 'So11111111111111111111111111111111111111112';
const MAINNET = 'https://api.mainnet-beta.solana.com'; // getMultipleAccounts: 100 accounts per call (PublicNode allows 10)
const INSTA_MAX_SEC = 60;
const TRACK_MS = 6 * 3600_000;
const SUPPLY_RAW = 1e15;
const MIG_MCAP_SOL = 115 ** 2 / (30 * 1.073); // curve-completion MCap in SOL (~411), same base as curve_migrations
const BUYER_MIN_PCT = 2;
const MAX_BUYERS = 5;

db.exec(`
  CREATE TABLE IF NOT EXISTS insta_tokens (
    mint TEXT PRIMARY KEY, symbol TEXT, name TEXT, creator TEXT, created_at INTEGER, migrated_at INTEGER, ttm_sec REAL, src TEXT,
    pool TEXT, base_vault TEXT, quote_vault TEXT, setup_at INTEGER, setup_err TEXT, sol_usd REAL,
    buyers_json TEXT, buyer_bought_pct REAL, buyer_hold_pct REAL, dev_hold_pct REAL,
    buyer_half_at INTEGER, buyer_half_mcap_sol REAL, buyer_out_at INTEGER, buyer_out_mcap_sol REAL,
    first_mcap_sol REAL, first_at INTEGER, cur_mcap_sol REAL, cur_quote_sol REAL,
    peak_mcap_sol REAL, peak_at INTEGER, min_after_peak_sol REAL,
    last_checked INTEGER, done INTEGER DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_insta_mig ON insta_tokens(migrated_at);
  CREATE TABLE IF NOT EXISTS insta_path (
    mint TEXT NOT NULL, ts INTEGER NOT NULL, mcap_sol REAL, quote_sol REAL, buyer_pct REAL, dev_pct REAL,
    PRIMARY KEY (mint, ts)
  ) WITHOUT ROWID;
`);
// Some launches mint 2B instead of 1B (an agent wallet gets the extra billion and dumps it into the pool within seconds):
// MCap and holder % use the real supply, and such tokens are kept out of the stats
try { db.exec('ALTER TABLE insta_tokens ADD COLUMN supply_raw REAL'); } catch { /* exists */ }
// A real graduation opens with ~20.7% of supply in the pool. Under 5% at our first look (seconds after migration) means
// a painted MCap: the dev holds ~99% and a few thousand SOL sit against a sliver of tokens. Same idea as curve_migrations.invalid.
try { db.exec('ALTER TABLE insta_tokens ADD COLUMN invalid TEXT'); } catch { /* exists */ }
const PAINTED_POOL_SHARE = 0.05;
const isBigSupply = (r) => Number(r.supply_raw || SUPPLY_RAW) > SUPPLY_RAW * 1.01;

function poolOf(mint) {
  const authority = findPda([Buffer.from('pool-authority'), base58ToBytes(mint)], PUMP_PROGRAM);
  return findPda([Buffer.from('pool'), Buffer.alloc(2), base58ToBytes(authority), base58ToBytes(mint), base58ToBytes(WSOL)], AMM_PROGRAM);
}

/** The PumpSwap pool created by the curve's Migrate/MigrateV2 tx: { pool, data } or null. */
async function poolFromMigrationTx(mint, bondingCurve) {
  const sigs = await rpc('getSignaturesForAddress', [bondingCurve, { limit: 50, commitment: 'confirmed' }]);
  const mintBytes = base58ToBytes(mint);
  for (const s of (sigs || []).filter((x) => !x.err).slice(0, 6)) {
    const tx = await rpc('getTransaction', [s.signature, { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' }]);
    if (!(tx?.meta?.logMessages || []).some((l) => /Instruction: Migrate/.test(l))) continue;
    const keys = [...(tx.transaction?.message?.accountKeys || []), ...(tx.meta?.loadedAddresses?.writable || []), ...(tx.meta?.loadedAddresses?.readonly || [])];
    for (let i = 0; i < keys.length; i += 10) { // PublicNode allows 10 accounts per call
      const chunk = keys.slice(i, i + 10);
      const res = await rpc('getMultipleAccounts', [chunk, { encoding: 'base64', dataSlice: { offset: 0, length: 203 }, commitment: 'confirmed' }]);
      for (const [k, a] of (res?.value || []).entries()) {
        if (a?.owner !== AMM_PROGRAM) continue;
        const b = Buffer.from(a.data[0], 'base64');
        if (b.length >= 203 && b.subarray(43, 75).equals(mintBytes)) return { pool: chunk[k], data: b };
      }
    }
    return null;
  }
  return null;
}

function solUsdNow() {
  const r = db.prepare('SELECT base_mcap FROM curve_migrations WHERE base_mcap > 0 ORDER BY migrated_at DESC LIMIT 1').get();
  return r ? Number(r.base_mcap) / MIG_MCAP_SOL : 0;
}

const pending = new Set();

/**
 * Called for every graduation (curveWatch.recordMigration). curveRow = our curve_tokens row if the launch was in the
 * feed; otherwise the launch time is read from the bonding curve's own history.
 */
function onMigration(mint, migratedAt, curveRow) {
  if (pending.has(mint) || db.prepare('SELECT 1 FROM insta_tokens WHERE mint = ?').get(mint)) return;
  if (curveRow?.created_at) {
    const ttm = (migratedAt - curveRow.created_at) / 1000;
    if (ttm > INSTA_MAX_SEC) return;
    pending.add(mint);
    setup(mint, migratedAt, curveRow, ttm, 'feed').finally(() => pending.delete(mint));
    return;
  }
  pending.add(mint);
  (async () => {
    const bc = pumpBondingCurve(mint);
    const sigs = await rpc('getSignaturesForAddress', [bc, { limit: 1000, commitment: 'confirmed' }]);
    if (!Array.isArray(sigs) || !sigs.length || sigs.length >= 1000) return;
    const first = sigs[sigs.length - 1];
    if (!first.blockTime) return;
    const ttm = migratedAt / 1000 - first.blockTime;
    if (ttm > INSTA_MAX_SEC + 15) return; // event arrival lags the block by a few seconds
    await setup(mint, migratedAt, { bonding_curve: bc, created_at: first.blockTime * 1000 }, Math.max(0, ttm), 'chain');
  })().catch(() => {}).finally(() => pending.delete(mint));
}

async function setup(mint, migratedAt, c, ttm, src) {
  const pool = poolOf(mint);
  db.prepare(`INSERT OR IGNORE INTO insta_tokens (mint, symbol, name, creator, created_at, migrated_at, ttm_sec, src, pool, sol_usd)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
    .run(mint, c.symbol || '', c.name || '', c.creator || '', c.created_at, migratedAt, Number(ttm.toFixed(2)), src, pool, solUsdNow() || null);
  try {
    // 1. Pool vaults first, so the price is tracked from the first seconds
    // The migrate event (PumpPortal) often arrives before the RPC node sees the block: retry for ~1.5 min
    // MigrateV2 (CreateV2 tokens) uses another pool creator, so the derived address can miss: then the pool is taken
    // from the migration tx itself (the AMM-owned account whose base mint is ours).
    let d = null;
    for (let attempt = 0; attempt < 12 && !d; attempt++) {
      if (attempt) await new Promise((r) => setTimeout(r, 4000 + attempt * 1000));
      let acc = null;
      try { acc = await rpc('getAccountInfo', [pool, { encoding: 'base64', commitment: 'confirmed' }]); } catch { /* retry */ }
      const b = acc?.value?.data?.[0] ? Buffer.from(acc.value.data[0], 'base64') : null;
      if (b && b.length >= 203 && acc.value.owner === AMM_PROGRAM) { d = b; break; }
      if (attempt >= 1) {
        try {
          const found = await poolFromMigrationTx(mint, c.bonding_curve || pumpBondingCurve(mint));
          if (found) { d = found.data; db.prepare('UPDATE insta_tokens SET pool = ? WHERE mint = ?').run(found.pool, mint); }
        } catch { /* retry */ }
      }
    }
    if (!d) throw new Error('пул не найден');
    let supplyRaw = SUPPLY_RAW;
    try { supplyRaw = Number((await rpc('getTokenSupply', [mint, { commitment: 'confirmed' }]))?.value?.amount) || SUPPLY_RAW; } catch { /* assume 1B */ }
    db.prepare('UPDATE insta_tokens SET supply_raw = ? WHERE mint = ?').run(supplyRaw, mint);
    const baseVault = bytesToBase58(d.subarray(139, 171));
    const quoteVault = bytesToBase58(d.subarray(171, 203));
    db.prepare('UPDATE insta_tokens SET base_vault = ?, quote_vault = ? WHERE mint = ?').run(baseVault, quoteVault, mint);
    tick().catch(() => {});

    // 2. Who bought the curve (few txs: create, the big buy, the migration + failed snipes)
    const bc = c.bonding_curve || pumpBondingCurve(mint);
    const sigs = (await curveSignatures(bc, 2)) || [];
    const ok = sigs.filter((s) => !s.err).slice(0, 25);
    const mintBytes = base58ToBytes(mint);
    let creator = c.creator || '';
    const byUser = new Map();
    for (const [i, s] of ok.entries()) {
      try {
        const tx = await rpc('getTransaction', [s.signature, { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' }]);
        if (i === 0 && !creator) creator = parseCreateLogs(tx?.meta?.logMessages)?.creator || '';
        for (const t of tradesFromLogs(tx?.meta?.logMessages, mintBytes)) {
          if (t.isBuy) byUser.set(t.user, (byUser.get(t.user) || 0) + t.tok);
        }
      } catch { /* skip one tx */ }
    }
    // Shares are of the launch supply (1B, or more for 2B launches): a dev who burns what it bought must not show 170%
    const pct = (raw) => Number((100 * raw / Math.max(supplyRaw, SUPPLY_RAW)).toFixed(2));
    // The curve buyer is often the dev itself (create + buy of ~79% in one tx), so the creator counts as a buyer too
    // (big: true); the dev's holding is tracked in any case.
    const buyers = [...byUser.entries()].filter(([, tok]) => pct(tok) >= BUYER_MIN_PCT)
      .sort((a, b) => b[1] - a[1]).slice(0, MAX_BUYERS);
    if (creator && !buyers.some(([u]) => u === creator)) buyers.push([creator, byUser.get(creator) || 0]);
    const list = [];
    for (const [w, tok] of buyers) {
      const e = { w, pct: pct(tok), acc: [], big: pct(tok) >= BUYER_MIN_PCT || undefined, dev: w === creator || undefined };
      try {
        const r = await rpc('getTokenAccountsByOwner', [w, { mint }, { encoding: 'base64', commitment: 'confirmed' }]);
        e.acc = (r?.value || []).map((v) => v.pubkey);
      } catch { /* none found */ }
      if (e.big) { try { Object.assign(e, await walletInfo(w, c.created_at)); } catch { /* skip */ } }
      list.push(e);
    }
    const boughtPct = Number(list.filter((e) => e.big).reduce((s, e) => s + e.pct, 0).toFixed(2));
    db.prepare('UPDATE insta_tokens SET creator = ?, buyers_json = ?, buyer_bought_pct = ?, setup_at = ? WHERE mint = ?')
      .run(creator, JSON.stringify(list), boughtPct, Date.now(), mint);
    const top = list.find((e) => e.big);
    addLog('curve', `Мгновенная миграция: ${mint.slice(0, 6)}… кривая выкуплена за ${ttm.toFixed(0)} с${top ? `, ${top.dev ? 'сам дев' : 'покупатель'} ${top.pct}% (${top.capped ? '50+' : top.txs} tx)` : ''}, слежу 6ч`);
  } catch (e) {
    db.prepare('UPDATE insta_tokens SET setup_err = ?, setup_at = ? WHERE mint = ?').run(String(e?.message || e).slice(0, 120), Date.now(), mint);
  }
}

const pathLast = new Map();
let busy = false;
let prunedAt = 0;
async function tick() {
  if (busy) return;
  busy = true;
  const now = Date.now();
  try {
    if (now - prunedAt > 3600_000) {
      prunedAt = now;
      db.prepare('DELETE FROM insta_path WHERE ts < ?').run(now - 30 * 86400_000);
      db.prepare('DELETE FROM insta_tokens WHERE migrated_at < ?').run(now - 30 * 86400_000);
    }
    const rows = db.prepare('SELECT * FROM insta_tokens WHERE done = 0 AND base_vault IS NOT NULL').all();
    const due = [];
    for (const r of rows) {
      const age = now - r.migrated_at;
      if (age > TRACK_MS) { db.prepare('UPDATE insta_tokens SET done = 1 WHERE mint = ?').run(r.mint); continue; }
      const every = age < 600_000 ? 10_000 : age < 1800_000 ? 20_000 : age < 7200_000 ? 60_000 : 300_000;
      if (now - Number(r.last_checked || 0) >= every - 1500) due.push(r);
    }
    if (!due.length) return;
    // Flatten: [baseVault, quoteVault, ...buyer token accounts, ...dev token accounts] per token
    const keys = [];
    const plan = due.map((r) => {
      const list = JSON.parse(r.buyers_json || '[]');
      const buyerAcc = list.filter((e) => e.big).flatMap((e) => e.acc || []);
      const devAcc = list.filter((e) => e.dev).flatMap((e) => e.acc || []);
      const start = keys.length;
      keys.push(r.base_vault, r.quote_vault, ...buyerAcc, ...devAcc);
      return { r, start, nBuyer: buyerAcc.length, nDev: devAcc.length, hasBuyers: list.some((e) => e.big) };
    });
    const amounts = new Array(keys.length).fill(null);
    for (let i = 0; i < keys.length; i += 100) {
      const chunk = keys.slice(i, i + 100);
      const res = await fetch(MAINNET, {
        method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(8000),
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getMultipleAccounts',
          params: [chunk, { encoding: 'base64', dataSlice: { offset: 64, length: 8 }, commitment: 'confirmed' }] })
      });
      const vals = (await res.json())?.result?.value;
      if (!Array.isArray(vals)) return;
      vals.forEach((a, k) => {
        const b = a?.data?.[0] ? Buffer.from(a.data[0], 'base64') : null;
        amounts[i + k] = b && b.length >= 8 ? Number(b.readBigUInt64LE(0)) : 0; // closed account = sold / emptied
      });
    }
    const upd = db.prepare(`UPDATE insta_tokens SET last_checked = ?, cur_mcap_sol = ?, cur_quote_sol = ?, first_mcap_sol = COALESCE(first_mcap_sol, ?),
      first_at = COALESCE(first_at, ?), peak_mcap_sol = ?, peak_at = ?, min_after_peak_sol = ?, buyer_hold_pct = ?, dev_hold_pct = ?,
      buyer_half_at = ?, buyer_half_mcap_sol = ?, buyer_out_at = ?, buyer_out_mcap_sol = ?, done = ? WHERE mint = ?`);
    const ins = db.prepare('INSERT OR IGNORE INTO insta_path (mint, ts, mcap_sol, quote_sol, buyer_pct, dev_pct) VALUES (?, ?, ?, ?, ?, ?)');
    for (const { r, start, nBuyer, nDev, hasBuyers } of plan) {
      const base = amounts[start];
      const quote = amounts[start + 1];
      if (!(base > 0)) continue;
      const supply = Number(r.supply_raw || SUPPLY_RAW);
      const mcap = (quote / 1e9) / (base / 1e6) * (supply / 1e6);
      const quoteSol = quote / 1e9;
      const sum = (from, n) => amounts.slice(from, from + n).reduce((s, v) => s + (v || 0), 0);
      const buyerPct = hasBuyers ? Number((100 * sum(start + 2, nBuyer) / Math.max(supply, SUPPLY_RAW)).toFixed(2)) : null;
      const devPct = nDev ? Number((100 * sum(start + 2 + nBuyer, nDev) / Math.max(supply, SUPPLY_RAW)).toFixed(2)) : null;
      const newPeak = mcap > Number(r.peak_mcap_sol || 0);
      const peak = newPeak ? mcap : Number(r.peak_mcap_sol);
      const minAfter = newPeak ? mcap : Math.min(Number(r.min_after_peak_sol || mcap), mcap);
      const bought = Number(r.buyer_bought_pct || 0);
      let halfAt = r.buyer_half_at, halfMcap = r.buyer_half_mcap_sol, outAt = r.buyer_out_at, outMcap = r.buyer_out_mcap_sol;
      if (buyerPct != null && bought > 0) {
        if (!halfAt && buyerPct <= bought * 0.5) { halfAt = now; halfMcap = mcap; }
        if (!outAt && buyerPct <= bought * 0.05) { outAt = now; outMcap = mcap; }
      }
      // Drained pool after the first half hour: nothing left to measure
      let done = now - r.migrated_at > 1800_000 && quoteSol < 0.5 ? 1 : 0;
      if (r.first_mcap_sol == null && (base / supply < PAINTED_POOL_SHARE || mcap > MIG_MCAP_SOL * 12 || quoteSol > 1500)) {
        const why = base / supply < PAINTED_POOL_SHARE
          ? `капа нарисована: в пуле ${(100 * base / supply).toFixed(1)}% токенов`
          : `капа нарисована: ${Math.round(mcap)} SOL (пул ${Math.round(quoteSol)} SOL)`;
        db.prepare('UPDATE insta_tokens SET invalid = ? WHERE mint = ?').run(why, r.mint);
        done = 1;
      }
      upd.run(now, mcap, quoteSol, mcap, now, peak, newPeak ? now : r.peak_at, minAfter, buyerPct, devPct,
        halfAt ?? null, halfMcap ?? null, outAt ?? null, outMcap ?? null, done, r.mint);
      const last = pathLast.get(r.mint);
      if (!last || now - last.ts >= 60_000 || Math.abs(mcap / last.mcap - 1) >= 0.01 || buyerPct !== last.buyerPct || devPct !== last.devPct) {
        ins.run(r.mint, now, Number(mcap.toFixed(3)), Number(quoteSol.toFixed(3)), buyerPct, devPct);
        pathLast.set(r.mint, { ts: now, mcap, buyerPct, devPct });
      }
    }
  } finally {
    busy = false;
  }
}

/** Site block: recent instant migrations + stats over finished ones (X from the first on-chain price we saw). */
function getInstaSnapshot(now = Date.now()) {
  const symbolOf = db.prepare('SELECT symbol, name, invalid FROM curve_migrations WHERE mint = ?');
  const solUsd = solUsdNow();
  const view = (r) => {
    const first = Number(r.first_mcap_sol || 0);
    const usd = Number(r.sol_usd || solUsd || 0);
    const x = (v) => (first > 0 && v ? Number((v / first).toFixed(2)) : null);
    const min = (t) => (t ? Math.round((t - r.migrated_at) / 60000) : null);
    const m = symbolOf.get(r.mint);
    const buyers = JSON.parse(r.buyers_json || '[]').filter((e) => e.big);
    return {
      mint: r.mint, symbol: r.symbol || m?.symbol || '', name: r.name || m?.name || '', migratedAt: r.migrated_at, ttmSec: r.ttm_sec,
      firstMcap: first * usd, peakMcap: Number(r.peak_mcap_sol || 0) * usd, curMcap: Number(r.cur_mcap_sol || 0) * usd,
      peakX: x(r.peak_mcap_sol), peakMin: min(r.peak_at), curX: x(r.cur_mcap_sol),
      boughtPct: r.buyer_bought_pct, holdPct: r.buyer_hold_pct, devHoldPct: r.dev_hold_pct,
      buyerIsDev: buyers[0]?.dev === true, buyerTxs: buyers[0] ? (buyers[0].capped ? '50+' : buyers[0].txs) : null, buyerAgeMin: buyers[0] && !buyers[0].capped ? (buyers[0].ageMin ?? null) : null,
      halfMin: min(r.buyer_half_at), halfX: x(r.buyer_half_mcap_sol), outMin: min(r.buyer_out_at), outX: x(r.buyer_out_mcap_sol),
      done: r.done === 1, err: r.setup_err || null,
      invalid: r.invalid || m?.invalid || (first > MIG_MCAP_SOL * 12 || Number(r.cur_quote_sol || 0) > 1500 ? 'капа нарисована' : null), // rows from before the pool-share check
      bigSupply: isBigSupply(r), supplyB: Number((Number(r.supply_raw || SUPPLY_RAW) / 1e15).toFixed(2))
    };
  };
  const list = db.prepare('SELECT * FROM insta_tokens WHERE migrated_at >= ? ORDER BY migrated_at DESC LIMIT 40').all(now - 24 * 3600_000).map(view);
  const finAll = db.prepare('SELECT * FROM insta_tokens WHERE done = 1 AND first_mcap_sol > 0').all().map(view);
  const fin = finAll.filter((t) => !t.bigSupply && !t.invalid);
  const n = fin.length;
  const pct = (f) => (n ? Math.round((fin.filter(f).length / n) * 100) : 0);
  const med = (a) => { const s = a.filter((v) => v != null).sort((p, q) => p - q); return s.length ? s[Math.floor(s.length / 2)] : null; };
  return {
    stats: {
      tracked: db.prepare('SELECT COUNT(*) AS c FROM insta_tokens').get().c, finished: n, excluded: finAll.length - n,
      pct2x: pct((t) => t.peakX >= 2), pct3x: pct((t) => t.peakX >= 3), pct4x: pct((t) => t.peakX >= 4),
      medPeakX: med(fin.map((t) => t.peakX)), medPeakMin: med(fin.map((t) => t.peakMin)),
      pctPeakBeforeBuyerOut: pct((t) => t.outMin != null && t.peakMin != null && t.peakMin <= t.outMin),
      medHalfX: med(fin.map((t) => t.halfX)), medHalfMin: med(fin.map((t) => t.halfMin))
    },
    list
  };
}

let timer = null;
function startInstaWatch() {
  if (timer) return;
  try {
    db.prepare(`UPDATE insta_tokens SET invalid = 'капа нарисована', done = 1 WHERE invalid IS NULL AND (first_mcap_sol > ? OR cur_quote_sol > 1500)`).run(MIG_MCAP_SOL * 12);
  } catch { /* ignore */ }
  timer = setInterval(() => { tick().catch(() => {}); }, 5000);
}
function stopInstaWatch() { if (timer) clearInterval(timer); timer = null; }

module.exports = { onMigration, startInstaWatch, stopInstaWatch, getInstaSnapshot, poolOf, tick };
