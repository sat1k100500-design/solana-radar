'use strict';

/**
 * Who bought a curve call in its first seconds, read straight from chain right after the call.
 *
 * Why (2026-12-11): at the call moment rugs and runners look identical in every Dexscreener aggregate (buys,
 * volume, B/S, $31 average trade, top-10). What gives a rug away is wallet-level: a dev bundle in the creation
 * slot, fresh wallets, buyers funded by one wallet or by the creator. This records those features for every
 * call so the 12-14..16 study can compare rugs vs runners.
 *
 * Free RPC only (mainnet-beta + PublicNode, round-robin, throttled), ~20–60 requests per call, serial queue.
 */

const { parseCreateLogs } = require('./pumpCreateFeed');
const { KNOWN_CEX_WALLETS } = require('./config');

const RPC_FULL = 'https://api.mainnet-beta.solana.com';
const RPCS = [RPC_FULL, 'https://solana-rpc.publicnode.com'];
const SPACING_MS = 140;
const B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
const SUPPLY_RAW = 1e15; // 1B tokens, 6 decimals
const MAX_SIG_PAGES = 40; // busy curves pass 10k signatures (incl. failed snipes) within minutes; 10 pages truncated 48% of calls
const PARSE_TXS = 40;
const WALLETS = 8;

let rr = 0;
let lastAt = 0;
async function rpc(method, params, forceUrl = null) {
  let err;
  for (let attempt = 0; attempt < 4; attempt++) {
    const wait = lastAt + SPACING_MS - Date.now();
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
    lastAt = Date.now();
    const url = forceUrl || RPCS[rr++ % RPCS.length];
    try {
      const res = await fetch(url, {
        method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(12_000),
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params })
      });
      if (res.status === 429) throw new Error('429');
      const j = await res.json();
      if (j.error) throw new Error(j.error.message || 'rpc error');
      return j.result;
    } catch (e) { err = e; await new Promise((r) => setTimeout(r, 400 * (attempt + 1))); }
  }
  throw err;
}

function base58ToBytes(s) {
  let n = 0n;
  for (const ch of s) n = n * 58n + BigInt(B58.indexOf(ch));
  let hex = n.toString(16);
  if (hex.length % 2) hex = '0' + hex;
  const body = Buffer.from(hex === '00' ? '' : hex, 'hex');
  let zeros = 0;
  for (const ch of s) { if (ch === '1') zeros++; else break; }
  return Buffer.concat([Buffer.alloc(zeros), body]);
}
function bytesToBase58(buf) {
  let n = BigInt('0x' + (Buffer.from(buf).toString('hex') || '0'));
  let s = '';
  while (n > 0n) { s = B58[Number(n % 58n)] + s; n /= 58n; }
  for (const b of buf) { if (b === 0) s = '1' + s; else break; }
  return s;
}

/** TradeEvent: disc(8) mint(32) sol_amount u64 token_amount u64 is_buy u8 user(32) ... */
function tradesFromLogs(logs, mintBytes) {
  const out = [];
  for (const l of logs || []) {
    if (!l.startsWith('Program data: ')) continue;
    const d = Buffer.from(l.slice(14), 'base64');
    if (d.length < 89 || !d.subarray(8, 40).equals(mintBytes)) continue;
    out.push({
      sol: Number(d.readBigUInt64LE(40)) / 1e9,
      tok: Number(d.readBigUInt64LE(48)),
      isBuy: d[56] === 1,
      user: bytesToBase58(d.subarray(57, 89))
    });
  }
  return out;
}

/** All signatures touching the bonding curve, oldest first (null if creation is out of reach). */
async function curveSignatures(bondingCurve, maxPages = MAX_SIG_PAGES) {
  const all = [];
  let before;
  for (let p = 0; p < maxPages; p++) {
    const page = await rpc('getSignaturesForAddress', [bondingCurve, { limit: 1000, before, commitment: 'confirmed' }]);
    all.push(...page);
    if (page.length < 1000) return all.reverse();
    before = page[page.length - 1].signature;
  }
  return null;
}

async function walletInfo(wallet, atMs) {
  const sigs = await rpc('getSignaturesForAddress', [wallet, { limit: 50, commitment: 'confirmed' }]);
  const info = { txs: sigs.length, capped: sigs.length >= 50 };
  if (!sigs.length) return info;
  const oldest = sigs[sigs.length - 1];
  if (oldest.blockTime) info.ageMin = Math.round((atMs / 1000 - oldest.blockTime) / 60);
  if (info.capped) return info;
  // History fits in one page → its oldest tx is (usually) the first funding: who sent the SOL
  try {
    const txParams = [oldest.signature, { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' }];
    let tx = await rpc('getTransaction', txParams);
    if (!tx) tx = await rpc('getTransaction', txParams, RPC_FULL);
    const keys = [...(tx?.transaction?.message?.accountKeys || []), ...(tx?.meta?.loadedAddresses?.writable || []), ...(tx?.meta?.loadedAddresses?.readonly || [])];
    const pre = tx?.meta?.preBalances || [];
    const post = tx?.meta?.postBalances || [];
    let best = null;
    let receivers = 0;
    keys.forEach((k, i) => {
      const delta = (post[i] ?? 0) - (pre[i] ?? 0);
      if (delta > 10_000_000) receivers++;
      if (k === wallet) return;
      if (delta < 0 && (!best || delta < best.delta)) best = { k, delta };
    });
    if (best) {
      if (KNOWN_CEX_WALLETS[best.k]) {
        info.cex = KNOWN_CEX_WALLETS[best.k];
      } else if (keys.length > 15 && receivers > 5) {
        // Multi-recipient SOL disbursement in one tx = exchange hot-wallet batch payout, not a private team funder
        info.cex = 'BatchCEX';
      } else {
        info.funder = best.k;
      }
    }
  } catch { /* no funder */ }
  return info;
}

/**
 * @param row  mint, bonding_curve, signal_at; creator (read from the create tx when missing); maxPages;
 *             holdings: true → also what the early wallets still hold now (journal / mid-cap signals)
 */
async function collectEarly({ mint, bonding_curve: bondingCurve, creator: creatorIn, signal_at: signalAt, maxPages, holdings, skipWallets }) {
  const t0 = Date.now();
  let creator = creatorIn;
  const sigs = await curveSignatures(bondingCurve, maxPages);
  if (!sigs) return { v: 1, truncated: true };
  const ok = sigs.filter((s) => !s.err);
  if (!ok.length) return { v: 1, empty: true };
  const createSlot = ok[0].slot;
  const createTime = ok[0].blockTime || 0;
  const toSignal = ok.filter((s) => !s.blockTime || s.blockTime * 1000 <= signalAt);
  const res = {
    v: 1,
    txToSignal: toSignal.length,
    failedToSignal: sigs.filter((s) => s.err && (!s.blockTime || s.blockTime * 1000 <= signalAt)).length,
    txSlot0: ok.filter((s) => s.slot === createSlot).length - 1,
    txSlots0to2: ok.filter((s) => s.slot <= createSlot + 2).length - 1,
    tx10s: createTime ? ok.filter((s) => s.blockTime && s.blockTime - createTime <= 10).length - 1 : null
  };

  // Parse the first trades
  const mintBytes = base58ToBytes(mint);
  const trades = [];
  for (const [i, s] of ok.slice(0, PARSE_TXS).entries()) {
    try {
      const tx = await rpc('getTransaction', [s.signature, { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' }]);
      if (i === 0 && !creator) creator = parseCreateLogs(tx?.meta?.logMessages)?.creator || null;
      for (const t of tradesFromLogs(tx?.meta?.logMessages, mintBytes)) trades.push({ ...t, slot: s.slot, dt: s.blockTime && createTime ? s.blockTime - createTime : null });
    } catch { /* skip one tx */ }
  }
  const pct = (raw) => Number((100 * raw / SUPPLY_RAW).toFixed(2));
  const buys = trades.filter((t) => t.isBuy);
  const byUser = new Map();
  for (const t of buys) byUser.set(t.user, (byUser.get(t.user) || 0) + t.tok);
  const devBuyTok = buys.filter((t) => t.user === creator).reduce((s, t) => s + t.tok, 0);
  const others = [...byUser.entries()].filter(([u]) => u !== creator).sort((a, b) => b[1] - a[1]);
  Object.assign(res, {
    parsedTrades: trades.length,
    parsedBuyers: byUser.size,
    devBuyPct: pct(devBuyTok),
    slot0BuyPct: pct(buys.filter((t) => t.slot === createSlot && t.user !== creator).reduce((s, t) => s + t.tok, 0)),
    slots0to2BuyPct: pct(buys.filter((t) => t.slot <= createSlot + 2 && t.user !== creator).reduce((s, t) => s + t.tok, 0)),
    first40BuyPct: pct(buys.filter((t) => t.user !== creator).reduce((s, t) => s + t.tok, 0)),
    topEarlyBuyerPct: others.length ? pct(others[0][1]) : 0,
    early5BuyersPct: pct(others.slice(0, 5).reduce((s, [, v]) => s + v, 0)),
    devSoldEarly: trades.some((t) => !t.isBuy && t.user === creator),
    earlySells: trades.filter((t) => !t.isBuy).length
  });

  // Who the biggest early buyers are
  const wallets = [];
  for (const [user, tok] of (skipWallets ? [] : others.slice(0, WALLETS))) {
    try { wallets.push({ pct: pct(tok), ...(await walletInfo(user, signalAt)) }); } catch { /* skip */ }
  }
  const funders = new Map();
  for (const w of wallets) if (w.funder) funders.set(w.funder, (funders.get(w.funder) || 0) + 1);
  Object.assign(res, {
    walletsChecked: wallets.length,
    freshWallets: wallets.filter((w) => !w.capped && (w.txs <= 10 || (w.ageMin != null && w.ageMin <= 120))).length,
    sharedFunderMax: funders.size ? Math.max(...funders.values()) : 0,
    funderIsCreator: wallets.filter((w) => w.funder && w.funder === creator).length,
    wallets: wallets.map((w) => ({
      pct: w.pct,
      txs: w.txs,
      capped: w.capped || undefined,
      ageMin: w.ageMin,
      f: w.funder || undefined,
      cex: w.cex || undefined
    }))
  });

  // What the early wallets still hold now (a bundle that already sold is no longer a threat; one still holding is)
  if (holdings) {
    const bundle = new Map();
    for (const t of buys) if (t.slot <= createSlot + 2 && t.user !== creator) bundle.set(t.user, (bundle.get(t.user) || 0) + t.tok);
    const check = new Set([...bundle.keys(), ...others.slice(0, 15).map(([u]) => u)]);
    const held = new Map();
    for (const u of [...check].slice(0, 25).concat(creator ? [creator] : [])) {
      try {
        const r = await rpc('getTokenAccountsByOwner', [u, { mint }, { encoding: 'jsonParsed', commitment: 'confirmed' }]);
        held.set(u, (r?.value || []).reduce((a, v) => a + Number(v.account?.data?.parsed?.info?.tokenAmount?.amount || 0), 0));
      } catch { /* unknown */ }
    }
    const sum = (keys, m) => keys.reduce((a, k) => a + (m.get(k) || 0), 0);
    const bKeys = [...bundle.keys()].filter((k) => held.has(k));
    const eKeys = [...check].filter((k) => held.has(k));
    Object.assign(res, {
      holdCheckedAt: Date.now(),
      creator: creator ? creator.slice(0, 6) : null,
      bundleWallets: bundle.size,
      bundleHoldPct: pct(sum(bKeys, held)),
      bundleBoughtCheckedPct: pct(sum(bKeys, bundle)),
      earlyHoldPct: pct(sum(eKeys, held)),
      earlyBoughtCheckedPct: pct(sum(eKeys, byUser)),
      earlyWalletsHolding: eKeys.filter((k) => held.get(k) > 0).length,
      earlyWalletsChecked: eKeys.length,
      devHoldPct: creator && held.has(creator) ? pct(held.get(creator)) : null
    });
  }
  res.ms = Date.now() - t0;
  return res;
}

// Serial queue
const queue = [];
const queued = new Set();
let running = false;
function enqueueEarly(row, onDone) {
  const key = row.key || row.mint;
  if (queued.has(key) || !row.bonding_curve) return;
  queued.add(key);
  if (row.front) queue.unshift({ row, onDone }); // time-sensitive (holdings right after migration)
  else queue.push({ row, onDone });
  if (!running) drain();
}
async function drain() {
  running = true;
  while (queue.length) {
    const { row, onDone } = queue.shift();
    let out;
    try { out = await collectEarly(row); } catch (e) { out = { v: 1, err: String(e?.message || e).slice(0, 120) }; }
    try { onDone(out); } catch { /* caller */ }
    queued.delete(row.key || row.mint);
  }
  running = false;
}

module.exports = { collectEarly, enqueueEarly, tradesFromLogs, base58ToBytes, bytesToBase58, rpc, curveSignatures, walletInfo };
