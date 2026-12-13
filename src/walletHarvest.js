'use strict';

/**
 * Smart-wallet hunt on free RPC (statistics only: nothing here touches the active wallet base, scoring or Telegram).
 *
 * Why (2026-12-12): the Helius audit sees only the last 200 txs of a wallet (2–3 days for an active trader, often
 * 1–3 closed tokens) and runs ~25 times a day on the free budget, so of 824 audited non-bots 119 made 5+ SOL but
 * only 1 qualified. Candidates also came from top holders of already-pumped tokens: snipers, bundles, bots.
 *
 * 1. Harvest: early curve buyers (after the first 3 slots, ≥0.2 SOL) of our own winners: curve calls ≥5x,
 *    journal signals ≥3x, migrations ≥5x. A wallet early in several winners is the best lead.
 * 2. Audit: last 1000–2000 signatures, the newest 400 successful txs parsed from raw balances (no Helius),
 *    judged by the very same rules as the Helius audit (walletEngine.summarizeWalletTrades / classifyWallet).
 * 3. Forward check: proposed S/A are re-audited every 24h; trades on tokens first bought after the first audit
 *    are out-of-sample proof that the wallet keeps making money.
 */

const { db, addLog } = require('./db');
const { BLACKLIST_MINTS } = require('./config');
const { tradesFromLogs, base58ToBytes } = require('./earlyTrades');
const { pumpBondingCurve, findPda } = require('./journalBundle');
const ATA_PROGRAM = 'ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL';
const { pickPrimaryTrade, summarizeWalletTrades, classifyWallet } = require('./walletEngine');

const RPC_FULL = 'https://api.mainnet-beta.solana.com';
const RPC_RECENT = 'https://solana-rpc.publicnode.com'; // keeps only ~24h of tx/signature history
const RECENT_CUTOFF_SEC = 18 * 3600; // only use PublicNode for txs newer than 18h
const SPACING_BY_URL = { [RPC_FULL]: 420, [RPC_RECENT]: 250 };
const WSOL = 'So11111111111111111111111111111111111111112';
const SIG_PAGES = 2; // up to 2000 signatures per wallet
const TX_LIMIT = 400; // newest successful txs parsed per wallet audit
const HARVEST_PAGES = 40;
const HARVEST_SAMPLE = 200; // curve txs parsed per winner, spread evenly over its curve life
const MIN_BUY_SOL = 0.2;
const REAUDIT_MS = 24 * 3600_000;
const HARVEST_EVERY_MS = 10 * 60_000;

db.exec(`
  CREATE TABLE IF NOT EXISTS wallet_harvest (
    mint TEXT PRIMARY KEY, symbol TEXT, source TEXT, x REAL, harvested_at INTEGER,
    sigs INTEGER, parsed INTEGER, buyers INTEGER, complete INTEGER, err TEXT
  );
  CREATE TABLE IF NOT EXISTS wallet_cands (
    address TEXT PRIMARY KEY, hits INTEGER DEFAULT 0, seed INTEGER DEFAULT 0, tokens TEXT, best_x REAL DEFAULT 0,
    sol_total REAL DEFAULT 0, first_seen INTEGER, last_seen INTEGER
  );
  CREATE TABLE IF NOT EXISTS wallet_cand_hits (
    address TEXT NOT NULL, mint TEXT NOT NULL, sol REAL, PRIMARY KEY (address, mint)
  );
  CREATE TABLE IF NOT EXISTS wallet_free_audit (
    address TEXT PRIMARY KEY, first_audit_at INTEGER, audited_at INTEGER, audits INTEGER DEFAULT 0,
    tier TEXT, role TEXT, banned INTEGER DEFAULT 0, ban_reason TEXT, score INTEGER,
    sigs INTEGER, parsed INTEGER, swaps INTEGER, span_h REAL, trades_per_day REAL, closed INTEGER, wins INTEGER,
    winrate REAL, median_x REAL, pnl_sol REAL, avg_bet_sol REAL, avg_hold_min REAL, stale_open INTEGER, mints INTEGER,
    fwd_closed INTEGER, fwd_wins INTEGER, fwd_pnl_sol REAL, err TEXT
  );
`);

let rr = 0;
const lastAtByUrl = { [RPC_FULL]: 0, [RPC_RECENT]: 0 };
async function rpcOn(url, method, params) {
  const spacing = SPACING_BY_URL[url] || 350;
  const wait = (lastAtByUrl[url] || 0) + spacing - Date.now();
  if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  lastAtByUrl[url] = Date.now();
  const res = await fetch(url, {
    method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(15_000),
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params })
  });
  if (res.status === 429) throw new Error('429');
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  const j = await res.json();
  if (j.error) throw new Error(j.error.message || 'rpc error');
  return j.result;
}
async function rpc(method, params, { history = false } = {}) {
  let err;
  const pool = history ? [RPC_FULL] : [RPC_RECENT, RPC_FULL];
  for (let attempt = 0; attempt < 4; attempt++) {
    const url = pool.length === 1 ? pool[0] : pool[(rr++) % pool.length];
    try {
      return await rpcOn(url, method, params);
    } catch (e) {
      err = e;
      await new Promise((r) => setTimeout(r, 900 * (attempt + 1)));
    }
  }
  throw err;
}
async function getTx(sig, blockTime = 0) {
  const params = [sig, { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' }];
  const isRecent = blockTime > 0 && (Date.now() / 1000 - blockTime) < RECENT_CUTOFF_SEC;
  if (!isRecent) return rpc('getTransaction', params, { history: true });
  // Recent tx: try PublicNode first to save mainnet-beta quota, fall back to mainnet-beta if pruned/null
  try {
    const res = await rpcOn(RPC_RECENT, 'getTransaction', params);
    if (res) return res;
  } catch { /* fall through to full-history RPC */ }
  return rpc('getTransaction', params, { history: true });
}

/** Raw getTransaction → same shape as walletEngine.heliusTxToTrade (null = not the wallet's own tx). */
function rawTxToTrade(tx, address) {
  if (!tx || tx.meta?.err) return null;
  const ts = Number(tx.blockTime || 0) * 1000;
  if (!ts) return null;
  const keys = tx.transaction?.message?.accountKeys || [];
  if (keys[0] !== address) return null; // only txs the wallet paid for (dust airdrops are someone else's)
  let solDelta = (Number(tx.meta.postBalances?.[0] || 0) - Number(tx.meta.preBalances?.[0] || 0)) / 1e9;
  const amounts = new Map(); // accountIndex → { mint, pre, post }
  const take = (list, field) => {
    for (const b of list || []) {
      if (b.owner !== address) continue;
      const e = amounts.get(b.accountIndex) || { mint: b.mint, pre: 0, post: 0 };
      e[field] = Number(b.uiTokenAmount?.uiAmount || 0);
      amounts.set(b.accountIndex, e);
    }
  };
  take(tx.meta.preTokenBalances, 'pre');
  take(tx.meta.postTokenBalances, 'post');
  const tokenDeltas = new Map();
  for (const { mint, pre, post } of amounts.values()) {
    const d = post - pre;
    if (!d) continue;
    if (mint === WSOL) { solDelta += d; continue; }
    if (BLACKLIST_MINTS.has(mint)) continue;
    tokenDeltas.set(mint, (tokenDeltas.get(mint) || 0) + d);
  }
  return pickPrimaryTrade(ts, solDelta, tokenDeltas);
}

// ---------- 1. Harvest ----------

function pendingWinners() {
  const done = new Set(db.prepare('SELECT mint FROM wallet_harvest').all().map((r) => r.mint));
  const best = new Map();
  const add = (mint, symbol, source, x, bc) => {
    if (!mint || done.has(mint) || !(x > 0)) return;
    const prev = best.get(mint);
    if (!prev || x > prev.x) best.set(mint, { mint, symbol: symbol || '', source, x, bc: bc || prev?.bc || null });
  };
  for (const r of db.prepare(`SELECT mint, symbol, bonding_curve, post_peak_mcap * 1.0 / signal_mcap AS x FROM curve_tokens
    WHERE signal_at IS NOT NULL AND signal_mcap > 0 AND post_peak_mcap >= signal_mcap * 5`).all()) add(r.mint, r.symbol, 'curve', r.x, r.bonding_curve);
  for (const r of db.prepare(`SELECT mint, symbol, MAX(max_x) AS x FROM signal_journal
    WHERE COALESCE(chain, 'solana') = 'solana' AND max_x >= 3 AND mint LIKE '%pump' GROUP BY mint`).all()) add(r.mint, r.symbol, 'journal', r.x);
  try {
    for (const r of db.prepare(`SELECT mint, symbol, MAX(COALESCE(peak_1h, 0), COALESCE(peak_6h, 0), COALESCE(peak_24h, 0)) * 1.0 / base_mcap AS x FROM curve_migrations
      WHERE base_mcap > 0 AND MAX(COALESCE(peak_1h, 0), COALESCE(peak_6h, 0), COALESCE(peak_24h, 0)) >= base_mcap * 5 AND COALESCE(invalid, 0) = 0`).all()) add(r.mint, r.symbol, 'migration', r.x);
  } catch { /* older schema */ }
  return [...best.values()].sort((a, b) => b.x - a.x);
}

async function harvestToken(w) {
  const bc = w.bc || pumpBondingCurve(w.mint);
  const ins = db.prepare(`INSERT OR REPLACE INTO wallet_harvest (mint, symbol, source, x, harvested_at, sigs, parsed, buyers, complete, err)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  if (!bc) { ins.run(w.mint, w.symbol, w.source, w.x, Date.now(), 0, 0, 0, 0, 'no curve'); return; }
  // The curve's token vault (ATA of the bonding curve): every curve trade moves tokens through it and nothing
  // touches it after migration. The bonding-curve account itself keeps getting post-migration txs (40k+ for BEAT).
  const info = await rpc('getAccountInfo', [w.mint, { encoding: 'base64', commitment: 'confirmed' }]);
  const tokenProgram = info?.value?.owner;
  const vault = tokenProgram ? findPda([base58ToBytes(bc), base58ToBytes(tokenProgram), base58ToBytes(w.mint)], ATA_PROGRAM) : null;
  const src = vault || bc;
  let all = [];
  let complete = false;
  const fetchSigs = async (addr) => {
    const res = [];
    let before;
    let doneAll = false;
    for (let p = 0; p < HARVEST_PAGES; p++) {
      const page = await rpc('getSignaturesForAddress', [addr, { limit: 1000, before, commitment: 'confirmed' }], { history: true });
      res.push(...page);
      if (page.length < 1000) { doneAll = true; break; }
      before = page[page.length - 1].signature;
    }
    return { res, doneAll };
  };
  ({ res: all, doneAll: complete } = await fetchSigs(src));
  if (!all.length && vault && src !== bc) {
    ({ res: all, doneAll: complete } = await fetchSigs(bc));
  }
  let ok = all.filter((s) => !s.err).reverse(); // oldest first
  if (complete && ok.length) {
    const createSlot = ok[0].slot;
    ok = ok.filter((s) => s.slot > createSlot + 2); // the first slots are the dev bundle and snipers
  }
  const step = Math.max(1, ok.length / HARVEST_SAMPLE);
  const pick = [];
  for (let i = 0; i < ok.length && pick.length < HARVEST_SAMPLE; i += step) pick.push(ok[Math.floor(i)]);
  const mintBytes = base58ToBytes(w.mint);
  const buyers = new Map();
  let parsed = 0;
  for (const s of pick) {
    try {
      const tx = await getTx(s.signature, s.blockTime || 0);
      if (!tx) continue;
      parsed++;
      for (const t of tradesFromLogs(tx?.meta?.logMessages, mintBytes)) {
        if (t.isBuy && t.sol >= MIN_BUY_SOL) buyers.set(t.user, (buyers.get(t.user) || 0) + t.sol);
      }
    } catch { /* skip one tx */ }
  }
  const now = Date.now();
  const hit = db.prepare('INSERT OR IGNORE INTO wallet_cand_hits (address, mint, sol) VALUES (?, ?, ?)');
  const get = db.prepare('SELECT tokens FROM wallet_cands WHERE address = ?');
  const up = db.prepare(`INSERT INTO wallet_cands (address, hits, tokens, best_x, sol_total, first_seen, last_seen) VALUES (?, 1, ?, ?, ?, ?, ?)
    ON CONFLICT(address) DO UPDATE SET hits = hits + 1, tokens = excluded.tokens, best_x = MAX(best_x, excluded.best_x),
      sol_total = sol_total + excluded.sol_total, last_seen = excluded.last_seen`);
  db.exec('BEGIN');
  try {
    for (const [addr, sol] of buyers) {
      if (hit.run(addr, w.mint, sol).changes === 0) continue;
      let toks = [];
      try { toks = JSON.parse(get.get(addr)?.tokens || '[]'); } catch { /* fresh */ }
      toks = [...toks, w.symbol || w.mint.slice(0, 4)].slice(-8);
      up.run(addr, JSON.stringify(toks), w.x, sol, now, now);
    }
    ins.run(w.mint, w.symbol, w.source, w.x, now, all.length, parsed, buyers.size, (complete && all.length > 0) ? 1 : 0, all.length ? null : 'no sigs');
    db.exec('COMMIT');
  } catch (e) { db.exec('ROLLBACK'); throw e; }
  addLog('wallets', `[SOL] Поиск смартов: ${w.symbol || w.mint.slice(0, 6)} (${w.x.toFixed(1)}x) → ${buyers.size} ранних покупателей`);
}

/** Helius-audited wallets that showed profit get a deeper free look too. */
function seedFromHelius() {
  const now = Date.now();
  return db.prepare(`INSERT OR IGNORE INTO wallet_cands (address, hits, seed, tokens, best_x, sol_total, first_seen, last_seen)
    SELECT address, 0, 1, '[]', 0, 0, ?, ? FROM wallets
    WHERE COALESCE(chain, 'solana') = 'solana' AND audited_at IS NOT NULL AND is_banned = 0 AND pnl_sol >= 2`).run(now, now).changes;
}

/** Wallets the user spotted by hand (src/huntSeeds.json): first in the audit queue (seed = 3 beats any harvest score). */
function seedManual() {
  let list = [];
  try { list = require('./huntSeeds.json').wallets || []; } catch { return 0; }
  const now = Date.now();
  const up = db.prepare(`INSERT INTO wallet_cands (address, hits, seed, tokens, best_x, sol_total, first_seen, last_seen) VALUES (?, 0, 3, ?, 0, 0, ?, ?)
    ON CONFLICT(address) DO UPDATE SET seed = 3, tokens = CASE WHEN wallet_cands.tokens IS NULL OR wallet_cands.tokens = '[]' THEN excluded.tokens ELSE wallet_cands.tokens END`);
  let n = 0;
  for (const w of list) {
    if (!/^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(w.address || '')) continue;
    up.run(w.address, JSON.stringify([String(w.note || 'вручную').split(' ')[0]]), now, now);
    n++;
  }
  return n;
}

// ---------- 2. Audit ----------

async function auditFree(address) {
  const now = Date.now();
  const prev = db.prepare('SELECT first_audit_at, audits FROM wallet_free_audit WHERE address = ?').get(address);
  const sigs = [];
  let before;
  for (let p = 0; p < SIG_PAGES; p++) {
    const page = await rpc('getSignaturesForAddress', [address, { limit: 1000, before, commitment: 'confirmed' }], { history: true });
    sigs.push(...page);
    if (page.length < 1000) break;
    before = page[page.length - 1].signature;
  }
  const base = { sigs: sigs.length, parsed: 0 };
  let s;
  let cls;
  let fwd = null;
  // 1000 txs inside 6h is a bot whatever its PnL: no need to parse it
  const spanTop = sigs.length >= 1000 ? (sigs[0].blockTime - sigs[999].blockTime) / 3600 : null;
  if (spanTop != null && spanTop < 6) {
    s = { tradeCount: 1000, spanHours: spanTop, tradesPerDay: Math.round(1000 / Math.max(spanTop, 0.1) * 24), closedCount: 0, wins: 0, winrate: 0, medianX: 0, realizedPnlSol: 0, avgBetSol: 0, avgHoldMin: 0, staleOpenCount: 0, mints: 0 };
    cls = { tier: 'BANNED', role: 'Spam Bot', isBanned: 1, banReason: `1000 tx in ${spanTop.toFixed(1)}h`, score: 0 };
  } else {
    const items = [];
    const okSigs = sigs.filter((x) => !x.err).slice(0, TX_LIMIT);
    for (const [i, sg] of okSigs.entries()) {
      try {
        const tx = await getTx(sg.signature, sg.blockTime || 0);
        if (!tx) continue;
        items.push(rawTxToTrade(tx, address));
        base.parsed++;
      } catch { /* skip one tx */ }
      // ~1.5 tx/s on free RPC (no batching): stop as soon as the first 100/200/300 txs already prove a bot
      if ((i + 1) % 100 === 0 && i + 1 < okSigs.length && classifyWallet(summarizeWalletTrades(items)).isBanned) break;
    }
    s = summarizeWalletTrades(items);
    cls = classifyWallet(s);
    const firstAt = prev?.first_audit_at;
    if (firstAt) fwd = summarizeWalletTrades(items, { fromTs: firstAt });
  }
  db.prepare(`INSERT INTO wallet_free_audit (address, first_audit_at, audited_at, audits, tier, role, banned, ban_reason, score, sigs, parsed,
      swaps, span_h, trades_per_day, closed, wins, winrate, median_x, pnl_sol, avg_bet_sol, avg_hold_min, stale_open, mints, fwd_closed, fwd_wins, fwd_pnl_sol, err)
    VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
    ON CONFLICT(address) DO UPDATE SET audited_at = excluded.audited_at, audits = audits + 1, tier = excluded.tier, role = excluded.role,
      banned = excluded.banned, ban_reason = excluded.ban_reason, score = excluded.score, sigs = excluded.sigs, parsed = excluded.parsed,
      swaps = excluded.swaps, span_h = excluded.span_h, trades_per_day = excluded.trades_per_day, closed = excluded.closed, wins = excluded.wins,
      winrate = excluded.winrate, median_x = excluded.median_x, pnl_sol = excluded.pnl_sol, avg_bet_sol = excluded.avg_bet_sol,
      avg_hold_min = excluded.avg_hold_min, stale_open = excluded.stale_open, mints = excluded.mints,
      fwd_closed = excluded.fwd_closed, fwd_wins = excluded.fwd_wins, fwd_pnl_sol = excluded.fwd_pnl_sol, err = NULL`).run(
    address, prev?.first_audit_at || now, now, cls.tier, cls.role, cls.isBanned, cls.banReason, cls.score, base.sigs, base.parsed,
    s.tradeCount, Number(s.spanHours.toFixed(1)), s.tradesPerDay, s.closedCount, s.wins, s.winrate, s.medianX,
    Number(s.realizedPnlSol.toFixed(2)), s.avgBetSol, s.avgHoldMin, s.staleOpenCount, s.mints,
    fwd ? fwd.closedCount : null, fwd ? fwd.wins : null, fwd ? Number(fwd.realizedPnlSol.toFixed(2)) : null);
  return { address, ...cls, closed: s.closedCount, pnl: s.realizedPnlSol };
}

function nextAuditTarget() {
  const now = Date.now();
  // Forward re-check of proposed S/A first
  const re = db.prepare(`SELECT address FROM wallet_free_audit WHERE tier IN ('S', 'A') AND audited_at < ? ORDER BY audited_at LIMIT 1`).get(now - REAUDIT_MS);
  if (re) return re.address;
  const c = db.prepare(`
    SELECT c.address FROM wallet_cands c
    LEFT JOIN wallet_free_audit a ON a.address = c.address
    LEFT JOIN wallets w ON w.address = c.address
    WHERE (a.address IS NULL OR (a.tier = 'ERR' AND a.audited_at < ?)) AND COALESCE(w.is_banned, 0) = 0
    ORDER BY (c.hits * 10 + MIN(c.seed, 1) * 15 + (c.seed >= 3) * 100 + MIN(c.best_x, 50) / 10.0) DESC, c.sol_total DESC
    LIMIT 1`).get(now - REAUDIT_MS);
  return c?.address || null;
}

// ---------- loop ----------

let timer = null;
let stopped = false;
let lastHarvestAt = 0;
const st = { harvests: 0, audits: 0, errors: 0, lastErr: null, startedAt: 0 };

/** One-time re-queue of harvests & audits truncated when PublicNode (~24h retention) was used for history. */
function repairPublicNodeTruncation() {
  const flagKey = 'wallet_harvest_rpc_fix_v1';
  if (db.prepare('SELECT 1 FROM settings WHERE key = ?').get(flagKey)) return;
  const delH = db.prepare('DELETE FROM wallet_harvest WHERE sigs = 0').run().changes;
  const delA = db.prepare(`
    DELETE FROM wallet_free_audit
    WHERE tier != 'ERR' AND banned = 0 AND tier NOT IN ('S', 'A')
      AND (sigs = 0 OR (parsed > 0 AND swaps = 0) OR (span_h <= 25 AND sigs < 1000))
  `).run().changes;
  db.prepare('INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)').run(flagKey, JSON.stringify({ at: Date.now(), delH, delA }));
  if (delH || delA) addLog('wallets', `[SOL] Повторная проверка после фикса PublicNode RPC: победителей +${delH}, кошельков +${delA}`);
}

async function step() {
  const now = Date.now();
  const target = nextAuditTarget();
  if (!target || now - lastHarvestAt >= HARVEST_EVERY_MS) {
    const w = pendingWinners()[0];
    if (w) {
      lastHarvestAt = now;
      try { await harvestToken(w); st.harvests++; } catch (e) {
        st.errors++; st.lastErr = String(e?.message || e).slice(0, 120);
        db.prepare(`INSERT OR REPLACE INTO wallet_harvest (mint, symbol, source, x, harvested_at, sigs, parsed, buyers, complete, err)
          VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, ?)`).run(w.mint, w.symbol, w.source, w.x, now, st.lastErr);
      }
      return true;
    }
  }
  if (!target) return false;
  try { await auditFree(target); st.audits++; } catch (e) {
    st.errors++; st.lastErr = String(e?.message || e).slice(0, 120);
    // park it for a day so one broken wallet can't block the queue
    db.prepare(`INSERT INTO wallet_free_audit (address, first_audit_at, audited_at, audits, tier, err) VALUES (?, NULL, ?, 0, 'ERR', ?)
      ON CONFLICT(address) DO UPDATE SET err = excluded.err, audited_at = excluded.audited_at`).run(target, now, st.lastErr);
  }
  return true;
}

function startWalletHarvest() {
  if (timer) return;
  stopped = false;
  st.startedAt = Date.now();
  try { repairPublicNodeTruncation(); } catch (e) { st.lastErr = String(e?.message || e); }
  try { seedFromHelius(); } catch (e) { st.lastErr = String(e?.message || e); }
  try { seedManual(); } catch (e) { st.lastErr = String(e?.message || e); }
  const loop = async () => {
    if (stopped) return;
    let busy = false;
    try { busy = await step(); } catch (e) { st.errors++; st.lastErr = String(e?.message || e).slice(0, 120); }
    timer = setTimeout(loop, busy ? 500 : 60_000);
  };
  timer = setTimeout(loop, 20_000);
}
function stopWalletHarvest() { stopped = true; if (timer) clearTimeout(timer); timer = null; }

// ---------- snapshot ----------

function getWalletHuntSnapshot() {
  if (process.env.RADAR_RUNNER !== 'local') return null;
  const now = Date.now();
  const one = (sql, ...a) => db.prepare(sql).get(...a);
  const h = one('SELECT COUNT(*) AS n, SUM(buyers) AS buyers FROM wallet_harvest WHERE err IS NULL');
  const a = one(`SELECT COUNT(*) AS n, SUM(banned) AS banned, SUM(tier = 'S') AS s, SUM(tier = 'A') AS a,
    SUM(banned = 0 AND pnl_sol > 0) AS profit, SUM(banned = 0 AND closed >= 5) AS enough FROM wallet_free_audit WHERE tier != 'ERR'`);
  const c = one('SELECT COUNT(*) AS n, SUM(hits >= 2) AS multi, SUM(CASE WHEN seed > 0 THEN 1 ELSE 0 END) AS seeds FROM wallet_cands');
  const queue = one(`SELECT COUNT(*) AS n FROM wallet_cands c LEFT JOIN wallet_free_audit a ON a.address = c.address WHERE a.address IS NULL`).n;
  const list = db.prepare(`
    SELECT a.*, c.hits, c.tokens, c.seed FROM wallet_free_audit a LEFT JOIN wallet_cands c ON c.address = a.address
    WHERE a.tier != 'ERR' AND ((a.banned = 0 AND (a.tier IN ('S', 'A') OR a.pnl_sol >= 2)) OR c.seed >= 3)
    ORDER BY CASE a.tier WHEN 'S' THEN 1 WHEN 'A' THEN 2 ELSE 3 END, a.banned, a.pnl_sol DESC LIMIT 40`).all().map((r) => {
    let tokens = [];
    try { tokens = JSON.parse(r.tokens || '[]'); } catch { /* none */ }
    return {
      address: r.address, tier: r.tier, role: r.role, hits: r.hits || 0, seed: r.seed || 0, banned: Boolean(r.banned), banReason: r.ban_reason, tokens,
      closed: r.closed, winrate: r.winrate, medianX: r.median_x, pnlSol: r.pnl_sol, avgBetSol: r.avg_bet_sol,
      tradesPerDay: r.trades_per_day, avgHoldMin: r.avg_hold_min, spanH: r.span_h, parsed: r.parsed,
      fwdClosed: r.fwd_closed, fwdWins: r.fwd_wins, fwdPnlSol: r.fwd_pnl_sol,
      firstAuditAt: r.first_audit_at, auditedAt: r.audited_at, audits: r.audits
    };
  });
  return {
    updatedAt: now,
    winnersHarvested: h.n || 0,
    winnersPending: pendingWinners().length,
    earlyBuyers: h.buyers || 0,
    candidates: c.n || 0,
    multiHit: c.multi || 0,
    seeds: c.seeds || 0,
    queue,
    audited: a.n || 0,
    banned: a.banned || 0,
    profitable: a.profit || 0,
    enoughHistory: a.enough || 0,
    proposedS: a.s || 0,
    proposedA: a.a || 0,
    auditsSinceStart: st.audits,
    lastErr: st.lastErr,
    list
  };
}

module.exports = { startWalletHarvest, stopWalletHarvest, getWalletHuntSnapshot, auditFree, harvestToken, pendingWinners, rawTxToTrade, nextAuditTarget, step, _state: st };
