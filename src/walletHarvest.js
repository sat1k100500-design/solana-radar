'use strict';

/**
 * Smart-wallet hunt on free RPC — promotes clean Tier S/A wallets into the active Solana `wallets` base.
 *
 * Why (2026-12-12): the Helius audit sees only the last 200 txs of a wallet (2–3 days for an active trader, often
 * 1–3 closed tokens) and runs ~25 times a day on the free budget, so of 824 audited non-bots 119 made 5+ SOL but
 * only 1 qualified. Candidates also came from top holders of already-pumped tokens: snipers, bundles, bots.
 *
 * 1. Harvest: early curve buyers (after the first 3 slots, ≥0.2 SOL) of our own winners: curve calls ≥5x,
 *    journal signals ≥3x, migrations ≥5x. A wallet early in several winners is the best lead.
 * 2. Audit: last 1000–2000 signatures, the newest 400 successful txs parsed from raw balances (no Helius),
 *    judged by the very same rules as the Helius audit (walletEngine.summarizeWalletTrades / classifyWallet).
 * 3. Active sync & forward check: clean S/A wallets are synced into `wallets` (source='hunt', respecting manual
 *    overrides, existing bans, and smartTrack forward-demotion blocks) and re-audited every 24h on 400 txs.
 */

const { db, addLog } = require('./db');
const { BLACKLIST_MINTS } = require('./config');
const { tradesFromLogs, base58ToBytes } = require('./earlyTrades');
const { pumpBondingCurve, findPda } = require('./journalBundle');
const ATA_PROGRAM = 'ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL';
const { pickPrimaryTrade, summarizeWalletTrades, classifyWallet } = require('./walletEngine');
const { enrollCohort, nextCohortTarget, checkCohortWallet, getCohortSnapshot } = require('./walletCohort');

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
const HARVEST_MAX_TRIES = 5; // a winner lost to a rate limit is retried 2h, 4h, 6h, 8h later, not dropped
const HARVEST_RETRY_MS = 2 * 3600_000;
const PATIENT_WAITS_MS = [3000, 8000, 15_000, 30_000, 45_000]; // paging long histories: outwait the 429 window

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
try { db.exec('ALTER TABLE wallet_harvest ADD COLUMN tries INTEGER'); } catch { /* exists */ }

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
async function rpc(method, params, { history = false, patient = false } = {}) {
  let err;
  const pool = history ? [RPC_FULL] : [RPC_RECENT, RPC_FULL];
  for (let attempt = 0; attempt < (patient ? PATIENT_WAITS_MS.length + 1 : 4); attempt++) {
    const url = pool.length === 1 ? pool[0] : pool[(rr++) % pool.length];
    try {
      return await rpcOn(url, method, params);
    } catch (e) {
      err = e;
      if (patient && attempt === PATIENT_WAITS_MS.length) break;
      await new Promise((r) => setTimeout(r, patient ? PATIENT_WAITS_MS[attempt] : 900 * (attempt + 1)));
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
  // RPC failures are not "done": they come back after a pause until HARVEST_MAX_TRIES
  const now = Date.now();
  const done = new Set(db.prepare('SELECT mint, err, tries, harvested_at FROM wallet_harvest').all()
    .filter((r) => r.err == null || r.err === 'no curve' || r.err === 'no sigs' || (r.tries || 1) >= HARVEST_MAX_TRIES
      || now - r.harvested_at < HARVEST_RETRY_MS * (r.tries || 1))
    .map((r) => r.mint));
  const best = new Map();
  const add = (mint, symbol, source, x, bc) => {
    if (!mint || done.has(mint) || !(x > 0)) return;
    const prev = best.get(mint);
    if (!prev || x > prev.x) best.set(mint, { mint, symbol: symbol || '', source, x, bc: bc || prev?.bc || null });
  };
  for (const r of db.prepare(`SELECT ct.mint, ct.symbol, ct.bonding_curve, ct.post_peak_mcap * 1.0 / ct.signal_mcap AS x, cm.invalid AS cm_invalid
    FROM curve_tokens ct
    LEFT JOIN curve_migrations cm ON cm.mint = ct.mint
    WHERE ct.signal_at IS NOT NULL AND ct.signal_mcap > 0 AND ct.post_peak_mcap >= ct.signal_mcap * 5`).all()) {
    if (r.cm_invalid && /нарисован|ханипот|один кошелёк|нет ликвидности/i.test(String(r.cm_invalid))) continue;
    add(r.mint, r.symbol, 'curve', r.x, r.bonding_curve);
  }
  for (const r of db.prepare(`SELECT mint, symbol, MAX(max_x) AS x FROM signal_journal
    WHERE COALESCE(chain, 'solana') = 'solana' AND max_x >= 3 AND mint LIKE '%pump' GROUP BY mint`).all()) add(r.mint, r.symbol, 'journal', r.x);
  try {
    for (const r of db.prepare(`SELECT mint, symbol, MAX(COALESCE(peak_1h, 0), COALESCE(peak_6h, 0), COALESCE(peak_24h, 0)) * 1.0 / base_mcap AS x FROM curve_migrations
      WHERE base_mcap > 0 AND MAX(COALESCE(peak_1h, 0), COALESCE(peak_6h, 0), COALESCE(peak_24h, 0)) >= base_mcap * 5 AND invalid IS NULL`).all()) add(r.mint, r.symbol, 'migration', r.x);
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
  const info = await rpc('getAccountInfo', [w.mint, { encoding: 'base64', commitment: 'confirmed' }], { patient: true });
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
      const page = await rpc('getSignaturesForAddress', [addr, { limit: 1000, before, commitment: 'confirmed' }], { history: true, patient: true });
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
  const synced = syncHuntWalletToActive(address, s, cls, now);
  return { address, ...cls, closed: s.closedCount, pnl: s.realizedPnlSol, synced };
}

/**
 * Syncs a free-RPC 400-tx Wallet Hunt result into the active Solana `wallets` table:
 * - Promotes clean Tier S / A wallets (source = 'hunt', audited_at = now) so Wallet-First live tracking uses them.
 * - Never overrides manual wallets (is_manual = 1), never unbans banned wallets, and respects smartTrack fwd_block_until.
 * - On 24h re-audit, if a previously hunt-promoted wallet degrades to WATCH or BANNED, syncs that demotion/ban back.
 */
function syncHuntWalletToActive(address, s, cls, auditTs = Date.now()) {
  const now = Date.now();
  const existing = db.prepare(
    'SELECT address, tier, source, is_manual, is_banned, fwd_block_until FROM wallets WHERE address = ?'
  ).get(address);

  if (existing?.is_manual === 1) return 'skip_manual';
  if (existing?.is_banned === 1) return 'skip_banned';

  const short = `${address.slice(0, 4)}..${address.slice(-4)}`;
  const pnlSol = Number((s.realizedPnlSol || 0).toFixed(2));
  const tokensHit = Math.max(0, Number(s.mints || 0));

  if (!cls.isBanned && (cls.tier === 'S' || cls.tier === 'A')) {
    if (Number(existing?.fwd_block_until || 0) > now) return 'skip_fwd_block';
    let lastSymbol = '';
    try {
      const cand = db.prepare('SELECT tokens FROM wallet_cands WHERE address = ?').get(address);
      const arr = cand?.tokens ? JSON.parse(cand.tokens) : [];
      if (Array.isArray(arr) && arr.length) lastSymbol = String(arr[0] || '').slice(0, 24);
    } catch { /* optional */ }

    db.prepare(`
      INSERT INTO wallets (
        address, label, role, tier, source, winrate, median_x, avg_hold_min,
        avg_bet_sol, trades_per_day, pnl_sol, score, is_banned, ban_reason,
        tokens_hit, last_token_symbol, audited_at, last_seen_at, created_at, chain
      ) VALUES (?, ?, ?, ?, 'hunt', ?, ?, ?, ?, ?, ?, ?, 0, NULL, ?, ?, ?, ?, ?, 'solana')
      ON CONFLICT(address) DO UPDATE SET
        role = CASE WHEN wallets.is_manual = 1 THEN wallets.role ELSE excluded.role END,
        tier = CASE WHEN wallets.is_manual = 1 THEN wallets.tier ELSE excluded.tier END,
        source = CASE WHEN wallets.is_manual = 1 THEN wallets.source ELSE 'hunt' END,
        winrate = excluded.winrate,
        median_x = excluded.median_x,
        avg_hold_min = excluded.avg_hold_min,
        avg_bet_sol = excluded.avg_bet_sol,
        trades_per_day = excluded.trades_per_day,
        pnl_sol = excluded.pnl_sol,
        score = excluded.score,
        tokens_hit = MAX(COALESCE(wallets.tokens_hit, 0), excluded.tokens_hit),
        last_token_symbol = COALESCE(NULLIF(wallets.last_token_symbol, ''), excluded.last_token_symbol),
        is_banned = 0,
        ban_reason = NULL,
        audited_at = MAX(COALESCE(wallets.audited_at, 0), excluded.audited_at),
        last_seen_at = MAX(COALESCE(wallets.last_seen_at, 0), excluded.last_seen_at),
        chain = COALESCE(wallets.chain, 'solana')
    `).run(
      address, `Smart ${short}`, cls.role, cls.tier,
      s.winrate || 0, s.medianX || 1, s.avgHoldMin || 0,
      s.avgBetSol || 0, s.tradesPerDay || 0, pnlSol, cls.score || 0,
      tokensHit, lastSymbol, auditTs, now, now
    );

    const wasActive = existing && ['S', 'A', 'CEX'].includes(existing.tier);
    if (!wasActive) {
      addLog('wallets', `[SOL] Охота на смартов: добавлен Tier ${cls.tier} (${cls.role}) ${short} • WR ${s.winrate}%, ${s.medianX}x, +${pnlSol.toFixed(1)} SOL`);
      return 'promoted';
    }
    return 'updated';
  }

  // Only demote/ban in `wallets` if this wallet was promoted by Wallet Hunt (never touch Helius/manual rows on WATCH)
  if (existing && existing.source === 'hunt') {
    if (cls.isBanned || cls.tier === 'BANNED') {
      db.prepare(`
        UPDATE wallets SET tier = 'BANNED', role = ?, is_banned = 1, ban_reason = ?, score = 0, audited_at = ?
        WHERE address = ? AND is_manual = 0
      `).run(cls.role, cls.banReason || 'Hunt re-audit ban', auditTs, address);
      addLog('wallets', `[SOL] Охота на смартов: забанен при перепроверке ${short} (${cls.banReason || 'bot'})`, 'warn');
      return 'banned';
    }
    if (['S', 'A'].includes(existing.tier)) {
      db.prepare(`
        UPDATE wallets SET tier = 'WATCH', role = ?, score = ?, winrate = ?, median_x = ?,
          avg_hold_min = ?, avg_bet_sol = ?, trades_per_day = ?, pnl_sol = ?, audited_at = ?
        WHERE address = ? AND is_manual = 0
      `).run(
        cls.role, cls.score || 0, s.winrate || 0, s.medianX || 1,
        s.avgHoldMin || 0, s.avgBetSol || 0, s.tradesPerDay || 0, pnlSol, auditTs, address
      );
      addLog('wallets', `[SOL] Охота на смартов: понижен до WATCH ${short} (WR ${s.winrate}%, PnL ${pnlSol.toFixed(1)} SOL)`);
      return 'demoted';
    }
  }
  return 'noop';
}

/** Re-applies current classifyWallet() rules to stored free-RPC audits and syncs qualifying S/A wallets into `wallets`. */
function reclassifyAndSyncHuntWallets() {
  const rows = db.prepare(`SELECT * FROM wallet_free_audit WHERE tier != 'ERR' AND banned = 0`).all();
  const updAudit = db.prepare(`UPDATE wallet_free_audit SET tier = ?, role = ?, banned = ?, ban_reason = ?, score = ? WHERE address = ?`);
  let reclassified = 0;
  let promoted = 0;
  for (const r of rows) {
    const s = {
      tradeCount: Number(r.swaps || 0),
      spanHours: Number(r.span_h || 0),
      tradesPerDay: Number(r.trades_per_day || 0),
      avgHoldMin: Number(r.avg_hold_min || 0),
      holdCount: Number(r.avg_hold_min || 0) > 0 ? Number(r.closed || 0) : 0,
      avgBetSol: Number(r.avg_bet_sol || 0),
      winrate: Number(r.winrate || 0),
      medianX: Number(r.median_x || 0),
      realizedPnlSol: Number(r.pnl_sol || 0),
      closedCount: Number(r.closed || 0),
      mints: Number(r.mints || 0)
    };
    const cls = classifyWallet(s);
    if (cls.tier !== r.tier || cls.role !== r.role || cls.isBanned !== r.banned || cls.score !== r.score) {
      updAudit.run(cls.tier, cls.role, cls.isBanned, cls.banReason, cls.score, r.address);
      reclassified++;
    }
    const res = syncHuntWalletToActive(r.address, s, cls, r.audited_at || Date.now());
    if (res === 'promoted') promoted++;
  }
  return { checked: rows.length, reclassified, promoted };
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
  // The wallet study is short and goes first; long harvests must not starve it or the audits
  const cohort = nextCohortTarget();
  if (cohort) {
    try { await checkCohortWallet(cohort, { rpc, getTx, rawTxToTrade }); } catch (e) { st.errors++; st.lastErr = String(e?.message || e).slice(0, 120); }
    return true;
  }
  const target = nextAuditTarget();
  if (!target || now - lastHarvestAt >= HARVEST_EVERY_MS) {
    const w = pendingWinners()[0];
    if (w) {
      lastHarvestAt = now;
      try { await harvestToken(w); st.harvests++; } catch (e) {
        st.errors++; st.lastErr = String(e?.message || e).slice(0, 120);
        const prev = db.prepare('SELECT tries FROM wallet_harvest WHERE mint = ?').get(w.mint);
        const tries = prev ? (prev.tries || 1) + 1 : 1;
        db.prepare(`INSERT OR REPLACE INTO wallet_harvest (mint, symbol, source, x, harvested_at, sigs, parsed, buyers, complete, err, tries)
          VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?)`).run(w.mint, w.symbol, w.source, w.x, now, st.lastErr || 'error', tries);
      }
      lastHarvestAt = Date.now(); // a long winner can take 8+ min: leave the audits their share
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
  try { reclassifyAndSyncHuntWallets(); } catch (e) { st.lastErr = String(e?.message || e); }
  try { seedFromHelius(); } catch (e) { st.lastErr = String(e?.message || e); }
  try { seedManual(); } catch (e) { st.lastErr = String(e?.message || e); }
  try { enrollCohort(); } catch (e) { st.lastErr = String(e?.message || e); }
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
    cohort: getCohortSnapshot(),
    list
  };
}

module.exports = { startWalletHarvest, stopWalletHarvest, getWalletHuntSnapshot, auditFree, syncHuntWalletToActive, reclassifyAndSyncHuntWallets, harvestToken, pendingWinners, rawTxToTrade, nextAuditTarget, step, _state: st };
