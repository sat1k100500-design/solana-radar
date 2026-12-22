'use strict';

/**
 * Do profitable wallets stay profitable? One-off study, statistics only.
 *
 * Two fixed groups from the free-RPC audits (non-bots with 5+ closed tokens): every wallet with PnL >= 2 SOL, and for
 * each of them the most similar losing wallet (audit date, trades/day, closed tokens, bet size). Only tokens FIRST
 * BOUGHT AFTER the wallet's audit count, so the result is out of sample. Round 1 runs right away (the audits date
 * from 12-12 on), round 2 a week after enrolment over the longer window.
 * If "win" does not beat "lose" here, past PnL says nothing about the future and smart-wallet setups should go.
 */

const { db, addLog } = require('./db');
const { summarizeWalletTrades } = require('./walletEngine');

const MIN_PNL = 2;
const MIN_CLOSED = 5;
const ROUND2_AFTER_MS = 7 * 86400_000;
const MAX_PAGES = 6;
const MAX_TX = 300; // oldest first from the audit time, so buys and their sells stay in one continuous window
const MAX_TRIES = 4;
const RETRY_MS = 30 * 60_000;

db.exec(`
  CREATE TABLE IF NOT EXISTS wallet_cohort (
    address TEXT PRIMARY KEY, grp TEXT NOT NULL, pair_id INTEGER, enrolled_at INTEGER, t0 INTEGER NOT NULL,
    base_pnl REAL, base_closed INTEGER, base_wr REAL, base_tpd REAL, base_bet REAL
  );
  CREATE TABLE IF NOT EXISTS wallet_cohort_res (
    address TEXT NOT NULL, round INTEGER NOT NULL, checked_at INTEGER, tries INTEGER DEFAULT 0, err TEXT,
    window_h REAL, txs INTEGER, parsed INTEGER, truncated INTEGER, closed INTEGER, wins INTEGER, pnl_sol REAL, avg_mult REAL, stale INTEGER,
    PRIMARY KEY (address, round)
  );
`);

function enrollCohort() {
  if (db.prepare('SELECT 1 FROM wallet_cohort LIMIT 1').get()) return 0;
  const rows = db.prepare(`SELECT * FROM wallet_free_audit WHERE tier != 'ERR' AND banned = 0 AND closed >= ? AND audited_at > 0`).all(MIN_CLOSED);
  const winners = rows.filter((r) => r.pnl_sol >= MIN_PNL);
  const losers = rows.filter((r) => r.pnl_sol < 0);
  if (winners.length < 20 || losers.length < winners.length) return 0;
  const lg = (v) => Math.log(Math.max(0.05, Number(v || 0)));
  const dist = (a, b) => Math.abs(a.audited_at - b.audited_at) / 86400_000 + Math.abs(lg(a.trades_per_day) - lg(b.trades_per_day))
    + Math.abs(lg(a.closed) - lg(b.closed)) + Math.abs(lg(a.avg_bet_sol) - lg(b.avg_bet_sol));
  const ins = db.prepare(`INSERT OR IGNORE INTO wallet_cohort (address, grp, pair_id, enrolled_at, t0, base_pnl, base_closed, base_wr, base_tpd, base_bet)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  const now = Date.now();
  const add = (r, grp, i) => ins.run(r.address, grp, i, now, r.audited_at, r.pnl_sol, r.closed, r.winrate, r.trades_per_day, r.avg_bet_sol);
  const used = new Set();
  db.exec('BEGIN');
  try {
    winners.forEach((w, i) => {
      const c = losers.filter((l) => !used.has(l.address)).sort((a, b) => dist(w, a) - dist(w, b))[0];
      used.add(c.address);
      add(w, 'win', i);
      add(c, 'lose', i);
    });
    db.exec('COMMIT');
  } catch (e) { db.exec('ROLLBACK'); throw e; }
  addLog('wallets', `[SOL] Проверка идеи смартов: ${winners.length} прибыльных против ${winners.length} похожих убыточных`);
  return winners.length * 2;
}

function nextCohortTarget() {
  const now = Date.now();
  return db.prepare(`
    SELECT c.address, c.t0, r.round FROM wallet_cohort c
    JOIN (SELECT 1 AS round UNION ALL SELECT 2) r
    LEFT JOIN wallet_cohort_res x ON x.address = c.address AND x.round = r.round
    WHERE (r.round = 1 OR c.enrolled_at < ?)
      AND (x.address IS NULL OR (x.err IS NOT NULL AND x.tries < ? AND x.checked_at < ?))
    ORDER BY r.round, c.pair_id, c.grp DESC LIMIT 1`).get(now - ROUND2_AFTER_MS, MAX_TRIES, now - RETRY_MS) || null;
}

/** The window ends mid-history: a token bought in its last 24h and not sold yet is unknown, not a dead bag. */
function dropUnresolvedTail(items, endMs) {
  const first = new Map();
  const sold = new Set();
  for (const it of items) {
    if (!it?.mint) continue;
    if (it.tokDelta > 0) first.set(it.mint, Math.min(first.get(it.mint) ?? Infinity, it.ts));
    else sold.add(it.mint);
  }
  return items.filter((it) => !it?.mint || sold.has(it.mint) || first.get(it.mint) < endMs - 24 * 3600_000);
}

async function checkCohortWallet({ address, t0, round }, { rpc, getTx, rawTxToTrade }) {
  const now = Date.now();
  try {
    const sigs = [];
    let before;
    let reached = false;
    for (let p = 0; p < MAX_PAGES && !reached; p++) {
      const page = await rpc('getSignaturesForAddress', [address, { limit: 1000, before, commitment: 'confirmed' }], { history: true, patient: true });
      sigs.push(...page);
      reached = page.length < 1000 || page[page.length - 1].blockTime * 1000 < t0;
      before = page[page.length - 1]?.signature;
    }
    const fresh = sigs.filter((s) => !s.err && s.blockTime * 1000 >= t0).reverse(); // oldest first
    const pick = fresh.slice(0, MAX_TX);
    const items = [];
    let parsed = 0;
    for (const s of pick) {
      try {
        const tx = await getTx(s.signature, s.blockTime || 0);
        if (!tx) continue;
        items.push(rawTxToTrade(tx, address));
        parsed++;
      } catch { /* skip one tx */ }
    }
    if (pick.length >= 5 && parsed < pick.length * 0.7) throw new Error(`parsed ${parsed}/${pick.length}`);
    const cut = fresh.length > pick.length;
    const endMs = cut ? pick[pick.length - 1].blockTime * 1000 : now;
    const startMs = reached || !fresh.length ? t0 : fresh[0].blockTime * 1000;
    const s = summarizeWalletTrades(cut ? dropUnresolvedTail(items, endMs) : items, { fromTs: t0 });
    db.prepare(`INSERT OR REPLACE INTO wallet_cohort_res (address, round, checked_at, tries, err, window_h, txs, parsed, truncated, closed, wins, pnl_sol, avg_mult, stale)
      VALUES (?, ?, ?, 0, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(address, round, now, Number(((endMs - startMs) / 3600_000).toFixed(1)), fresh.length, parsed,
      !reached || cut ? 1 : 0, s.closedCount, s.wins, Number(s.realizedPnlSol.toFixed(2)), s.avgMult, s.staleOpenCount);
  } catch (e) {
    db.prepare(`INSERT INTO wallet_cohort_res (address, round, checked_at, tries, err) VALUES (?, ?, ?, 1, ?)
      ON CONFLICT(address, round) DO UPDATE SET checked_at = excluded.checked_at, tries = tries + 1, err = excluded.err`)
      .run(address, round, now, String(e?.message || e).slice(0, 120));
    throw e;
  }
}

const median = (a) => { const s = [...a].sort((x, y) => x - y); return s.length ? (s.length % 2 ? s[s.length >> 1] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2) : null; };

function getCohortSnapshot() {
  const all = db.prepare('SELECT grp, COUNT(*) AS n FROM wallet_cohort GROUP BY grp').all();
  if (!all.length) return null;
  const enrolledAt = db.prepare('SELECT MIN(enrolled_at) AS t FROM wallet_cohort').get().t;
  const round = db.prepare('SELECT MAX(round) AS r FROM wallet_cohort_res WHERE err IS NULL').get().r || 1;
  const groups = {};
  for (const g of all) {
    const rows = db.prepare(`SELECT x.* FROM wallet_cohort c JOIN wallet_cohort_res x ON x.address = c.address
      WHERE c.grp = ? AND x.round = ? AND x.err IS NULL`).all(g.grp, round);
    const act = rows.filter((r) => r.closed >= 3); // 1–2 tokens say nothing about a wallet
    groups[g.grp] = {
      total: g.n, checked: rows.length, active: act.length,
      profitable: act.filter((r) => r.pnl_sol > 0).length,
      medianPnlSol: median(act.map((r) => r.pnl_sol)),
      // same bet on every new token of the wallet, each wallet weighs the same; no slippage or our lag
      medianRoiPct: act.length ? Math.round((median(act.map((r) => r.avg_mult)) - 1) * 100) : null,
      tokens: act.reduce((s, r) => s + r.closed, 0)
    };
  }
  return { round, enrolledAt, round2At: enrolledAt + ROUND2_AFTER_MS, groups };
}

module.exports = { enrollCohort, nextCohortTarget, checkCohortWallet, getCohortSnapshot };
