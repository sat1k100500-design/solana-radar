'use strict';
/**
 * Single gate for every Helius call: daily credit budget + circuit breaker.
 *
 * On 2026-12-09 the free 1M credits/month were burned in a few hours (12 audits × 4 history pages every
 * 12 min, plus wallet polling every 2 min, ~100 credits per Enhanced-API page), and afterwards every cycle
 * still waited on 429 retries. Now:
 *  - Enhanced API (/v0/addresses/...) is charged 100 credits, plain RPC 1 credit (Helius pricing).
 *  - HELIUS_DAILY_CREDITS (default 30 000 ≈ 900K/month) caps the day; 'bulk' work (wallet audits,
 *    discovery mining) may use only the first 60% so live smart-buy polling and curve holder checks keep a reserve.
 *  - "max usage reached" / 401 / 403 → all Helius calls fail fast for 60 min; a plain 429 → 60 s.
 */
const { db } = require('./db');
const { RateLimiter } = require('./rateLimiter');

const limiter = new RateLimiter(450);
const DAILY = Number(process.env.HELIUS_DAILY_CREDITS || 30000);
const BULK_SHARE = 0.6;
const COST = { enhanced: 100, rpc: 1 };

db.exec('CREATE TABLE IF NOT EXISTS helius_usage (day TEXT PRIMARY KEY, credits INTEGER NOT NULL DEFAULT 0, calls INTEGER NOT NULL DEFAULT 0)');
const dayKey = () => new Date().toISOString().slice(0, 10);
const getUsed = () => Number(db.prepare('SELECT credits FROM helius_usage WHERE day = ?').get(dayKey())?.credits || 0);
const addUsed = (credits) => db.prepare(`
  INSERT INTO helius_usage (day, credits, calls) VALUES (?, ?, 1)
  ON CONFLICT(day) DO UPDATE SET credits = credits + excluded.credits, calls = calls + 1
`).run(dayKey(), credits);

const state = { pausedUntil: 0, reason: '' };

class HeliusUnavailable extends Error {}

function canSpend(kind, priority) {
  if (Date.now() < state.pausedUntil) return `paused: ${state.reason}`;
  const used = getUsed();
  const cap = priority === 'bulk' ? DAILY * BULK_SHARE : DAILY;
  if (used + COST[kind] > cap) return `daily budget ${priority === 'bulk' ? 'for bulk work ' : ''}used (${used}/${Math.round(cap)})`;
  return null;
}

/** True when a call of this kind/priority would be allowed right now (lets callers skip whole blocks). */
function heliusAvailable(kind = 'enhanced', priority = 'live') {
  return canSpend(kind, priority) === null;
}

function trip(status, bodyText) {
  const hard = status === 401 || status === 403 || /max usage/i.test(bodyText || '');
  state.pausedUntil = Date.now() + (hard ? 60 : 1) * 60_000;
  state.reason = hard ? `HTTP ${status} ${String(bodyText || '').slice(0, 60)}` : 'HTTP 429 rate limited';
}

async function request(kind, priority, url, init) {
  const blocked = canSpend(kind, priority);
  if (blocked) throw new HeliusUnavailable(`helius ${blocked}`);
  return limiter.schedule(async () => {
    const again = canSpend(kind, priority);
    if (again) throw new HeliusUnavailable(`helius ${again}`);
    addUsed(COST[kind]);
    const res = await fetch(url, { ...init, signal: AbortSignal.timeout(15_000) });
    if (res.status === 429 || res.status === 401 || res.status === 403) {
      const text = await res.text().catch(() => '');
      trip(res.status, text);
      throw new HeliusUnavailable(`helius HTTP ${res.status}`);
    }
    if (!res.ok) throw new Error(`helius HTTP ${res.status}`);
    return res.json();
  });
}

/** Enhanced Transactions API GET (100 credits). */
function heliusEnhanced(url, priority = 'live') {
  return request('enhanced', priority, url, { headers: { accept: 'application/json' } });
}

/** JSON-RPC call (1 credit). Returns the full JSON-RPC response. */
function heliusRpc(apiKey, method, params, priority = 'live') {
  return request('rpc', priority, `https://mainnet.helius-rpc.com/?api-key=${encodeURIComponent(apiKey)}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params })
  });
}

function getHeliusStatus() {
  return {
    usedToday: getUsed(),
    dailyBudget: DAILY,
    paused: Date.now() < state.pausedUntil,
    pausedForMin: Math.max(0, Math.round((state.pausedUntil - Date.now()) / 60000)),
    reason: state.reason
  };
}

/** Book credits spent outside request() (websocket streaming is metered by data volume). */
function chargeHelius(credits) {
  if (credits > 0) addUsed(Math.round(credits));
}

module.exports = { heliusEnhanced, heliusRpc, heliusAvailable, getHeliusStatus, chargeHelius, HeliusUnavailable };
