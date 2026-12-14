'use strict';
/**
 * BNB Chain launchpads: every launch, curve trade and migration on flap.sh and four.meme, read straight from chain logs
 * over free RPC (PublicNode allows wide eth_getLogs ranges as long as an address is given). Statistics only, no Telegram.
 *
 * Measured 2026-12-12: flap.sh ~560 launches/h and ~2.6 migrations/h (800M tokens sold, 16 BNB → PancakeSwap V2 with
 * 200M tokens), about a third of them "instant" (curve bought out 0–60 s after creation, often in the create tx itself).
 * four.meme ~160 launches/h but only ~1 migration a day. Most of the BNB action is on flap.sh now.
 *
 * Same questions as the Solana side (curveWatch / instaWatch):
 *  - every migration: price path from the pool reserves for 24 h → X from the migration price (base rate);
 *  - instant migrations: who bought the curve (token Transfer logs between create and migration), how much they still
 *    hold, when they sold half / everything and at what X. Is there a 2–4x window before the curve buyer dumps?
 *  - tokens still on the curve: progress, buys/sells and volume, for a later pre-migration filter.
 */
const { db, addLog } = require('./db');

const RPC_MAIN = 'https://bsc-rpc.publicnode.com';
const RPC_ALT = 'https://bsc.publicnode.com';
const FLAP = '0xe2ce6ab80874fa9fa2aae65d277dd6b8e65c9de0'; // flap.sh Portal
const FOUR = '0x5c952063c7fc8610ffdb798152d69f0b9550762b'; // four.meme TokenManager2
const T = {
  flapCreate: '0x504e7f360b2e5fe33cbaaae4c593bc55305328341bf79009e43e0e3b7f699603', // TokenCreated(ts,creator,nonce,token,name,symbol,meta)
  flapBuy: '0xa800a2038683844fac66747f771bfdfae862eb28b16bcfa387afa9fbacce8ff7', // TokenBought(ts,token,buyer,amount,eth,fee,postPrice)
  flapSell: '0x03a4693e592f5e75dc7c136acb39b146d2b4966c0e509c34f362dee02b3b861a', // TokenSold(...)
  flapLaunch: '0x6e4f47630b8745b8cacbd44f42a8a33e7eea7cc08ef22fc7630f4f385784ff7d', // LaunchedToDEX(token,pool,amount,eth)
  flapQuote: '0x3ceb902d3c555c21c3415b6aa839104b18e4825b2f8324011ff979089a507a8c', // TokenQuoteSet(token,quote)
  flapProgress: '0x4c35e20d1e9bce377c7d9ec1572d934e46d62961f4da8af5beb8002d5906742d', // FlapTokenProgressChanged(token,progress)
  fourCreate: '0x396d5e902b675b032348d3d2e9517ee8f0c4a926603fbc075d3d282ff00cad20', // TokenCreate(creator,token,requestId,name,symbol,totalSupply,launchTime,launchFee)
  fourBuy: '0x7db52723a3b2cdd6164364b3b766e65e540d7be48ffa89582956d8eaebe62942', // TokenPurchase(token,account,price,amount,cost,fee,offers,funds)
  fourSell: '0x0a5575b3648bae2210cee56bf33254cc1ddfbc7bf637c0af2ac18b14fb1bae19', // TokenSale(...)
  fourLiq: '0xc18aa71171b358b706fe3dd345299685ba21a5316c66ffa9e319268b033c44b0', // LiquidityAdded(base,offers,quote,funds)
  transfer: '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
};

const WBNB = '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c';
const STABLES = new Set([
  '0x55d398326f99059ff775485246999027b3197955', // USDT
  '0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d', // USDC
  '0x8d0d000ee44948fc98c9b98a4fa4921476f08b0d', // USD1
  '0xc5f0f7b66764f6ec8c8dff7ba683102295e16409', // FDUSD
  '0x0782b6d8c4551b9760e74c0545a9bcd90bdc41e5' // lisUSD
]);
const BNB_USDT_PAIR = '0x16b9a82891338f9ba80e2d6970fdda79d1eb0dae'; // PancakeSwap V2 WBNB/USDT (token0 = USDT)
const CURVE_TOKENS = 800e6; // both platforms sell 800M of 1B on the curve, the rest goes to the pool
const INSTA_MAX_SEC = 60;
const TRACK_MS = 24 * 3600_000;
const BUYER_MIN_PCT = 2;
const MAX_BUYERS = 10; // on BNB the curve is usually bought by a swarm of sniper bots (3–6% each), not one wallet
const POLL_MS = 5000;
const MAX_RANGE = 500; // blocks per eth_getLogs (~4 min at 0.45 s/block)
const BACKFILL_MAX = 4000; // after a restart, catch up at most ~30 min

db.exec(`
  CREATE TABLE IF NOT EXISTS bsc_tokens (
    token TEXT PRIMARY KEY, platform TEXT, creator TEXT, symbol TEXT, name TEXT, quote TEXT,
    created_at INTEGER, created_block INTEGER, buys INTEGER DEFAULT 0, sells INTEGER DEFAULT 0, vol_quote REAL DEFAULT 0,
    progress REAL, max_progress REAL, last_trade_at INTEGER, migrated_at INTEGER, migrated_block INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_bsc_tokens_created ON bsc_tokens(created_at);
  CREATE TABLE IF NOT EXISTS bsc_migrations (
    token TEXT PRIMARY KEY, platform TEXT, symbol TEXT, name TEXT, creator TEXT, created_at INTEGER, created_block INTEGER,
    migrated_at INTEGER, migrated_block INTEGER, ttm_sec REAL, insta INTEGER DEFAULT 0, pool TEXT, quote TEXT, quote_usd REAL,
    base_is_token0 INTEGER, decimals_base INTEGER, decimals_quote INTEGER, supply REAL, mig_price REAL,
    setup_at INTEGER, setup_err TEXT, invalid TEXT,
    buyers_json TEXT, buyer_bought_pct REAL, buyer_hold_pct REAL, dev_hold_pct REAL,
    buyer_half_at INTEGER, buyer_half_mcap REAL, buyer_out_at INTEGER, buyer_out_mcap REAL,
    first_mcap REAL, first_at INTEGER, first_quote REAL, cur_mcap REAL, cur_quote REAL,
    peak_mcap REAL, peak_at INTEGER, min_after_peak REAL, last_checked INTEGER, done INTEGER DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_bsc_mig_at ON bsc_migrations(migrated_at);
  CREATE TABLE IF NOT EXISTS bsc_path (
    token TEXT NOT NULL, ts INTEGER NOT NULL, mcap REAL, quote_liq REAL, buyer_pct REAL, dev_pct REAL,
    PRIMARY KEY (token, ts)
  ) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS bsc_feed_hourly (
    hour INTEGER NOT NULL, platform TEXT NOT NULL, creates INTEGER DEFAULT 0, migrations INTEGER DEFAULT 0, trades INTEGER DEFAULT 0,
    PRIMARY KEY (hour, platform)
  ) WITHOUT ROWID;
`);

// ---------------------------------------------------------------- RPC
let rpcId = 0;
async function post(url, body, timeoutMs = 15000) {
  const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(timeoutMs) });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}
async function rpc(method, params) {
  let lastErr;
  for (const url of [RPC_MAIN, RPC_ALT]) {
    try {
      const j = await post(url, { jsonrpc: '2.0', id: ++rpcId, method, params });
      if (j.error) throw new Error(`${method}: ${j.error.message || JSON.stringify(j.error)}`);
      return j.result;
    } catch (e) { lastErr = e; }
  }
  throw lastErr;
}
/** JSON-RPC batch of eth_call: [[to, data], ...] → array of hex results (null on revert). */
async function calls(list) {
  const out = [];
  for (let i = 0; i < list.length; i += 40) {
    const chunk = list.slice(i, i + 40);
    const body = chunk.map(([to, data], k) => ({ jsonrpc: '2.0', id: k, method: 'eth_call', params: [{ to, data }, 'latest'] }));
    let res;
    try { res = await post(RPC_MAIN, body); } catch { res = await post(RPC_ALT, body); }
    const byId = new Map((Array.isArray(res) ? res : []).map((r) => [r.id, r]));
    for (let k = 0; k < chunk.length; k++) { const r = byId.get(k); out.push(r && !r.error && r.result && r.result !== '0x' ? r.result : null); }
  }
  return out;
}

// ---------------------------------------------------------------- ABI helpers
const words = (d) => (d && d.length > 2 ? d.slice(2).match(/.{64}/g) || [] : []);
const addrW = (w) => '0x' + String(w || '').slice(24).toLowerCase();
const bigW = (w) => (w ? BigInt('0x' + w) : 0n);
const num18 = (w, dec = 18) => Number(bigW(w)) / 10 ** dec;
function strAt(ws, offWord) {
  try {
    const i = Number(bigW(offWord)) / 32;
    const len = Number(bigW(ws[i]));
    return Buffer.from(ws.slice(i + 1, i + 1 + Math.ceil(len / 32)).join(''), 'hex').subarray(0, len).toString('utf8').replace(/\0/g, '').slice(0, 60);
  } catch { return ''; }
}
const pad = (a) => String(a).toLowerCase().replace(/^0x/, '').padStart(64, '0');
const SEL = { balanceOf: '0x70a08231', getReserves: '0x0902f1ac', token0: '0x0dfe1681', token1: '0xd21220a7', decimals: '0x313ce567', totalSupply: '0x18160ddd', symbol: '0x95d89b41', name: '0x06fdde03' };
const decodeStr = (hex) => { try { const w = words(hex); return strAt(w, w[0]); } catch { return ''; } };

// ---------------------------------------------------------------- prices
let bnbUsdCache = { v: 0, at: 0 };
async function bnbUsd() {
  if (Date.now() - bnbUsdCache.at < 60_000 && bnbUsdCache.v) return bnbUsdCache.v;
  try {
    const [r] = await calls([[BNB_USDT_PAIR, SEL.getReserves]]);
    const w = words(r);
    const v = num18(w[0]) / num18(w[1]); // token0 = USDT, token1 = WBNB
    if (v > 50 && v < 50000) bnbUsdCache = { v, at: Date.now() };
  } catch { /* keep old */ }
  return bnbUsdCache.v;
}
const quoteUsdCache = new Map(); // quote addr -> { v, at }
function quoteUsdSync(quote) {
  const q = String(quote || '').toLowerCase();
  if (!q || q === WBNB || /^0x0+$/.test(q)) return bnbUsdCache.v || null;
  if (STABLES.has(q)) return 1;
  const cached = quoteUsdCache.get(q);
  if (cached && cached.v > 0) return cached.v;
  return null;
}
async function resolveQuoteUsd(quote) {
  const q = String(quote || '').toLowerCase();
  if (!q || q === WBNB || /^0x0+$/.test(q)) return (await bnbUsd()) || null;
  if (STABLES.has(q)) return 1;
  const cached = quoteUsdCache.get(q);
  if (cached && Date.now() - cached.at < 15 * 60_000) return cached.v;
  try {
    const res = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${q}`, { signal: AbortSignal.timeout(8000) });
    if (res.ok) {
      const { sanitizeDexPair, effectivePairLiqUsd } = require('./providers');
      const j = await res.json();
      const bscPairs = (j?.pairs || [])
        .filter((p) => p?.chainId === 'bsc' && Number(p?.priceUsd) > 0)
        .map((p) => sanitizeDexPair(p))
        .filter((p) => !p._suspectPrice);
      bscPairs.sort((a, b) => effectivePairLiqUsd(b) - effectivePairLiqUsd(a));
      const price = Number(bscPairs[0]?.priceUsd || 0);
      if (price > 0) {
        quoteUsdCache.set(q, { v: price, at: Date.now() });
        return price;
      }
    }
  } catch { /* ignore */ }
  quoteUsdCache.set(q, { v: cached?.v || null, at: Date.now() });
  return cached?.v || null;
}
async function backfillQuoteUsd() {
  const missing = db.prepare('SELECT DISTINCT quote FROM bsc_migrations WHERE quote_usd IS NULL AND quote IS NOT NULL LIMIT 15').all();
  for (const { quote } of missing) {
    const usd = await resolveQuoteUsd(quote);
    if (usd > 0) db.prepare('UPDATE bsc_migrations SET quote_usd = ? WHERE quote = ? AND quote_usd IS NULL').run(usd, quote);
  }
}

// ---------------------------------------------------------------- feed state
const st = {
  lastBlock: 0, lastPollAt: 0, lastOkAt: 0, headBlock: 0, blockSec: 0.45, lastHead: null, err: null,
  flapCreates: [], fourCreates: [], // timestamps, last hour (for the feed line)
  young: new Map() // token → { platform, creator, block, at } for tokens < 10 min, to compute ttm without a DB read
};
const getState = db.prepare("SELECT value FROM settings WHERE key = 'bscCurveLastBlock'");
const setState = db.prepare("INSERT INTO settings (key, value) VALUES ('bscCurveLastBlock', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value");

const qIns = db.prepare(`INSERT OR IGNORE INTO bsc_tokens (token, platform, creator, symbol, name, quote, created_at, created_block, progress, max_progress)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0)`);
const qTrade = db.prepare(`UPDATE bsc_tokens SET buys = buys + ?, sells = sells + ?, vol_quote = vol_quote + ?, last_trade_at = ?,
  progress = COALESCE(?, progress), max_progress = MAX(COALESCE(max_progress, 0), COALESCE(?, 0)) WHERE token = ?`);
const qProg = db.prepare('UPDATE bsc_tokens SET progress = ?, max_progress = MAX(COALESCE(max_progress, 0), ?) WHERE token = ?');
// tokens launched before we started listening still trade and migrate: keep a stub row (no launch time) so they show up
const qStub = db.prepare('INSERT OR IGNORE INTO bsc_tokens (token, platform, progress, max_progress) VALUES (?, ?, 0, 0)');
function upsert(stmt, platform, args) {
  const token = args[args.length - 1];
  if (stmt.run(...args).changes === 0) { qStub.run(token, platform); stmt.run(...args); }
}
const qQuote = db.prepare('UPDATE bsc_tokens SET quote = ? WHERE token = ?');
const qMig = db.prepare('UPDATE bsc_tokens SET migrated_at = ?, migrated_block = ?, progress = 100, max_progress = 100 WHERE token = ?');
const qTok = db.prepare('SELECT * FROM bsc_tokens WHERE token = ?');
const qHour = db.prepare(`INSERT INTO bsc_feed_hourly (hour, platform, creates, migrations, trades) VALUES (?, ?, ?, ?, ?)
  ON CONFLICT(hour, platform) DO UPDATE SET creates = creates + excluded.creates, migrations = migrations + excluded.migrations, trades = trades + excluded.trades`);

async function poll() {
  const head = parseInt(await rpc('eth_blockNumber', []), 16);
  st.headBlock = head;
  const safeHead = head - 2;
  if (!st.lastBlock) {
    const saved = Number(getState.get()?.value || 0);
    st.lastBlock = saved && safeHead - saved < BACKFILL_MAX ? saved : safeHead - 200;
  }
  if (safeHead <= st.lastBlock) return;
  const from = st.lastBlock + 1;
  const to = Math.min(safeHead, from + MAX_RANGE - 1);
  const [logs, hdr] = await Promise.all([
    rpc('eth_getLogs', [{ address: [FLAP, FOUR], fromBlock: '0x' + from.toString(16), toBlock: '0x' + to.toString(16) }]),
    rpc('eth_getBlockByNumber', ['0x' + to.toString(16), false])
  ]);
  const toTs = parseInt(hdr.timestamp, 16) * 1000;
  if (st.lastHead && to > st.lastHead.block) {
    const est = (toTs - st.lastHead.ts) / 1000 / (to - st.lastHead.block);
    if (est > 0.1 && est < 5) st.blockSec = st.blockSec * 0.8 + est * 0.2;
  }
  st.lastHead = { block: to, ts: toTs };
  const tsOf = (blk) => Math.round(toTs - (to - blk) * st.blockSec * 1000);
  const migrations = [];
  const hourAgg = new Map();
  const bump = (platform, at, k) => {
    const h = Math.floor(at / 3600_000) * 3600_000;
    const key = h + '|' + platform;
    const a = hourAgg.get(key) || { h, platform, creates: 0, migrations: 0, trades: 0 };
    a[k]++; hourAgg.set(key, a);
  };
  db.exec('BEGIN');
  try {
    for (const lg of logs || []) {
      const t0 = lg.topics?.[0];
      const blk = parseInt(lg.blockNumber, 16);
      const w = words(lg.data);
      const emitter = String(lg.address).toLowerCase();
      if (emitter === FLAP) {
        if (t0 === T.flapCreate) {
          const at = Number(bigW(w[0])) * 1000 || tsOf(blk);
          const token = addrW(w[3]);
          qIns.run(token, 'flap', addrW(w[1]), strAt(w, w[5]), strAt(w, w[4]), WBNB, at, blk);
          st.young.set(token, { platform: 'flap', creator: addrW(w[1]), block: blk, at });
          st.flapCreates.push(at); bump('flap', at, 'creates');
        } else if (t0 === T.flapBuy || t0 === T.flapSell) {
          const buy = t0 === T.flapBuy;
          const at = Number(bigW(w[0])) * 1000 || tsOf(blk);
          upsert(qTrade, 'flap', [buy ? 1 : 0, buy ? 0 : 1, num18(w[4]), at, null, null, addrW(w[1])]);
          bump('flap', at, 'trades');
        } else if (t0 === T.flapLaunch) {
          migrations.push({ platform: 'flap', token: addrW(w[0]), pool: addrW(w[1]), amount: num18(w[2]), funds: num18(w[3]), block: blk, at: tsOf(blk), tx: lg.transactionHash });
        } else if (t0 === T.flapProgress) {
          const p = Number(bigW(w[1])) / 1e16; // 1e18 = 100%
          if (Number.isFinite(p)) upsert(qProg, 'flap', [Math.min(100, p), Math.min(100, p), addrW(w[0])]);
        } else if (t0 === T.flapQuote) {
          const q = addrW(w[1]);
          qQuote.run(/^0x0+$/.test(q) ? WBNB : q, addrW(w[0]));
        }
      } else if (emitter === FOUR) {
        if (t0 === T.fourCreate) {
          const at = tsOf(blk);
          const token = addrW(w[1]);
          qIns.run(token, 'four', addrW(w[0]), strAt(w, w[4]), strAt(w, w[3]), null, at, blk);
          st.young.set(token, { platform: 'four', creator: addrW(w[0]), block: blk, at });
          st.fourCreates.push(at); bump('four', at, 'creates');
        } else if (t0 === T.fourBuy || t0 === T.fourSell) {
          const buy = t0 === T.fourBuy;
          const at = tsOf(blk);
          const offers = num18(w[6]);
          const prog = Math.max(0, Math.min(100, (1 - offers / CURVE_TOKENS) * 100));
          upsert(qTrade, 'four', [buy ? 1 : 0, buy ? 0 : 1, num18(w[4]), at, prog, prog, addrW(w[0])]);
          bump('four', at, 'trades');
        } else if (t0 === T.fourLiq) {
          const q = addrW(w[2]);
          migrations.push({ platform: 'four', token: addrW(w[0]), pool: null, quote: /^0x0+$/.test(q) ? WBNB : q, amount: num18(w[1]), funds: num18(w[3]), block: blk, at: tsOf(blk), tx: lg.transactionHash });
        }
      }
    }
    for (const m of migrations) { qMig.run(m.at, m.block, m.token); bump(m.platform, m.at, 'migrations'); }
    for (const a of hourAgg.values()) qHour.run(a.h, a.platform, a.creates, a.migrations, a.trades);
    setState.run(String(to));
    db.exec('COMMIT');
  } catch (e) {
    try { db.exec('ROLLBACK'); } catch { /* none */ }
    throw e;
  }
  st.lastBlock = to;
  st.lastOkAt = Date.now();
  const hourAgo = Date.now() - 3600_000;
  st.flapCreates = st.flapCreates.filter((x) => x > hourAgo);
  st.fourCreates = st.fourCreates.filter((x) => x > hourAgo);
  for (const [k, v] of st.young) if (v.block < to - 1400) st.young.delete(k);
  for (const m of migrations) await onMigration(m).catch((e) => addLog('bsc-curve', `миграция ${m.token}: ${e.message}`, 'warn'));
}

// ---------------------------------------------------------------- migrations
const qMigIns = db.prepare(`INSERT OR IGNORE INTO bsc_migrations (token, platform, symbol, name, creator, created_at, created_block, migrated_at, migrated_block, ttm_sec, insta, pool, quote, mig_price)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
const qMigGet = db.prepare('SELECT * FROM bsc_migrations WHERE token = ?');

/** four.meme LiquidityAdded doesn't name the pair: find it in the tx receipt (PancakeSwap V2 factory PairCreated / Sync). */
async function poolFromTx(txHash, token) {
  const rc = await rpc('eth_getTransactionReceipt', [txHash]);
  const pc = (rc?.logs || []).find((l) => l.topics?.[0] === '0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9'
    && (addrW(l.topics[1].slice(2)) === token || addrW(l.topics[2].slice(2)) === token));
  if (pc) return addrW(words(pc.data)[0]);
  // pair already existed: the V2 Mint event comes from the pair itself
  const mint = (rc?.logs || []).find((l) => l.topics?.[0] === '0x4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6fef26394f4c03821c4f');
  return mint ? String(mint.address).toLowerCase() : null;
}

async function onMigration(m) {
  const t = qTok.get(m.token);
  const y = st.young.get(m.token);
  const createdBlock = t?.created_block || y?.block || null;
  const ttm = createdBlock ? (m.block - createdBlock) * st.blockSec : null;
  const insta = ttm != null && ttm <= INSTA_MAX_SEC ? 1 : 0;
  const pool = m.pool || await poolFromTx(m.tx, m.token).catch(() => null);
  const migPrice = m.amount > 0 ? m.funds / m.amount : null; // quote per token at the moment liquidity was added
  qMigIns.run(m.token, m.platform, t?.symbol || '', t?.name || '', t?.creator || y?.creator || null, t?.created_at || y?.at || null, createdBlock,
    m.at, m.block, ttm, insta, pool, m.quote || t?.quote || null, migPrice);
  await setup(m.token).catch((e) => db.prepare('UPDATE bsc_migrations SET setup_err = ? WHERE token = ?').run(String(e.message || e).slice(0, 120), m.token));
}

async function setup(token) {
  const r = qMigGet.get(token);
  if (!r || r.setup_at) return;
  if (!r.pool) throw new Error('пул не найден');
  const [t0, t1, supplyHex, decHex, symHex, nameHex] = await calls([
    [r.pool, SEL.token0], [r.pool, SEL.token1], [token, SEL.totalSupply], [token, SEL.decimals], [token, SEL.symbol], [token, SEL.name]
  ]);
  const a0 = addrW(words(t0)[0]); const a1 = addrW(words(t1)[0]);
  const baseIs0 = a0 === token ? 1 : a1 === token ? 0 : null;
  if (baseIs0 == null) throw new Error('пул не того токена');
  const quote = baseIs0 ? a1 : a0;
  const [qDecHex] = await calls([[quote, SEL.decimals]]);
  const decBase = decHex ? Number(bigW(words(decHex)[0])) : 18;
  const decQuote = qDecHex ? Number(bigW(words(qDecHex)[0])) : 18;
  const supply = supplyHex ? Number(bigW(words(supplyHex)[0])) / 10 ** decBase : 1e9;
  await bnbUsd();
  const symbol = r.symbol || decodeStr(symHex);
  const name = r.name || decodeStr(nameHex);

  let buyersJson = null; let boughtPct = null;
  if (r.insta && r.created_block) {
    // who received tokens from the curve between creation and migration (Transfer logs of this token only)
    const logs = await rpc('eth_getLogs', [{ address: token, topics: [T.transfer], fromBlock: '0x' + r.created_block.toString(16), toBlock: '0x' + (r.migrated_block + 1).toString(16) }]);
    const skip = new Set([FLAP, FOUR, r.pool, token, '0x0000000000000000000000000000000000000000', '0x000000000000000000000000000000000000dead']);
    const net = new Map();
    for (const l of logs || []) {
      if (l.topics.length < 3) continue;
      const from = addrW(l.topics[1].slice(2)); const to = addrW(l.topics[2].slice(2));
      const amt = Number(bigW(words(l.data)[0])) / 10 ** decBase;
      if (!skip.has(to)) net.set(to, (net.get(to) || 0) + amt);
      if (!skip.has(from)) net.set(from, (net.get(from) || 0) - amt);
    }
    const base = Math.max(supply, 1e9);
    const list = [...net.entries()].filter(([, v]) => v > 0).sort((p, q) => q[1] - p[1])
      .map(([addr, v]) => ({ addr, bought: v, pct: (v / base) * 100, dev: addr === r.creator }));
    const big = list.filter((e) => e.pct >= BUYER_MIN_PCT).slice(0, MAX_BUYERS);
    if (r.creator && !big.some((e) => e.addr === r.creator)) {
      const d = list.find((e) => e.addr === r.creator);
      big.push({ addr: r.creator, bought: d?.bought || 0, pct: d?.pct || 0, dev: true, devOnly: true });
    }
    // wallet type and activity: contract (bot/router) or EOA, nonce = outgoing tx count
    const info = await Promise.all(big.map(async (e) => {
      const [code, nonce] = await Promise.all([rpc('eth_getCode', [e.addr, 'latest']).catch(() => null), rpc('eth_getTransactionCount', [e.addr, 'latest']).catch(() => null)]);
      return { contract: code && code !== '0x', txs: nonce != null ? parseInt(nonce, 16) : null };
    }));
    big.forEach((e, i) => { e.contract = info[i].contract; e.txs = info[i].txs; e.big = !e.devOnly; });
    buyersJson = JSON.stringify(big);
    boughtPct = big.filter((e) => e.big).reduce((s, e) => s + e.pct, 0);
    const top = big.find((e) => e.big);
    addLog('bsc-curve', `Мгновенная миграция ${r.platform}: $${symbol} за ${Math.round(r.ttm_sec)} с, ${top ? `${top.dev ? 'сам дев' : 'покупатель'} взял ${top.pct.toFixed(0)}%` : 'крупных покупателей нет'}`, 'info');
  }
  const resolvedQuoteUsd = await resolveQuoteUsd(quote);
  db.prepare(`UPDATE bsc_migrations SET setup_at = ?, setup_err = NULL, symbol = ?, name = ?, quote = ?, quote_usd = ?, base_is_token0 = ?, decimals_base = ?, decimals_quote = ?,
    supply = ?, buyers_json = ?, buyer_bought_pct = ? WHERE token = ?`)
    .run(Date.now(), symbol, name, quote, resolvedQuoteUsd, baseIs0, decBase, decQuote, supply, buyersJson, boughtPct, token);
  await tick([token]);
}

// ---------------------------------------------------------------- price / holder tracking
const pathLast = new Map();
const dueMs = (age) => (age < 10 * 60_000 ? 10_000 : age < 30 * 60_000 ? 20_000 : age < 2 * 3600_000 ? 60_000 : age < 6 * 3600_000 ? 300_000 : 900_000);

async function tick(only = null) {
  const now = Date.now();
  const rows = only
    ? only.map((t) => qMigGet.get(t)).filter((r) => r && r.setup_at && !r.done)
    : db.prepare('SELECT * FROM bsc_migrations WHERE done = 0 AND setup_at IS NOT NULL').all()
      .filter((r) => now - Number(r.last_checked || 0) >= dueMs(now - r.migrated_at));
  if (!rows.length) return;
  const reqs = []; const plan = [];
  for (const r of rows) {
    const buyers = JSON.parse(r.buyers_json || '[]');
    const holders = [...new Set(buyers.map((e) => e.addr))];
    plan.push({ r, buyers, holders, at: reqs.length });
    reqs.push([r.pool, SEL.getReserves]);
    for (const h of holders) reqs.push([r.token, SEL.balanceOf + pad(h)]);
  }
  const res = await calls(reqs);
  const upd = db.prepare(`UPDATE bsc_migrations SET first_mcap = ?, first_at = ?, first_quote = ?, cur_mcap = ?, cur_quote = ?, peak_mcap = ?, peak_at = ?, min_after_peak = ?,
    buyer_hold_pct = ?, dev_hold_pct = ?, buyer_half_at = ?, buyer_half_mcap = ?, buyer_out_at = ?, buyer_out_mcap = ?, invalid = ?, last_checked = ?, done = ? WHERE token = ?`);
  const ins = db.prepare('INSERT OR REPLACE INTO bsc_path (token, ts, mcap, quote_liq, buyer_pct, dev_pct) VALUES (?, ?, ?, ?, ?, ?)');
  for (const p of plan) {
    const { r } = p;
    const rw = words(res[p.at]);
    if (rw.length < 2) { db.prepare('UPDATE bsc_migrations SET last_checked = ? WHERE token = ?').run(now, r.token); continue; }
    const res0 = Number(bigW(rw[0])); const res1 = Number(bigW(rw[1]));
    const baseRaw = r.base_is_token0 ? res0 : res1; const quoteRaw = r.base_is_token0 ? res1 : res0;
    const baseAmt = baseRaw / 10 ** r.decimals_base; const quoteAmt = quoteRaw / 10 ** r.decimals_quote;
    const supply = Number(r.supply || 1e9);
    const mcap = baseAmt > 0 ? (quoteAmt / baseAmt) * supply : 0;
    const base = Math.max(supply, 1e9);
    const bal = new Map(p.holders.map((h, i) => [h, Number(bigW(words(res[p.at + 1 + i])[0])) / 10 ** r.decimals_base]));
    const bigOnes = p.buyers.filter((e) => e.big);
    const bought = bigOnes.reduce((s, e) => s + e.bought, 0);
    const holdNow = bigOnes.reduce((s, e) => s + (bal.get(e.addr) || 0), 0);
    const buyerPct = bigOnes.length ? (holdNow / base) * 100 : null;
    const dev = p.buyers.find((e) => e.dev);
    const devPct = dev ? ((bal.get(dev.addr) || 0) / base) * 100 : null;
    // X is counted from the migration price (exact, from the launchpad's event: quote added / tokens added), i.e. what
    // buying right at migration would have cost; the first pool read is the fallback
    const migMcap = Number(r.mig_price) > 0 ? Number(r.mig_price) * supply : 0;
    const first = r.first_mcap || migMcap || mcap;
    const firstAt = r.first_at || now;
    const firstQuote = r.first_quote || quoteAmt;
    const prevPeak = Number(r.peak_mcap || first);
    const peak = Math.max(prevPeak, mcap);
    const peakAt = mcap > prevPeak ? now : (r.peak_at || r.migrated_at);
    const minAfter = mcap > prevPeak ? mcap : Math.min(Number(r.min_after_peak || mcap), mcap);
    let halfAt = r.buyer_half_at; let halfM = r.buyer_half_mcap; let outAt = r.buyer_out_at; let outM = r.buyer_out_mcap;
    if (bought > 0) {
      if (!halfAt && holdNow <= bought * 0.5) { halfAt = now; halfM = mcap; }
      if (!outAt && holdNow <= bought * 0.05) { outAt = now; outM = mcap; }
    }
    let invalid = r.invalid;
    if (!r.first_at && supply > 0 && baseAmt / supply < 0.05) invalid = `в пуле ${((baseAmt / supply) * 100).toFixed(1)}% токенов`;
    const age = now - r.migrated_at;
    const dead = age > 30 * 60_000 && quoteAmt < firstQuote * 0.05;
    const done = age > TRACK_MS || dead || invalid ? 1 : 0;
    upd.run(first, firstAt, firstQuote, mcap, quoteAmt, peak, peakAt, minAfter, buyerPct, devPct, halfAt, halfM, outAt, outM, invalid || null, now, done, r.token);
    const last = pathLast.get(r.token);
    const holdChanged = last && (Math.abs((buyerPct ?? 0) - (last.b ?? 0)) > 0.5 || Math.abs((devPct ?? 0) - (last.d ?? 0)) > 0.5);
    if (!last || now - last.ts >= 60_000 || Math.abs(mcap / (last.m || mcap) - 1) >= 0.01 || holdChanged || done) {
      ins.run(r.token, now, mcap, quoteAmt, buyerPct, devPct);
      pathLast.set(r.token, { ts: now, m: mcap, b: buyerPct, d: devPct });
    }
    if (done) pathLast.delete(r.token);
  }
}

async function retrySetups() {
  const rows = db.prepare('SELECT token FROM bsc_migrations WHERE setup_at IS NULL AND migrated_at > ?').all(Date.now() - 30 * 60_000);
  for (const r of rows) {
    try {
      const m = qMigGet.get(r.token);
      if (!m.pool) continue;
      await setup(r.token);
    } catch (e) {
      db.prepare('UPDATE bsc_migrations SET setup_err = ? WHERE token = ?').run(String(e.message || e).slice(0, 120), r.token);
    }
  }
}

/** Name/symbol for stub rows that got far enough on the curve to be shown. */
async function fillMeta() {
  const rows = db.prepare("SELECT token FROM bsc_tokens WHERE (symbol IS NULL OR symbol = '') AND max_progress >= 40 LIMIT 20").all();
  if (!rows.length) return;
  const res = await calls(rows.flatMap((r) => [[r.token, SEL.symbol], [r.token, SEL.name]]));
  const upd = db.prepare('UPDATE bsc_tokens SET symbol = ?, name = ? WHERE token = ?');
  rows.forEach((r, i) => upd.run(decodeStr(res[i * 2]) || '?', decodeStr(res[i * 2 + 1]) || '', r.token));
}

function prune() {
  const now = Date.now();
  db.prepare('DELETE FROM bsc_tokens WHERE created_at < ? AND migrated_at IS NULL').run(now - 48 * 3600_000);
  db.prepare('DELETE FROM bsc_tokens WHERE created_at IS NULL AND migrated_at IS NULL AND COALESCE(last_trade_at, 0) < ?').run(now - 48 * 3600_000);
  db.prepare('DELETE FROM bsc_path WHERE ts < ?').run(now - 30 * 86400_000);
  db.prepare('DELETE FROM bsc_feed_hourly WHERE hour < ?').run(now - 30 * 86400_000);
}

// ---------------------------------------------------------------- snapshot
function getBscCurveSnapshot(now = Date.now()) {
  const usdNow = (q) => quoteUsdSync(q);
  const view = (r) => {
    const first = Number(r.first_mcap || 0);
    const usd = Number(r.quote_usd || usdNow(r.quote) || 0) || null;
    const x = (v) => (first > 0 && v ? Number((v / first).toFixed(2)) : null);
    const min = (t) => (t ? Math.round((t - r.migrated_at) / 60000) : null);
    const buyers = JSON.parse(r.buyers_json || '[]').filter((e) => e.big);
    const toUsd = (v) => (usd && v ? v * usd : null);
    return {
      chain: 'bsc', mint: r.token, platform: r.platform, symbol: r.symbol || '', name: r.name || '', migratedAt: r.migrated_at, ttmSec: r.ttm_sec, insta: r.insta === 1,
      quoteSym: r.quote === WBNB ? 'BNB' : STABLES.has(r.quote) ? 'USD' : r.quote ? 'другой' : null,
      firstMcap: toUsd(first), peakMcap: toUsd(r.peak_mcap), curMcap: toUsd(r.cur_mcap),
      peakX: x(r.peak_mcap), peakMin: min(r.peak_at), curX: x(r.cur_mcap),
      boughtPct: r.buyer_bought_pct, holdPct: r.buyer_hold_pct, devHoldPct: r.dev_hold_pct,
      buyersN: buyers.length, buyerIsDev: buyers[0]?.dev === true, buyerTxs: buyers[0]?.txs ?? null, buyerContract: buyers[0]?.contract === true,
      halfMin: min(r.buyer_half_at), halfX: x(r.buyer_half_mcap), outMin: min(r.buyer_out_at), outX: x(r.buyer_out_mcap),
      done: r.done === 1, err: r.setup_err || null, invalid: r.invalid || null,
      bigSupply: Number(r.supply || 1e9) > 1e9 * 1.01, supplyB: Number((Number(r.supply || 1e9) / 1e9).toFixed(2))
    };
  };
  const med = (a) => { const s = a.filter((v) => v != null).sort((p, q) => p - q); return s.length ? s[Math.floor(s.length / 2)] : null; };
  const statsOf = (finAll) => {
    const fin = finAll.filter((t) => !t.bigSupply && !t.invalid);
    const n = fin.length;
    const pct = (f) => (n ? Math.round((fin.filter(f).length / n) * 100) : 0);
    return {
      finished: n, excluded: finAll.length - n,
      pct2x: pct((t) => t.peakX >= 2), pct3x: pct((t) => t.peakX >= 3), pct4x: pct((t) => t.peakX >= 4), pct5x: pct((t) => t.peakX >= 5),
      medPeakX: med(fin.map((t) => t.peakX)), medPeakMin: med(fin.map((t) => t.peakMin)),
      pctPeakBeforeBuyerOut: pct((t) => t.outMin != null && t.peakMin != null && t.peakMin <= t.outMin),
      medHalfX: med(fin.map((t) => t.halfX)), medHalfMin: med(fin.map((t) => t.halfMin))
    };
  };
  const all = db.prepare('SELECT * FROM bsc_migrations WHERE migrated_at >= ? ORDER BY migrated_at DESC LIMIT 60').all(now - 24 * 3600_000).map(view);
  const finAll = db.prepare('SELECT * FROM bsc_migrations WHERE done = 1 AND first_mcap > 0').all().map(view);
  const instaList = db.prepare('SELECT * FROM bsc_migrations WHERE insta = 1 AND migrated_at >= ? ORDER BY migrated_at DESC LIMIT 40').all(now - 24 * 3600_000).map(view);
  const cnt = (sql, ...a) => db.prepare(sql).get(...a).c;
  const hour = (p, k) => db.prepare(`SELECT COALESCE(SUM(${k}), 0) AS c FROM bsc_feed_hourly WHERE platform = ? AND hour >= ?`).get(p, now - 24 * 3600_000).c;
  const live = db.prepare(`SELECT * FROM bsc_tokens WHERE migrated_at IS NULL AND progress >= 50 AND last_trade_at >= ? ORDER BY progress DESC LIMIT 15`).all(now - 15 * 60_000)
    .map((t) => ({
      chain: 'bsc', mint: t.token, platform: t.platform, symbol: t.symbol, name: t.name, progress: t.progress, ageMin: t.created_at ? Math.round((now - t.created_at) / 60000) : null,
      buys: t.buys, sells: t.sells, vol: t.vol_quote, volSym: t.platform === 'four' ? '' : (t.quote === WBNB || !t.quote ? 'BNB' : STABLES.has(t.quote) ? 'USD' : '')
    }));
  return {
    updatedAt: now,
    feed: {
      ok: now - st.lastOkAt < 90_000, lagSec: st.headBlock && st.lastBlock ? Math.round((st.headBlock - st.lastBlock) * st.blockSec) : null, err: st.err,
      createsLastHour: { flap: st.flapCreates.length, four: st.fourCreates.length },
      day: {
        flap: { creates: hour('flap', 'creates'), migrations: hour('flap', 'migrations') },
        four: { creates: hour('four', 'creates'), migrations: hour('four', 'migrations') }
      },
      onCurveNow: live.length, bnbUsd: Math.round(bnbUsdCache.v || 0)
    },
    migrations: {
      stats: { ...statsOf(finAll), tracked: cnt('SELECT COUNT(*) AS c FROM bsc_migrations'), last24h: all.length, insta24h: all.filter((t) => t.insta).length },
      list: all
    },
    insta: {
      stats: { ...statsOf(finAll.filter((t) => t.insta)), tracked: cnt('SELECT COUNT(*) AS c FROM bsc_migrations WHERE insta = 1') },
      list: instaList
    },
    live
  };
}

// ---------------------------------------------------------------- loop
let timer = null; let tickTimer = null; let busy = false; let tickBusy = false; let lastPrune = 0; let lastRetry = 0;
function startBscCurve() {
  if (timer) return;
  const loop = async () => {
    if (busy) return;
    busy = true;
    try {
      // catch up in several ranges when behind
      for (let i = 0; i < 8; i++) {
        const before = st.lastBlock;
        await poll();
        st.err = null;
        if (st.lastBlock === before || st.headBlock - 2 - st.lastBlock < 5) break;
      }
      if (Date.now() - lastRetry > 30_000) { lastRetry = Date.now(); await retrySetups(); }
      if (Date.now() - lastPrune > 3600_000) { lastPrune = Date.now(); prune(); }
    } catch (e) {
      st.err = String(e.message || e).slice(0, 120);
    } finally { busy = false; }
  };
  timer = setInterval(loop, POLL_MS);
  tickTimer = setInterval(async () => {
    if (tickBusy) return;
    tickBusy = true;
    try { await bnbUsd(); await tick(); await fillMeta(); } catch { /* next round */ } finally { tickBusy = false; }
  }, 5000);
  backfillQuoteUsd().catch(() => {});
  loop();
}
function stopBscCurve() { if (timer) clearInterval(timer); if (tickTimer) clearInterval(tickTimer); timer = null; tickTimer = null; }

module.exports = { startBscCurve, stopBscCurve, getBscCurveSnapshot, poll, tick, setup, onMigration, fillMeta, rpc, calls, bnbUsd, resolveQuoteUsd, backfillQuoteUsd, _state: st };
