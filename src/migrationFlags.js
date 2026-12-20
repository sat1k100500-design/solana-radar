'use strict';

/**
 * Migration profile flags — statistics only (no Telegram, no scoring).
 *
 * From the 2026-12-16 runner study (2,610 valid pump.fun migrations, 12-09..12-15, X from the migration price):
 *  - hot theme: the name shares a word with an EARLIER migration that already made >=5x (its peak happened before
 *    this migration, within 48h) → 12.2% did >=5x vs 6.5% (10x: 4.7% vs 1.5%), stable in both halves of the week;
 *  - junk: curve buy share <55% in the last hour (1.3% runners), average curve trade <$3 = wash bots (0.3%),
 *    dev buy 0.01–0.5 SOL on a normal migration (1.6%), −90% in the first 5 min (0 of 203), serial creator
 *    (>=20 launches in 72h), metadata via uxento;
 *  - early dump: already below 0.8x of the migration price at the first check (~2 min) → 0.7% runners, half of all.
 * Flags are written once at the first post-migration check; old rows are backfilled with the same no-look-ahead rules.
 */

const { db } = require('./db');

try { db.exec('CREATE INDEX IF NOT EXISTS idx_curve_tokens_creator ON curve_tokens(creator)'); } catch { /* table may not exist yet */ }
for (const col of ['hot_theme TEXT', 'junk TEXT', 'early_dump INTEGER', 'flags_at INTEGER', 'buy_share REAL', 'avg_trade REAL', 'peak_post30m REAL', 'supply REAL']) {
  try { db.exec(`ALTER TABLE curve_migrations ADD COLUMN ${col}`); } catch { /* exists */ }
}

// Migrations after this moment were not part of the study → honest forward test
const FLAGS_LIVE_AT = Date.parse('2026-12-15T06:10:00Z');
const SURV30_LIVE_AT = Date.parse('2026-12-20T00:00:00Z');
// 2026-12-20 recheck (4,685 migrations): quick curve (<1 min) + buys ≥1.4× sells at the first check made 5x in 35% / 42%
// (study / forward) vs 12–13% for real graduations; forward for this row starts after that study
const PROFILE_LIVE_AT = Date.parse('2026-12-21T00:00:00Z');
const INSTA_BS_MIN = 1.4;

// 2B launches: an extra billion goes to one wallet and is dumped into the pool within ~2 min of migration. 2026-12-20:
// 1,674 of 4,688 migrations (36%), 99% had <$1K liquidity at the first check, none reached 5x. They made the junk /
// early-dump flags look stronger than they are, so they are excluded like hand-made pools (curve-call stats keep them).
const BIG_SUPPLY = 1.05e9;
const BIG_SUPPLY_REASON = 'супплай 2 млрд: лишний миллиард слит в пул';
const SUPPLY_RPC = 'https://api.mainnet-beta.solana.com';
let supplyBusy = false;
/** Mint supply (u64 @36, decimals @44) for unchecked migrations, 100 mints per free RPC call; newest first, then backfill. */
async function checkSupplies(max = 200) {
  if (supplyBusy) return 0;
  supplyBusy = true;
  try {
    const rows = db.prepare('SELECT mint FROM curve_migrations WHERE supply IS NULL AND invalid IS NULL ORDER BY migrated_at DESC LIMIT ?').all(max);
    const upd = db.prepare('UPDATE curve_migrations SET supply = ? WHERE mint = ?');
    const drop = db.prepare('UPDATE curve_migrations SET supply = ?, invalid = ?, done = 1 WHERE mint = ?');
    let big = 0;
    for (let i = 0; i < rows.length; i += 100) {
      const chunk = rows.slice(i, i + 100).map((r) => r.mint);
      const res = await fetch(SUPPLY_RPC, {
        method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(10_000),
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getMultipleAccounts',
          params: [chunk, { encoding: 'base64', dataSlice: { offset: 36, length: 9 }, commitment: 'confirmed' }] })
      });
      const vals = (await res.json())?.result?.value;
      if (!Array.isArray(vals)) break;
      vals.forEach((acc, k) => {
        const b = acc?.data?.[0] ? Buffer.from(acc.data[0], 'base64') : null;
        const supply = b && b.length >= 9 ? Number(b.readBigUInt64LE(0)) / 10 ** b[8] : -1; // -1: no mint account, don't retry
        if (supply > BIG_SUPPLY) { drop.run(supply, BIG_SUPPLY_REASON, chunk[k]); big++; } else upd.run(supply, chunk[k]);
      });
    }
    return big;
  } finally {
    supplyBusy = false;
  }
}
const HOT_WINDOW_MS = 48 * 3600_000;

const STOP = new Set(['the', 'coin', 'token', 'official', 'and', 'for', 'sol', 'solana', 'pump', 'fun', 'meme', 'new', 'you', 'this', 'that', 'with', 'from', 'are', 'not', 'just', 'its', 'our', 'his', 'her', 'one', 'all', 'who', 'was', 'has', 'have', 'get', 'got', 'mr', 'dr', 'de', 'la', 'el', 'le']);
function themeWords(name, symbol) {
  const out = new Set();
  for (const w of `${name || ''} ${symbol || ''}`.toLowerCase().split(/[^a-z0-9぀-ヿ㐀-鿿]+/)) {
    if (!w) continue;
    if (/[぀-ヿ㐀-鿿]/.test(w)) { if (w.length >= 2) out.add(w); continue; }
    if (w.length >= 3 && !STOP.has(w) && !/^\d+$/.test(w)) out.add(w);
  }
  const sym = String(symbol || '').toLowerCase().replace(/^\$/, '');
  if (sym.length >= 2) out.add('$' + sym);
  return out;
}

const qRunners = db.prepare(`
  SELECT mint, symbol, name, base_mcap, peak_at, migrated_at, MAX(COALESCE(peak_1h, 0), COALESCE(peak_6h, 0), COALESCE(peak_24h, 0)) AS peak
  FROM curve_migrations
  WHERE invalid IS NULL AND base_mcap > 0 AND migrated_at >= ? AND migrated_at < ? AND peak_at IS NOT NULL AND peak_at < ?
`);
/** Symbol of an earlier >=5x runner sharing a name word, whose peak was already visible at `asOf` (no look-ahead). */
function hotThemeFor(r, asOf, runners = null) {
  const words = themeWords(r.name, r.symbol);
  if (!words.size) return null;
  let best = null;
  const list = runners
    ? runners.filter((e) => e.migrated_at >= asOf - HOT_WINDOW_MS && e.migrated_at < asOf && e.peak_at < asOf)
    : qRunners.all(asOf - HOT_WINDOW_MS, asOf, asOf);
  for (const e of list) {
    if (e.mint === r.mint || !(e.peak >= 5 * e.base_mcap)) continue;
    const ew = e.w || themeWords(e.name, e.symbol);
    if (![...words].some((w) => ew.has(w))) continue;
    if (!best || e.peak / e.base_mcap > best.x) best = { sym: e.symbol || e.mint.slice(0, 4), x: e.peak / e.base_mcap };
  }
  return best ? `${best.sym} ${best.x.toFixed(0)}x` : null;
}

const qToken = db.prepare('SELECT creator, uri, e5_json FROM curve_tokens WHERE mint = ?');
const qCreatorN = db.prepare('SELECT COUNT(*) AS c FROM curve_tokens WHERE creator = ?');
const parse = (s) => { try { return s ? JSON.parse(s) : null; } catch { return null; } };

/** Flags for one migration row (curve_* fields from the record, m_mcap/base_mcap from the first check). */
function computeFlags(r, runners = null) {
  const out = { flags_at: Date.now(), buy_share: null, avg_trade: null };
  const reasons = [];
  const b = Number(r.curve_buys1h || 0);
  const s = Number(r.curve_sells1h || 0);
  if (b + s >= 20) {
    out.buy_share = Number((b / (b + s)).toFixed(3));
    out.avg_trade = Number((Number(r.curve_vol1h || 0) / (b + s)).toFixed(2));
    if (out.buy_share < 0.55) reasons.push(`покупок ${Math.round(out.buy_share * 100)}%`);
    if (out.avg_trade < 3) reasons.push(`сделки по $${out.avg_trade.toFixed(1)} (боты)`);
  }
  const insta = Number(r.ttm_min) < 1;
  const dev = r.dev_buy_sol == null ? null : Number(r.dev_buy_sol);
  if (!insta && dev != null && dev >= 0.01 && dev < 0.5) reasons.push(`дев купил ${dev.toFixed(2)} SOL`);
  const t = qToken.get(r.mint);
  const e5 = parse(r.e5_json) || parse(t?.e5_json);
  if (e5 && Number(e5.age) <= Number(r.ttm_min) && Number(e5.chg5) < -90) reasons.push('−90% в первые 5 мин');
  if (t?.creator) {
    const n = qCreatorN.get(t.creator).c;
    if (n >= 20) reasons.push(`серийный дев (${n} запусков)`);
  }
  if (t?.uri && /uxento/i.test(t.uri)) reasons.push('uxento');
  out.junk = reasons.join('; '); // '' = checked and clean
  out.hot_theme = hotThemeFor(r, Number(r.migrated_at), runners);
  const base = Number(r.base_mcap || 0);
  const first = Number(r.m_mcap || 0);
  out.early_dump = base > 0 && first > 0 ? (first < base * 0.8 ? 1 : 0) : null;
  return out;
}

/** Fill flags for rows that have their first check but no flags yet (backfill of old rows included). */
function backfillFlags(limit = 300) {
  const rows = db.prepare('SELECT * FROM curve_migrations WHERE flags_at IS NULL AND m_checked_at IS NOT NULL ORDER BY migrated_at DESC LIMIT ?').all(limit);
  if (!rows.length) return 0;
  // One runner list for the whole batch (>=5x with a visible peak), words precomputed
  const oldest = Math.min(...rows.map((r) => Number(r.migrated_at)));
  const runners = qRunners.all(oldest - HOT_WINDOW_MS, Date.now(), Date.now())
    .filter((e) => e.peak >= 5 * e.base_mcap)
    .map((e) => ({ ...e, w: themeWords(e.name, e.symbol) }));
  const upd = db.prepare('UPDATE curve_migrations SET hot_theme = ?, junk = ?, early_dump = ?, flags_at = ?, buy_share = ?, avg_trade = ? WHERE mint = ?');
  for (const r of rows) {
    const f = computeFlags(r, runners);
    upd.run(f.hot_theme, f.junk, f.early_dump, f.flags_at, f.buy_share, f.avg_trade, r.mint);
  }
  return rows.length;
}

/** Group outcomes for the site: X from the migration price and from realistic entry (~2m for early flags, 30m for 30m-survivor cohorts). */
function getFlagsSnapshot(now = Date.now()) {
  const rows = db.prepare(`
    SELECT mint, symbol, name, migrated_at, base_mcap, m_mcap, m_liq, mcap_30m,
           peak_1h, peak_6h, peak_24h, peak_at, peak_post30m, cur_mcap, ttm_min, dev_buy_sol,
           hot_theme, junk, early_dump, buy_share, avg_trade, m_buys5m, m_sells5m, mig_early_json, m_top10, m_top20, m_max_holder, m_pack_n, m_pack_pct
    FROM curve_migrations
    WHERE invalid IS NULL AND m_checked_at IS NOT NULL AND flags_at IS NOT NULL AND base_mcap > 0 AND migrated_at >= ?
  `).all(now - 14 * 86400_000).map((r) => {
    const peak = Math.max(Number(r.peak_1h || 0), Number(r.peak_6h || 0), Number(r.peak_24h || 0));
    const m30 = Number(r.mcap_30m || 0);
    // Honest post-30m upside (zero look-ahead): use peak_post30m when recorded; for older rows require peak_at > +30m
    const post30Peak = Number(r.peak_post30m || 0) > 0
      ? Number(r.peak_post30m)
      : (Number(r.peak_at || 0) > Number(r.migrated_at) + 30 * 60_000 ? peak : Number(r.cur_mcap || 0));
    const x30 = m30 > 0 ? Math.max(post30Peak, m30) / m30 : null;
    const x30FromBase = m30 > 0 && r.base_mcap > 0 ? m30 / r.base_mcap : null;
    const surv30 = r.early_dump === 0 && x30FromBase != null && x30FromBase >= 3;
    const surv30Liq = surv30 && Number(r.m_liq || 0) >= 15000;
    // Buys / sells in the PumpSwap pair at the first check (~2 min after migration)
    const bs = Number(r.m_sells5m) > 0 ? Number(r.m_buys5m || 0) / Number(r.m_sells5m) : (Number(r.m_buys5m) > 0 ? 99 : null);
    const instaBuyers = r.ttm_min != null && Number(r.ttm_min) < 1 && bs != null && bs >= INSTA_BS_MIN;
    return {
      ...r, peak, x: peak / r.base_mcap, xM: r.m_mcap > 0 ? peak / r.m_mcap : null,
      x30, x30FromBase, surv30, surv30Liq, bs, instaBuyers
    };
  });
  const matured = rows.filter((r) => r.migrated_at <= now - 24 * 3600_000);
  const groups = [
    ['all', 'Все миграции', () => true, 'xM', FLAGS_LIVE_AT],
    ['instaBuyers', 'Мгновенная кривая + покупки ≥1.4× продаж', (r) => r.instaBuyers, 'xM', PROFILE_LIVE_AT],
    ['surv30', 'Выжил 30м (≥3x, не слил)', (r) => r.surv30, 'x30', SURV30_LIVE_AT],
    ['surv30Liq', 'Выжил 30м (≥3x, ликв ≥$15K)', (r) => r.surv30Liq, 'x30', SURV30_LIVE_AT],
    ['hot', 'Горячая тема', (r) => Boolean(r.hot_theme), 'xM', FLAGS_LIVE_AT],
    ['hotClean', 'Горячая тема, без мусора, не слил', (r) => Boolean(r.hot_theme) && !r.junk && r.early_dump === 0, 'xM', FLAGS_LIVE_AT],
    ['clean', 'Без мусора и не слил к 2-й мин', (r) => r.junk === '' && r.early_dump === 0, 'xM', FLAGS_LIVE_AT],
    ['junk', 'Мусор (любая причина)', (r) => Boolean(r.junk), 'xM', FLAGS_LIVE_AT],
    ['dump', 'Слил к 2-й минуте (<0.8x)', (r) => r.early_dump === 1, 'xM', FLAGS_LIVE_AT]
  ];
  const stat = (list, entryKey = 'xM') => {
    const n = list.length;
    const p = (f) => (n ? Number(((100 * list.filter(f).length) / n).toFixed(1)) : null);
    const m = list.filter((r) => r[entryKey] != null);
    const pm = (t) => (m.length ? Number(((100 * m.filter((r) => r[entryKey] >= t).length) / m.length).toFixed(1)) : null);
    return {
      n, x2: p((r) => r.x >= 2), x3: p((r) => r.x >= 3), x5: p((r) => r.x >= 5), x10: p((r) => r.x >= 10), x50: p((r) => r.x >= 50),
      real2: pm(2), real3: pm(3), real5: pm(5)
    };
  };
  const table = groups.map(([key, label, f, entryKey, liveAt]) => ({
    key, label,
    entryMode: entryKey === 'x30' ? '30m' : '2m',
    all: stat(matured.filter(f), entryKey),
    forward: stat(matured.filter((r) => r.migrated_at >= liveAt).filter(f), entryKey) // not part of the study
  }));
  const recent = rows
    .filter((r) => r.migrated_at >= now - 6 * 3600_000)
    .sort((a, b) => b.migrated_at - a.migrated_at)
    .slice(0, 60)
    .map((r) => ({
      mint: r.mint, symbol: r.symbol, name: r.name, migratedAt: r.migrated_at, ttmMin: r.ttm_min != null ? Number(Number(r.ttm_min).toFixed(1)) : null,
      devBuySol: r.dev_buy_sol, buyShare: r.buy_share, avgTrade: r.avg_trade, hotTheme: r.hot_theme, junk: r.junk, earlyDump: r.early_dump,
      liq: r.m_liq ? Math.round(r.m_liq) : null,
      mcap30m: r.mcap_30m ? Math.round(r.mcap_30m) : null,
      x30Base: r.x30FromBase != null ? Number(r.x30FromBase.toFixed(1)) : null,
      surv30: r.surv30,
      surv30Liq: r.surv30Liq,
      bs: r.bs != null ? Number(r.bs.toFixed(2)) : null,
      holders: (() => {
        const e = parse(r.mig_early_json);
        const ok = e && !e.err && !e.truncated;
        if (!ok && r.m_top20 == null) return null;
        return {
          early: ok ? e.earlyHoldPct ?? null : null, bundle: ok ? e.bundleHoldPct ?? null : null, dev: ok ? e.devHoldPct ?? null : null, lagSec: ok ? e.lagSec ?? null : null,
          top20: r.m_top20 ?? null, maxHolder: r.m_max_holder ?? null, packN: r.m_pack_n ?? null, packPct: r.m_pack_pct ?? null
        };
      })(),
      instaBuyers: r.instaBuyers,
      baseMcap: Math.round(r.base_mcap), firstMcap: Math.round(r.m_mcap || 0), peakMcap: Math.round(r.peak), curMcap: Math.round(r.cur_mcap || 0),
      maxX: Number(r.x.toFixed(2))
    }));
  const bigSupply24h = db.prepare('SELECT COUNT(*) AS c FROM curve_migrations WHERE invalid = ? AND migrated_at >= ?').get(BIG_SUPPLY_REASON, now - 24 * 3600_000).c;
  return { liveSince: FLAGS_LIVE_AT, surv30LiveSince: SURV30_LIVE_AT, profileLiveSince: PROFILE_LIVE_AT, bigSupply24h, table, recent };
}

module.exports = { computeFlags, backfillFlags, checkSupplies, getFlagsSnapshot, hotThemeFor, themeWords, FLAGS_LIVE_AT, SURV30_LIVE_AT };
