const fs = require('node:fs');
const path = require('node:path');
const { db, getSettings, getLogs } = require('./db');
const { getRadarSignals } = require('./scanner');
const { getWalletStatsAndList } = require('./walletEngine');
const { getJournalSummary } = require('./journal');

const INDEX_HTML_PATH = path.join(__dirname, '..', 'public', 'index.html');
const SNAPSHOT_JSON_PATH = path.join(__dirname, '..', 'public', 'snapshot.json');
const MARKER_START = '<!--SNAP_START-->';
const MARKER_END = '<!--SNAP_END-->';

function buildChainSlice(chain) {
  return {
    radar: getRadarSignals('all', true, chain),
    wallets: getWalletStatsAndList('all', chain),
    journal: getJournalSummary(chain)
  };
}

function buildFullSnapshot() {
  const s = getSettings();
  const sol = buildChainSlice('solana');
  const bsc = buildChainSlice('bsc');

  return {
    chains: {
      solana: sol,
      bsc
    },
    // Backwards-compatible top-level aliases (Solana)
    radar: sol.radar,
    wallets: sol.wallets,
    walletJobRunning: false,
    journal: sol.journal,
    settings: {
      ...s,
      heliusConfigured: Boolean(s.heliusApiKey),
      heliusApiKey: ''
    },
    logs: getLogs(50),
    snapshotAt: Date.now()
  };
}

/**
 * Restores signal_journal, signals, wallets, and favorites from public/snapshot.json
 * into SQLite when running on a fresh CI runner (e.g., first GitHub Actions run or expired cache).
 */
function hydrateDbFromSnapshot() {
  if (!fs.existsSync(SNAPSHOT_JSON_PATH)) return { restored: false, reason: 'no snapshot.json' };
  const existingJournal = db.prepare('SELECT COUNT(*) AS c FROM signal_journal').get().c;
  const existingWallets = db.prepare('SELECT COUNT(*) AS c FROM wallets').get().c;
  if (existingJournal > 0 || existingWallets > 0) {
    return { restored: false, reason: 'db already populated' };
  }

  let snap = null;
  try {
    snap = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'));
  } catch {
    return { restored: false, reason: 'invalid json' };
  }

  const insJournal = db.prepare(`
    INSERT INTO signal_journal (
      mint, symbol, stream, stream_label, score, entry_mcap, entry_price,
      current_mcap, peak_mcap, min_mcap, max_x, max_dd_pct, smart_count,
      is_favorite, factors_json, verdict, created_at, updated_at, closed_at, chain
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);

  const insSignal = db.prepare(`
    INSERT OR IGNORE INTO signals (
      mint, pool_address, symbol, name, dex_id, stream, stream_label, score,
      mcap, ath_mcap, drawdown_pct, liquidity, volume_5m, volume_1h, volume_24h,
      price_usd, price_change_1h, price_change_6h, age_hours, cvd_pct,
      unique_buyers, unique_sellers, avg_buy_usd, wash_filtered, top10_pct,
      total_holders, holders_delta, dev_status, insiders_count, rug_score,
      base_status, smart_wallets_count, smart_summary, status, reject_reason,
      payload_json, first_seen_at, updated_at, chain
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);

  const insWallet = db.prepare(`
    INSERT OR IGNORE INTO wallets (
      address, label, role, tier, source, winrate, median_x, avg_hold_min,
      avg_bet_sol, trades_per_day, pnl_sol, tokens_hit, total_buy_usd, total_sell_usd,
      score, is_manual, is_banned, ban_reason, last_token_symbol, last_token_mint,
      last_seen_at, audited_at, created_at, chain
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);

  const insFav = db.prepare('INSERT OR IGNORE INTO favorites (mint, symbol, created_at, chain) VALUES (?, ?, ?, ?)');

  let jCount = 0;
  let sCount = 0;
  let wCount = 0;
  const now = Date.now();
  const chains = snap.chains || { solana: snap };

  for (const [chainName, slice] of Object.entries(chains)) {
    if (!slice) continue;
    for (const e of slice.journal?.entries || []) {
      insJournal.run(
        e.mint, e.symbol || '', e.stream || '', e.stream_label || '', Number(e.score || 0),
        Number(e.entry_mcap || 0), Number(e.entry_price || 0),
        Number(e.current_mcap || e.entry_mcap || 0),
        Number(e.peak_mcap || e.entry_mcap || 0),
        Number(e.min_mcap || e.entry_mcap || 0),
        Number(e.max_x || 1), Number(e.max_dd_pct || 0), Number(e.smart_count || 0),
        Number(e.is_favorite || 0), JSON.stringify(e.factors || {}),
        e.verdict || 'ACTIVE', Number(e.created_at || now), Number(e.updated_at || now),
        e.closed_at || null, chainName
      );
      jCount++;
    }
    for (const m of slice.journal?.favoriteMints || []) {
      insFav.run(m, '', now, chainName);
    }
    for (const s of slice.radar?.signals || []) {
      const payload = {
        pillars: s.pillars || [],
        walletsInside: s.walletsInside || [],
        sparkline: s.sparkline || [],
        risks: s.risks || [],
        security: s.security || null,
        dexUrl: s.dexUrl || ''
      };
      insSignal.run(
        s.mint, s.pool_address || '', s.symbol || '', s.name || s.symbol || '', s.dex_id || '',
        s.stream || '', s.stream_label || '', Number(s.score || 0),
        Number(s.mcap || 0), Number(s.ath_mcap || s.mcap || 0), Number(s.drawdown_pct || 0),
        Number(s.liquidity || 0), Number(s.volume_5m || 0), Number(s.volume_1h || 0), Number(s.volume_24h || 0),
        Number(s.price_usd || 0), Number(s.price_change_1h || 0), Number(s.price_change_6h || 0),
        Number(s.age_hours || 0), Number(s.cvd_pct || 50),
        Number(s.unique_buyers || 0), Number(s.unique_sellers || 0), Number(s.avg_buy_usd || 0),
        Number(s.wash_filtered || 0), Number(s.top10_pct ?? -1),
        Number(s.total_holders || 0), Number(s.holders_delta || 0),
        s.dev_status || '', Number(s.insiders_count || 0), Number(s.rug_score || 0),
        s.base_status || '', Number(s.smart_wallets_count || 0), s.smart_summary || '',
        s.status || 'ACTIVE', s.reject_reason || null, JSON.stringify(payload),
        Number(s.first_seen_at || now), Number(s.updated_at || now), chainName
      );
      sCount++;
    }
    for (const w of slice.wallets?.list || []) {
      insWallet.run(
        w.address, w.label || '', w.role || 'Mid-Cap Trader', w.tier || 'WATCH', w.source || 'gecko',
        w.winrate ?? null, w.median_x ?? null, w.avg_hold_min ?? null,
        w.avg_bet_sol ?? null, w.trades_per_day ?? null, w.pnl_sol ?? null,
        Number(w.tokens_hit || 0), Number(w.total_buy_usd || 0), Number(w.total_sell_usd || 0),
        Number(w.score || 0), Number(w.is_manual || 0), Number(w.is_banned || 0), w.ban_reason || null,
        w.last_token_symbol || '', w.last_token_mint || '',
        Number(w.last_seen_at || now), w.audited_at ?? null, Number(w.created_at || now), chainName
      );
      wCount++;
    }
  }

  return { restored: true, jCount, sCount, wCount };
}

/**
 * Writes public/snapshot.json (for live browser polling without page reload)
 * AND injects the snapshot into public/index.html (for instant first paint on GitHub Pages).
 */
function embedSnapshotIntoHtml() {
  if (!fs.existsSync(INDEX_HTML_PATH)) return false;
  const html = fs.readFileSync(INDEX_HTML_PATH, 'utf8');
  const startIdx = html.indexOf(MARKER_START);
  const endIdx = html.indexOf(MARKER_END);
  if (startIdx === -1 || endIdx === -1) return false;

  const snap = buildFullSnapshot();
  const rawJson = JSON.stringify(snap);
  fs.writeFileSync(SNAPSHOT_JSON_PATH, rawJson, 'utf8');

  const safeJson = rawJson.replace(/<\//g, '<\\/');
  const block = `${MARKER_START}<script>window.__EMBEDDED_SNAPSHOT__ = ${safeJson};</script>${MARKER_END}`;
  const nextHtml = html.slice(0, startIdx) + block + html.slice(endIdx + MARKER_END.length);
  fs.writeFileSync(INDEX_HTML_PATH, nextHtml, 'utf8');
  return true;
}

module.exports = {
  buildFullSnapshot,
  hydrateDbFromSnapshot,
  embedSnapshotIntoHtml
};
