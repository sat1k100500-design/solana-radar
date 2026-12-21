const fs = require('node:fs');
const path = require('node:path');
const { db, getSettings, getLogs } = require('./db');
const { getRadarSignals } = require('./scanner');
const { getWalletStatsAndList } = require('./walletEngine');
const { getJournalSummary } = require('./journal');
const { PURGED_MINTS, normalizeAddress, normalizeChain } = require('./config');
const { exportTgAlertKeys, hydrateTgAlertKeys } = require('./telegram');

const INDEX_HTML_PATH = path.join(__dirname, '..', 'public', 'index.html');
const SNAPSHOT_JSON_PATH = path.join(__dirname, '..', 'public', 'snapshot.json');
const MARKER_START = '<!--SNAP_START-->';
const MARKER_END = '<!--SNAP_END-->';

function isPurgedMint(mint) {
  if (!mint) return false;
  const s = String(mint).trim();
  return PURGED_MINTS.has(s) || PURGED_MINTS.has(s.toLowerCase());
}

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
  // «До миграции» lives only in the local PC runner; elsewhere keep the last published block
  let curve = null;
  try { curve = require('./curveWatch').getCurveSnapshot(); } catch {}
  if (!curve) {
    try { curve = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.chains?.solana?.curve || null; } catch {}
  }
  sol.curve = curve;
  const bsc = buildChainSlice('bsc');
  // BNB launchpads (flap.sh / four.meme) — also PC-runner only
  let bcurve = null;
  try { bcurve = require('./bscCurve').getBscCurveSnapshot(); } catch {}
  if (!bcurve) {
    try { bcurve = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.chains?.bsc?.curve || null; } catch {}
  }
  bsc.curve = bcurve;
  // Smart-wallet hunt on free RPC (PC runner only) — statistics, shown on the Smart tab
  let hunt = null;
  try { hunt = require('./walletHarvest').getWalletHuntSnapshot(); } catch {}
  if (!hunt) {
    try { hunt = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.chains?.solana?.walletHunt || null; } catch {}
  }
  sol.walletHunt = hunt;

  // Virtual paper trader (PC runner only) — top setups auto-traded at discovery time
  let paper = null;
  try { paper = require('./paperTrader').getPaperSnapshot(); } catch {}
  if (!paper) {
    try { paper = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.paper || null; } catch {}
  }

  // Sleeper / Re-Accumulation Radar (PC runner only) — pre-trend base wakeups
  let sleepers = null;
  try {
    const computedSleepers = require('./sleeperRadar').getSleeperSnapshot();
    if (computedSleepers && (process.env.RADAR_RUNNER === 'local' || Number(computedSleepers.watchTotal || 0) > 0)) {
      sleepers = computedSleepers;
    } else {
      sleepers = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.sleepers || computedSleepers || null;
    }
  } catch {
    try { sleepers = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.sleepers || null; } catch {}
  }

  // Revival radar (PC runner only) — statistics on old coins waking up
  let revival = null;
  if (process.env.RADAR_RUNNER === 'local') {
    try { revival = require('./revivalRadar').getRevivalSnapshot(); } catch {}
  }
  if (!revival) {
    try { revival = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.revival || null; } catch {}
  }

  // Live setup analytics (WR, R:R, PF, EV, PnL, age buckets) — uses full journal_path on PC runner
  let setupAnalytics = null;
  try {
    const computed = require('./setupAnalytics').getSetupAnalytics();
    const hasPaths = Number(computed?.counts?.solCleanPath || 0) > 0;
    if (computed && (process.env.RADAR_RUNNER === 'local' || hasPaths)) {
      setupAnalytics = computed;
    } else {
      const prev = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.setupAnalytics || null;
      setupAnalytics = prev || computed;
    }
  } catch {
    try { setupAnalytics = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'))?.setupAnalytics || null; } catch {}
  }

  const eth = buildChainSlice('eth');

  return {
    chains: {
      solana: sol,
      bsc,
      eth
    },
    // Backwards-compatible top-level aliases (Solana)
    radar: sol.radar,
    wallets: sol.wallets,
    walletJobRunning: false,
    journal: sol.journal,
    paper,
    sleepers,
    revival,
    setupAnalytics,
    settings: {
      ...s,
      heliusConfigured: Boolean(s.heliusApiKey),
      heliusApiKey: ''
    },
    tgNotified: exportTgAlertKeys(300),
    logs: getLogs(50),
    snapshotAt: Date.now(),
    runner: process.env.RADAR_RUNNER || 'github'
  };
}

function computeVerdictFromStats(maxX, maxDdPct, prevVerdict) {
  const isRug = maxDdPct <= -90 || String(prevVerdict || '').includes('RUG');
  if (isRug) {
    if (maxX >= 3) return '3x → RUG';
    if (maxX >= 2) return '2x → RUG';
    return 'RUG -90%';
  }
  if (maxX >= 3) return '3x+ HIT';
  if (maxX >= 2) return '2x HIT';
  return prevVerdict || 'ACTIVE';
}

/**
 * Deduplicates signal_journal rows sharing the same (chain, normalized mint)
 * by folding all peak/min/favorite stats monotonically into the earliest row.
 */
function deduplicateJournalRows() {
  const rows = db.prepare('SELECT * FROM signal_journal ORDER BY created_at ASC, id ASC').all();
  const byKey = new Map();
  let deduped = 0;

  const upd = db.prepare(`
    UPDATE signal_journal SET
      symbol = ?, stream = ?, stream_label = ?, score = ?,
      entry_mcap = ?, entry_price = ?, current_mcap = ?,
      peak_mcap = ?, min_mcap = ?, max_x = ?, max_dd_pct = ?,
      smart_count = ?, is_favorite = ?, factors_json = ?,
      verdict = ?, updated_at = ?, closed_at = ?
    WHERE id = ?
  `);
  const del = db.prepare('DELETE FROM signal_journal WHERE id = ?');

  for (const row of rows) {
    const chain = normalizeChain(row.chain || 'solana');
    const normMint = normalizeAddress(row.mint, chain);
    if (isPurgedMint(normMint)) {
      del.run(row.id);
      deduped++;
      continue;
    }
    const key = `${chain}:${normMint}`;
    const keep = byKey.get(key);
    if (!keep) {
      byKey.set(key, { ...row, chain, normMint });
      continue;
    }

    const entryMcap = keep.entry_mcap > 0 ? keep.entry_mcap : Number(row.entry_mcap || 0);
    const entryPrice = keep.entry_price > 0 ? keep.entry_price : Number(row.entry_price || 0);
    const peakMcap = Math.max(Number(keep.peak_mcap || 0), Number(row.peak_mcap || 0), entryMcap);
    const minCandidates = [Number(keep.min_mcap || 0), Number(row.min_mcap || 0)].filter((v) => v > 0);
    const minMcap = minCandidates.length ? Math.min(...minCandidates) : entryMcap;
    const rawMaxX = entryMcap > 0 ? peakMcap / entryMcap : 1;
    const maxX = Number(Math.max(Number(keep.max_x || 1), Number(row.max_x || 1), rawMaxX).toFixed(2));
    const rawDd = entryMcap > 0 && minMcap > 0 ? ((minMcap - entryMcap) / entryMcap) * 100 : 0;
    const maxDdPct = Number(Math.min(Number(keep.max_dd_pct || 0), Number(row.max_dd_pct || 0), rawDd).toFixed(1));
    const newer = Number(row.updated_at || 0) >= Number(keep.updated_at || 0) ? row : keep;
    const currentMcap = Number(newer.current_mcap || keep.current_mcap || entryMcap);
    const updatedAt = Math.max(Number(keep.updated_at || 0), Number(row.updated_at || 0));
    const closedAt = (keep.closed_at && row.closed_at) ? Math.min(keep.closed_at, row.closed_at) : null;
    const isFav = Number(keep.is_favorite || 0) || Number(row.is_favorite || 0) ? 1 : 0;
    const smartCount = Math.max(Number(keep.smart_count || 0), Number(row.smart_count || 0));
    const score = Math.max(Number(keep.score || 0), Number(row.score || 0));
    const verdict = computeVerdictFromStats(maxX, maxDdPct, newer.verdict || keep.verdict);

    keep.symbol = keep.symbol || row.symbol;
    keep.stream = keep.stream || row.stream;
    keep.stream_label = keep.stream_label || row.stream_label;
    keep.score = score;
    keep.entry_mcap = entryMcap;
    keep.entry_price = entryPrice;
    keep.current_mcap = currentMcap;
    keep.peak_mcap = peakMcap;
    keep.min_mcap = minMcap;
    keep.max_x = maxX;
    keep.max_dd_pct = maxDdPct;
    keep.smart_count = smartCount;
    keep.is_favorite = isFav;
    keep.verdict = verdict;
    keep.updated_at = updatedAt;
    keep.closed_at = closedAt;

    upd.run(
      keep.symbol, keep.stream, keep.stream_label, keep.score,
      keep.entry_mcap, keep.entry_price, keep.current_mcap,
      keep.peak_mcap, keep.min_mcap, keep.max_x, keep.max_dd_pct,
      keep.smart_count, keep.is_favorite, keep.factors_json || row.factors_json || '{}',
      keep.verdict, keep.updated_at, keep.closed_at, keep.id
    );
    del.run(row.id);
    deduped++;
  }

  return deduped;
}

/**
 * Restores and monotonically merges signal_journal, signals, wallets, and favorites
 * from public/snapshot.json into SQLite. Runs safely on both fresh CI runners AND
 * already-populated databases so peak history / wallets can never regress.
 */
function hydrateDbFromSnapshot() {
  if (!fs.existsSync(SNAPSHOT_JSON_PATH)) return { restored: false, reason: 'no snapshot.json' };

  let snap = null;
  try {
    snap = JSON.parse(fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8'));
  } catch {
    return { restored: false, reason: 'invalid json' };
  }

  // First clean up any existing duplicates or purged rows in SQLite
  const preDedup = deduplicateJournalRows();

  const existingByKey = new Map();
  for (const row of db.prepare('SELECT * FROM signal_journal ORDER BY created_at ASC, id ASC').all()) {
    const c = normalizeChain(row.chain || 'solana');
    const nm = normalizeAddress(row.mint, c);
    const key = `${c}:${nm}`;
    if (!existingByKey.has(key)) existingByKey.set(key, row);
  }

  const insJournal = db.prepare(`
    INSERT INTO signal_journal (
      mint, symbol, stream, stream_label, score, entry_mcap, entry_price,
      current_mcap, peak_mcap, min_mcap, max_x, max_dd_pct, smart_count,
      is_favorite, factors_json, verdict, created_at, updated_at, closed_at, chain
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);

  const updJournal = db.prepare(`
    UPDATE signal_journal SET
      entry_mcap = ?, entry_price = ?, current_mcap = ?,
      peak_mcap = ?, min_mcap = ?, max_x = ?, max_dd_pct = ?,
      smart_count = ?, is_favorite = ?, verdict = ?,
      created_at = ?, updated_at = ?
    WHERE id = ?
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

  const updWalletFwd = db.prepare(`
    UPDATE wallets SET
      fwd_wins = COALESCE(?, fwd_wins), fwd_losses = COALESCE(?, fwd_losses), fwd_flats = COALESCE(?, fwd_flats),
      fwd_status = COALESCE(?, fwd_status),
      fwd_block_until = MAX(COALESCE(fwd_block_until, 0), ?),
      last_sig = COALESCE(last_sig, ?)
    WHERE address = ?
  `);

  const insFav = db.prepare('INSERT OR IGNORE INTO favorites (mint, symbol, created_at, chain) VALUES (?, ?, ?, ?)');

  let jInserted = 0;
  let jMerged = 0;
  let sCount = 0;
  let wCount = 0;
  const now = Date.now();
  const chains = snap.chains || { solana: snap };

  for (const [rawChain, slice] of Object.entries(chains)) {
    if (!slice) continue;
    const chainName = normalizeChain(rawChain);

    for (const e of slice.journal?.entries || []) {
      const normMint = normalizeAddress(e.mint, chainName);
      if (!normMint || isPurgedMint(normMint)) continue;

      const key = `${chainName}:${normMint}`;
      const existing = existingByKey.get(key);
      if (!existing) {
        const entryMcap = Number(e.entry_mcap || 0);
        const peakMcap = Math.max(Number(e.peak_mcap || 0), entryMcap);
        const minMcap = Number(e.min_mcap || entryMcap || 0);
        const maxX = Number(Math.max(Number(e.max_x || 1), entryMcap > 0 ? peakMcap / entryMcap : 1).toFixed(2));
        const maxDdPct = Number(e.max_dd_pct || 0);
        const res = insJournal.run(
          normMint, e.symbol || '', e.stream || '', e.stream_label || '', Number(e.score || 0),
          entryMcap, Number(e.entry_price || 0),
          Number(e.current_mcap || entryMcap || 0),
          peakMcap, minMcap, maxX, maxDdPct, Number(e.smart_count || 0),
          Number(e.is_favorite || 0), JSON.stringify(e.factors || {}),
          computeVerdictFromStats(maxX, maxDdPct, e.verdict || 'ACTIVE'),
          Number(e.created_at || now), Number(e.updated_at || now),
          e.closed_at || null, chainName
        );
        existingByKey.set(key, {
          id: Number(res.lastInsertRowid),
          mint: normMint,
          entry_mcap: entryMcap,
          entry_price: Number(e.entry_price || 0),
          current_mcap: Number(e.current_mcap || entryMcap || 0),
          peak_mcap: peakMcap,
          min_mcap: minMcap,
          max_x: maxX,
          max_dd_pct: maxDdPct,
          smart_count: Number(e.smart_count || 0),
          is_favorite: Number(e.is_favorite || 0),
          verdict: computeVerdictFromStats(maxX, maxDdPct, e.verdict || 'ACTIVE'),
          created_at: Number(e.created_at || now),
          updated_at: Number(e.updated_at || now),
          factors_json: JSON.stringify(e.factors || {})
        });
        jInserted++;
      } else {
        // Telegram re-based this call to the live price at send time (factors.alertMcap): that row is authoritative
        const snapRebased = Number(e.factors?.alertMcap || 0) > 0;
        const exRebased = /"alertMcap"\s*:\s*[1-9]/.test(String(existing.factors_json || ''));
        if (exRebased && !snapRebased) continue;
        if (snapRebased && !exRebased) {
          const entryMcap = Number(e.entry_mcap || 0);
          const maxX = Number(e.max_x || 1);
          const maxDdPct = Number(e.max_dd_pct || 0);
          const verdict = computeVerdictFromStats(maxX, maxDdPct, e.verdict || 'ACTIVE');
          const fj = JSON.stringify(e.factors || {});
          db.prepare(`
            UPDATE signal_journal SET
              entry_mcap = ?, entry_price = ?, current_mcap = ?, peak_mcap = ?, min_mcap = ?,
              max_x = ?, max_dd_pct = ?, verdict = ?, created_at = ?, updated_at = ?, factors_json = ?
            WHERE id = ?
          `).run(
            entryMcap, Number(e.entry_price || 0), Number(e.current_mcap || entryMcap || 0),
            Math.max(Number(e.peak_mcap || 0), entryMcap), Number(e.min_mcap || entryMcap || 0),
            maxX, maxDdPct, verdict, Number(e.created_at || now), Math.max(Number(e.updated_at || 0), Number(existing.updated_at || 0)),
            fj, existing.id
          );
          Object.assign(existing, {
            entry_mcap: entryMcap, entry_price: Number(e.entry_price || 0), current_mcap: Number(e.current_mcap || entryMcap || 0),
            peak_mcap: Math.max(Number(e.peak_mcap || 0), entryMcap), min_mcap: Number(e.min_mcap || entryMcap || 0),
            max_x: maxX, max_dd_pct: maxDdPct, verdict, created_at: Number(e.created_at || now), factors_json: fj
          });
          jMerged++;
          continue;
        }
        const eCreated = Number(e.created_at || now);
        const exCreated = Number(existing.created_at || now);
        const earliestIsSnap = eCreated > 0 && (exCreated <= 0 || eCreated < exCreated);
        const entryMcap = earliestIsSnap
          ? (Number(e.entry_mcap || 0) || Number(existing.entry_mcap || 0))
          : (Number(existing.entry_mcap || 0) || Number(e.entry_mcap || 0));
        const entryPrice = earliestIsSnap
          ? (Number(e.entry_price || 0) || Number(existing.entry_price || 0))
          : (Number(existing.entry_price || 0) || Number(e.entry_price || 0));
        const createdAt = Math.min(eCreated || now, exCreated || now);
        const peakMcap = Math.max(Number(existing.peak_mcap || 0), Number(e.peak_mcap || 0), entryMcap);
        const minCands = [Number(existing.min_mcap || 0), Number(e.min_mcap || 0)].filter((v) => v > 0);
        const minMcap = minCands.length ? Math.min(...minCands) : entryMcap;
        const rawMaxX = entryMcap > 0 ? peakMcap / entryMcap : 1;
        const maxX = Number(Math.max(Number(existing.max_x || 1), Number(e.max_x || 1), rawMaxX).toFixed(2));
        const rawDd = entryMcap > 0 && minMcap > 0 ? ((minMcap - entryMcap) / entryMcap) * 100 : 0;
        const maxDdPct = Number(Math.min(Number(existing.max_dd_pct || 0), Number(e.max_dd_pct || 0), rawDd).toFixed(1));
        const snapNewer = Number(e.updated_at || 0) > Number(existing.updated_at || 0);
        const currentMcap = snapNewer
          ? (Number(e.current_mcap || 0) || Number(existing.current_mcap || 0))
          : (Number(existing.current_mcap || 0) || Number(e.current_mcap || 0));
        const updatedAt = Math.max(Number(existing.updated_at || 0), Number(e.updated_at || 0));
        const smartCount = Math.max(Number(existing.smart_count || 0), Number(e.smart_count || 0));
        const isFav = Number(existing.is_favorite || 0) || Number(e.is_favorite || 0) ? 1 : 0;
        const verdict = computeVerdictFromStats(maxX, maxDdPct, snapNewer ? e.verdict : existing.verdict);

        if (
          peakMcap > Number(existing.peak_mcap || 0) ||
          maxX > Number(existing.max_x || 1) ||
          entryMcap !== Number(existing.entry_mcap || 0) ||
          isFav !== Number(existing.is_favorite || 0) ||
          verdict !== existing.verdict
        ) {
          updJournal.run(
            entryMcap, entryPrice, currentMcap, peakMcap, minMcap, maxX, maxDdPct,
            smartCount, isFav, verdict, createdAt, updatedAt, existing.id
          );
          existing.entry_mcap = entryMcap;
          existing.entry_price = entryPrice;
          existing.current_mcap = currentMcap;
          existing.peak_mcap = peakMcap;
          existing.min_mcap = minMcap;
          existing.max_x = maxX;
          existing.max_dd_pct = maxDdPct;
          existing.smart_count = smartCount;
          existing.is_favorite = isFav;
          existing.verdict = verdict;
          existing.created_at = createdAt;
          existing.updated_at = updatedAt;
          jMerged++;
        }
      }
    }

    for (const m of slice.journal?.favoriteMints || []) {
      const nm = normalizeAddress(m, chainName);
      if (!nm || isPurgedMint(nm)) continue;
      insFav.run(nm, '', now, chainName);
    }

    for (const s of slice.radar?.signals || []) {
      const nm = normalizeAddress(s.mint, chainName);
      if (!nm || isPurgedMint(nm)) continue;
      const payload = {
        pillars: s.pillars || [],
        walletsInside: s.walletsInside || [],
        sparkline: s.sparkline || [],
        risks: s.risks || [],
        security: s.security || null,
        dexUrl: s.dexUrl || ''
      };
      const info = insSignal.run(
        nm, s.pool_address || '', s.symbol || '', s.name || s.symbol || '', s.dex_id || '',
        s.stream || '', s.stream_label || '', Number(s.call_score ?? s.score ?? 0),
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
      if (info.changes > 0) sCount++;
    }

    for (const w of slice.wallets?.list || []) {
      const addr = normalizeAddress(w.address, chainName);
      if (!addr) continue;
      const info = insWallet.run(
        addr, w.label || '', w.role || 'Mid-Cap Trader', w.tier || 'WATCH', w.source || 'gecko',
        w.winrate ?? null, w.median_x ?? null, w.avg_hold_min ?? null,
        w.avg_bet_sol ?? null, w.trades_per_day ?? null, w.pnl_sol ?? null,
        Number(w.tokens_hit || 0), Number(w.total_buy_usd || 0), Number(w.total_sell_usd || 0),
        Number(w.score || 0), Number(w.is_manual || 0), Number(w.is_banned || 0), w.ban_reason || null,
        w.last_token_symbol || '', w.last_token_mint || '',
        Number(w.last_seen_at || now), w.audited_at ?? null, Number(w.created_at || now), chainName
      );
      if (info.changes > 0) wCount++;
      // forward-record state must survive a hand-over to the GitHub fallback and back
      if (w.fwd_status || w.fwd_block_until || w.last_sig) {
        updWalletFwd.run(
          w.fwd_wins ?? null, w.fwd_losses ?? null, w.fwd_flats ?? null, w.fwd_status ?? null,
          Number(w.fwd_block_until || 0), w.last_sig ?? null, addr
        );
      }
    }
  }

  const tgRestored = hydrateTgAlertKeys(snap.tgNotified);
  const relabeled = require('./db').migrateStreamLabels();
  return { restored: true, preDedup, jInserted, jMerged, sCount, wCount, tgRestored, relabeled };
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
