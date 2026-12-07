const { db, addLog } = require('./db');
const { getDexTokensBatch } = require('./providers');

/**
 * Record every discovered ACTIVE signal (or manually favorited token) into history
 * along with the exact entry factor snapshot for post-mortem attribution.
 */
function recordSignalToJournal(sig) {
  const cooldownCutoff = Date.now() - 12 * 3600 * 1000;
  const isFav = db.prepare('SELECT 1 FROM favorites WHERE mint = ?').get(sig.mint) ? 1 : (sig.isFavorite ? 1 : 0);

  const existing = db.prepare(`
    SELECT id, is_favorite FROM signal_journal WHERE mint = ? AND created_at >= ? LIMIT 1
  `).get(sig.mint, cooldownCutoff);

  if (existing) {
    if (isFav && !existing.is_favorite) {
      db.prepare('UPDATE signal_journal SET is_favorite = 1 WHERE id = ?').run(existing.id);
    }
    return false;
  }

  const factors = sig.factors || {
    drawdownPct: sig.drawdownPct ?? 0,
    cvdPct: sig.cvdPct ?? 50,
    uniqueBuyers: sig.uniqueBuyers ?? 0,
    top10Pct: sig.top10Pct ?? -1,
    devStatus: sig.devStatus || 'Unknown',
    baseStatus: sig.baseStatus || '',
    insidersCount: sig.insidersCount ?? 0,
    liquidity: sig.liquidity ?? 0
  };

  const now = Date.now();
  db.prepare(`
    INSERT INTO signal_journal (
      mint, symbol, stream, stream_label, score, entry_mcap, entry_price,
      current_mcap, peak_mcap, min_mcap, max_x, max_dd_pct, smart_count,
      is_favorite, factors_json, verdict, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1.0, 0, ?, ?, ?, 'ACTIVE', ?, ?)
  `).run(
    sig.mint,
    sig.symbol,
    sig.stream,
    sig.streamLabel,
    sig.score,
    sig.mcap,
    sig.priceUsd || 0,
    sig.mcap,
    sig.mcap,
    sig.mcap,
    sig.smartWalletsCount || 0,
    isFav,
    JSON.stringify(factors),
    now,
    now
  );

  addLog('journal', `Записан в историю: $${sig.symbol} @ $${Math.round(sig.mcap / 1000)}K (Score ${sig.score}, ${sig.streamLabel})`);
  return true;
}

function toggleFavorite(mint, symbol = '') {
  const exists = db.prepare('SELECT mint FROM favorites WHERE mint = ?').get(mint);
  if (exists) {
    db.prepare('DELETE FROM favorites WHERE mint = ?').run(mint);
    db.prepare('UPDATE signal_journal SET is_favorite = 0 WHERE mint = ?').run(mint);
    return { mint, isFavorite: false };
  }

  const now = Date.now();
  db.prepare('INSERT OR REPLACE INTO favorites (mint, symbol, created_at) VALUES (?, ?, ?)').run(mint, symbol, now);
  const updated = db.prepare('UPDATE signal_journal SET is_favorite = 1 WHERE mint = ?').run(mint);

  // If this token is not yet in journal, copy its current signal snapshot into journal immediately
  if (updated.changes === 0) {
    const sig = db.prepare('SELECT * FROM signals WHERE mint = ?').get(mint);
    if (sig) {
      recordSignalToJournal({
        mint: sig.mint,
        symbol: sig.symbol,
        stream: sig.stream,
        streamLabel: sig.stream_label,
        score: sig.score,
        mcap: sig.mcap,
        priceUsd: sig.price_usd,
        smartWalletsCount: sig.smart_wallets_count,
        isFavorite: true,
        factors: {
          drawdownPct: sig.drawdown_pct,
          cvdPct: sig.cvd_pct,
          uniqueBuyers: sig.unique_buyers,
          top10Pct: sig.top10_pct,
          devStatus: sig.dev_status,
          baseStatus: sig.base_status,
          insidersCount: sig.insiders_count,
          liquidity: sig.liquidity
        }
      });
    }
  }
  return { mint, isFavorite: true };
}

function getFavoriteMints() {
  return db.prepare('SELECT mint FROM favorites').all().map((r) => r.mint);
}

/**
 * Update all open journal entries (within 48h window) in batched DexScreener requests.
 */
async function updateJournalOutcomes() {
  const openRows = db.prepare(`
    SELECT * FROM signal_journal WHERE closed_at IS NULL ORDER BY created_at DESC LIMIT 90
  `).all();

  if (!openRows.length) return 0;

  const mints = [...new Set(openRows.map((r) => r.mint))];
  const dexMap = await getDexTokensBatch(mints);
  const now = Date.now();
  const maxAgeMs = 48 * 3600 * 1000;

  const updateStmt = db.prepare(`
    UPDATE signal_journal SET
      current_mcap = ?,
      peak_mcap = ?,
      min_mcap = ?,
      max_x = ?,
      max_dd_pct = ?,
      verdict = ?,
      updated_at = ?,
      closed_at = ?
    WHERE id = ?
  `);

  let updated = 0;
  for (const row of openRows) {
    const pair = dexMap.get(row.mint);
    const curMcap = Number(pair?.marketCap || pair?.fdv || row.current_mcap || row.entry_mcap);
    const peakMcap = Math.max(Number(row.peak_mcap || row.entry_mcap), curMcap);
    const minMcap = Math.min(Number(row.min_mcap || row.entry_mcap), curMcap);
    const entry = Number(row.entry_mcap || 1);
    const maxX = Number((peakMcap / entry).toFixed(2));
    const maxDdPct = Number((((minMcap - entry) / entry) * 100).toFixed(1));

    const expired = (now - row.created_at) >= maxAgeMs;
    let verdict = row.verdict || 'ACTIVE';
    let closedAt = null;

    if (maxX >= 3.0) {
      verdict = '3x+ HIT';
      if (expired) closedAt = now;
    } else if (maxX >= 2.0) {
      verdict = '2x HIT';
      if (expired) closedAt = now;
    } else if (curMcap <= entry * 0.55 && expired) {
      verdict = 'STOP';
      closedAt = now;
    } else if (expired) {
      verdict = maxX >= 1.3 ? 'SMALL WIN' : 'FLAT/DEAD';
      closedAt = now;
    }

    updateStmt.run(curMcap, peakMcap, minMcap, maxX, maxDdPct, verdict, now, closedAt, row.id);
    updated++;
  }

  return updated;
}

function computeFactorAttribution(entries) {
  const defs = [
    { id: 'fav', label: '★ Избранное', test: (e) => Boolean(e.is_favorite) },
    { id: 'score75', label: 'Score ≥ 75', test: (e) => Number(e.score || 0) >= 75 },
    { id: 'smart', label: 'Smart Wallets ≥ 1', test: (e) => Number(e.smart_count || 0) >= 1 },
    { id: 'cvd60', label: 'CVD ≥ 60% (покупки)', test: (e) => Number(e.factors?.cvdPct || 0) >= 60 },
    { id: 'rev', label: 'База после -50..80%', test: (e) => String(e.factors?.baseStatus || '').includes('База') },
    { id: 'top10', label: 'Top-10 < 20%', test: (e) => Number(e.factors?.top10Pct ?? 99) >= 0 && Number(e.factors?.top10Pct ?? 99) < 20 },
    { id: 'cto', label: 'Dev: Sold (CTO)', test: (e) => String(e.factors?.devStatus || '').includes('Sold') }
  ];

  return defs.map((d) => {
    const matched = entries.filter(d.test);
    const total = matched.length;
    const hit2x = matched.filter((e) => Number(e.max_x || 1) >= 2.0).length;
    const hit3x = matched.filter((e) => Number(e.max_x || 1) >= 3.0).length;
    const xs = matched.map((e) => Number(e.max_x || 1)).sort((a, b) => a - b);
    const med = xs.length ? xs[Math.floor(xs.length / 2)] : 0;
    const avg = xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : 0;
    return {
      id: d.id,
      label: d.label,
      total,
      pct2x: total ? Math.round((hit2x / total) * 100) : 0,
      pct3x: total ? Math.round((hit3x / total) * 100) : 0,
      medianX: Number(med.toFixed(2)),
      avgX: Number(avg.toFixed(2))
    };
  }).filter((x) => x.total > 0).sort((a, b) => b.pct2x - a.pct2x || b.avgX - a.avgX);
}

function getJournalSummary() {
  const cutoff14d = Date.now() - 14 * 24 * 3600 * 1000;
  const favSet = new Set(getFavoriteMints());
  const rows = db.prepare(`
    SELECT * FROM signal_journal WHERE created_at >= ? ORDER BY created_at DESC LIMIT 150
  `).all(cutoff14d).map((r) => {
    let factors = {};
    try { factors = JSON.parse(r.factors_json || '{}'); } catch {}
    return {
      ...r,
      is_favorite: favSet.has(r.mint) ? 1 : Number(r.is_favorite || 0),
      factors,
      factors_json: undefined
    };
  });

  const byStream = {};
  for (const r of rows) {
    const key = r.stream_label || r.stream || 'Other';
    if (!byStream[key]) byStream[key] = { label: key, total: 0, hit3x: 0, hit2x: 0, maxXs: [] };
    byStream[key].total++;
    if (r.max_x >= 3.0) byStream[key].hit3x++;
    if (r.max_x >= 2.0) byStream[key].hit2x++;
    byStream[key].maxXs.push(Number(r.max_x || 1));
  }

  const streamStats = Object.values(byStream).map((s) => {
    const sorted = [...s.maxXs].sort((a, b) => a - b);
    const med = sorted.length ? sorted[Math.floor(sorted.length / 2)] : 1;
    return {
      label: s.label,
      total: s.total,
      pct3x: s.total ? Math.round((s.hit3x / s.total) * 100) : 0,
      pct2x: s.total ? Math.round((s.hit2x / s.total) * 100) : 0,
      medianX: Number(med.toFixed(2))
    };
  }).sort((a, b) => b.pct3x - a.pct3x);

  const total = rows.length;
  const hit3xTotal = rows.filter((r) => r.max_x >= 3.0).length;
  const hit2xTotal = rows.filter((r) => r.max_x >= 2.0).length;

  return {
    total,
    favoritesCount: favSet.size,
    favoriteMints: [...favSet],
    hit3xPct: total ? Math.round((hit3xTotal / total) * 100) : 0,
    hit2xPct: total ? Math.round((hit2xTotal / total) * 100) : 0,
    streamStats,
    factorStats: computeFactorAttribution(rows),
    entries: rows
  };
}

module.exports = {
  recordSignalToJournal,
  toggleFavorite,
  getFavoriteMints,
  updateJournalOutcomes,
  getJournalSummary
};
