const { db, getSettings, addLog } = require('./db');
const { CHAIN_META, PURGED_MINTS, normalizeChain, isEvmChain, normalizeAddress } = require('./config');
const { getDexTokensBatch, getGeckoOhlcv } = require('./providers');

/**
 * Record every discovered ACTIVE signal (or manually favorited token) into history
 * along with the exact entry factor snapshot for post-mortem attribution.
 */
function recordSignalToJournal(sig) {
  const c = normalizeChain(sig.chain);
  const mint = normalizeAddress(sig.mint, c);
  if (PURGED_MINTS.has(mint) || PURGED_MINTS.has(String(mint).toLowerCase())) return false;
  const isFav = db.prepare("SELECT 1 FROM favorites WHERE mint = ? AND COALESCE(chain, 'solana') = ?").get(mint, c)
    ? 1
    : (sig.isFavorite ? 1 : 0);

  // One canonical journal row per (chain, mint) — matches snapshot.deduplicateJournalRows()
  // and prevents ghost duplicate rows after 48h from masking prior waves in paperTrader.
  const existing = db.prepare(`
    SELECT id, is_favorite FROM signal_journal
    WHERE mint = ? AND COALESCE(chain, 'solana') = ?
    ORDER BY created_at ASC LIMIT 1
  `).get(mint, c);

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
      is_favorite, factors_json, verdict, created_at, updated_at, chain
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1.0, 0, ?, ?, ?, 'ACTIVE', ?, ?, ?)
  `).run(
    mint,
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
    now,
    c
  );

  addLog('journal', `[${CHAIN_META[c].label}] Записан в историю: $${sig.symbol} @ $${Math.round(sig.mcap / 1000)}K (Score ${sig.score}, ${sig.streamLabel})`);
  return true;
}

function toggleFavorite(mint, symbol = '', chain = 'solana') {
  const c = normalizeChain(chain);
  const cleanMint = normalizeAddress(mint, c);
  const exists = db.prepare("SELECT mint FROM favorites WHERE mint = ? AND COALESCE(chain, 'solana') = ?").get(cleanMint, c);
  if (exists) {
    db.prepare("DELETE FROM favorites WHERE mint = ? AND COALESCE(chain, 'solana') = ?").run(cleanMint, c);
    db.prepare("UPDATE signal_journal SET is_favorite = 0 WHERE mint = ? AND COALESCE(chain, 'solana') = ?").run(cleanMint, c);
    return { mint: cleanMint, chain: c, isFavorite: false };
  }

  const now = Date.now();
  db.prepare('INSERT OR REPLACE INTO favorites (mint, symbol, created_at, chain) VALUES (?, ?, ?, ?)').run(cleanMint, symbol, now, c);
  const updated = db.prepare("UPDATE signal_journal SET is_favorite = 1 WHERE mint = ? AND COALESCE(chain, 'solana') = ?").run(cleanMint, c);

  if (updated.changes === 0) {
    const sig = db.prepare("SELECT * FROM signals WHERE mint = ? AND COALESCE(chain, 'solana') = ?").get(cleanMint, c);
    if (sig) {
      recordSignalToJournal({
        chain: c,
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
          liquidity: sig.liquidity,
          ageHours: sig.age_hours ?? null
        }
      });
    }
  }
  return { mint: cleanMint, chain: c, isFavorite: true };
}

function getFavoriteMints(chain = 'solana') {
  const c = normalizeChain(chain);
  return db.prepare("SELECT mint FROM favorites WHERE COALESCE(chain, 'solana') = ?").all(c).map((r) => r.mint);
}

function computeOhlcvExtrema(ohlcv, entryTsMs, curMcap, curPrice, entryMcap, entryPrice) {
  if (!Array.isArray(ohlcv) || !ohlcv.length) return null;
  const entrySec = Math.floor(Number(entryTsMs || 0) / 1000);
  const after = ohlcv.filter((bar) => Number(bar[0] || 0) >= entrySec);
  if (!after.length) return null;

  const supply = (curPrice > 0 && curMcap > 0)
    ? (curMcap / curPrice)
    : (entryPrice > 0 && entryMcap > 0 ? (entryMcap / entryPrice) : 0);
  if (!(supply > 0)) return null;

  const refPrice = Math.max(curPrice || 0, entryPrice || 0);
  const maxSanePrice = refPrice > 0 ? refPrice * 500 : Infinity;

  let maxHigh = 0;
  let minLow = Infinity;
  for (const bar of after) {
    const h = Number(bar[2] || 0);
    const l = Number(bar[3] || 0);
    if (bar.length > 5 && Number(bar[5] || 0) < 100) continue; // dust-trade candle (<$100 vol) = phantom wick
    if (Number.isFinite(h) && h > 0 && h <= maxSanePrice && h > maxHigh) maxHigh = h;
    if (Number.isFinite(l) && l > 0 && l <= maxSanePrice && l < minLow) minLow = l;
  }

  return {
    peakMcap: maxHigh > 0 ? maxHigh * supply : 0,
    minMcap: minLow < Infinity ? minLow * supply : Infinity
  };
}

/**
 * Update all open journal entries (48h for dead/flat/rugged calls; 14d for surviving/2x+ runners)
 * using batched DexScreener prices plus GeckoTerminal 5m/15m OHLCV candles so post-call ATH peaks
 * are never missed between refreshes.
 */
async function updateJournalOutcomes(chainFilter = null) {
  const openRows = chainFilter
    ? db.prepare("SELECT * FROM signal_journal WHERE closed_at IS NULL AND COALESCE(chain, 'solana') = ? ORDER BY created_at DESC LIMIT 150").all(normalizeChain(chainFilter))
    : db.prepare('SELECT * FROM signal_journal WHERE closed_at IS NULL ORDER BY created_at DESC LIMIT 220').all();

  if (!openRows.length) return 0;

  const byChain = new Map();
  for (const row of openRows) {
    const c = normalizeChain(row.chain);
    if (!byChain.has(c)) byChain.set(c, []);
    byChain.get(c).push(row);
  }

  const now = Date.now();
  const maxAgeMs = 48 * 3600 * 1000;
  const winnerMaxAgeMs = 14 * 24 * 3600 * 1000;

  const updateStmt = db.prepare(`
    UPDATE signal_journal SET
      current_mcap = ?,
      peak_mcap = ?,
      min_mcap = ?,
      max_x = ?,
      max_dd_pct = ?,
      verdict = ?,
      factors_json = ?,
      updated_at = ?,
      closed_at = ?
    WHERE id = ?
  `);
  const poolLookupStmt = db.prepare("SELECT pool_address FROM signals WHERE mint = ? AND COALESCE(chain, 'solana') = ? LIMIT 1");
  const syncSignalLiveStmt = db.prepare(`
    UPDATE signals SET
      mcap = ?,
      price_usd = ?,
      liquidity = ?,
      volume_1h = ?,
      price_change_1h = ?,
      updated_at = ?
    WHERE mint = ? AND COALESCE(chain, 'solana') = ?
  `);
  const demoteDeadSignalStmt = db.prepare(`
    UPDATE signals SET
      mcap = ?,
      price_usd = ?,
      liquidity = ?,
      volume_1h = ?,
      price_change_1h = ?,
      status = 'REJECTED',
      reject_reason = ?,
      updated_at = ?
    WHERE mint = ? AND COALESCE(chain, 'solana') = ?
  `);

  const settings = getSettings();
  const minLiveMcap = Math.max(20000, Number(settings.minMcap || 80000) * 0.35);
  const minLiveLiq = Math.max(5000, Number(settings.minLiquidity || 25000) * 0.25);

  let updated = 0;
  for (const [c, rows] of byChain.entries()) {
    const mints = [...new Set(rows.map((r) => normalizeAddress(r.mint, c)))];
    const dexMap = await getDexTokensBatch(mints, c);
    let ohlcvChecked = 0;

    for (const row of rows) {
      const cleanMint = normalizeAddress(row.mint, c);
      const pair = dexMap.get(cleanMint);
      const entry = Number(row.entry_mcap || 1);
      const liveLiqVal = pair ? Number(pair.liquidity?.usd || 0) : null;
      const rawMc = Number(pair?.marketCap || pair?.fdv || 0);
      // Liq ≈ $0, MCap/Liq > 500, or suspect one-sided pool → dust-trade phantom price
      const isDrainedPool = pair && (pair._suspectPrice || liveLiqVal < 500 || (rawMc > 0 && rawMc / Math.max(liveLiqVal, 1) > 500));
      const rawCurMcap = Number(pair?.marketCap || pair?.fdv || row.current_mcap || entry);
      // Drained pools (Liq < $500) can display phantom dust-trade MCaps ($100M+); never trust them
      const curMcap = (isDrainedPool && rawCurMcap > entry * 1.5) ? 0 : rawCurMcap;
      const curPrice = isDrainedPool ? 0 : Number(pair?.priceUsd || 0);

      let peakMcap = Math.max(Number(row.peak_mcap || entry), isDrainedPool ? 0 : curMcap);
      let minMcap = isDrainedPool ? 0 : Math.min(Number(row.min_mcap || entry), curMcap);

      // Reconstruct true post-call high/low from OHLCV candles (catches spikes between polls).
      // On localRunner, journal_path already samples live prices every ~2-3 min, so only check
      // OHLCV for recent (<12h) non-rugged rows (cap 6/chain) to avoid 4-min GeckoTerminal 429 stalls.
      const isLocalRunner = process.env.RADAR_RUNNER === 'local';
      const maxOhlcvChecks = isLocalRunner ? 6 : 20;
      const alreadyRug = String(row.verdict || '').includes('RUG') || Number(row.max_dd_pct || 0) <= -90;
      const ageMs = Math.max(0, now - Number(row.created_at || now));
      const poolAddr = pair?.pairAddress || poolLookupStmt.get(cleanMint, c)?.pool_address || null;
      const needsOhlcv = !isDrainedPool && poolAddr && ageMs >= 60_000 && ohlcvChecked < maxOhlcvChecks
        && (!isLocalRunner || (!alreadyRug && ageMs <= 12 * 3600 * 1000));
      if (needsOhlcv) {
        ohlcvChecked++;
        const aggregate = ageMs <= 8 * 3600 * 1000 ? 5 : 15;
        const limit = aggregate === 5 ? 100 : 200;
        const ohlcv = await getGeckoOhlcv(poolAddr, aggregate, limit, c);
        const ext = computeOhlcvExtrema(ohlcv, row.created_at, curMcap, curPrice, entry, Number(row.entry_price || 0));
        if (ext) {
          if (ext.peakMcap > peakMcap) peakMcap = ext.peakMcap;
          if (ext.minMcap < minMcap) minMcap = ext.minMcap;
        }
      }

      const maxX = Math.max(Number(row.max_x || 1), Number((peakMcap / entry).toFixed(2)));
      const maxDdPct = isDrainedPool
        ? -100
        : Math.min(Number(row.max_dd_pct || 0), Number((((minMcap - entry) / entry) * 100).toFixed(1)));

      const curDdPct = ((curMcap - entry) / entry) * 100;
      const isRugged = isDrainedPool || curDdPct <= -90 || maxDdPct <= -90;

      const expired = ageMs >= maxAgeMs;
      const winnerExpired = ageMs >= winnerMaxAgeMs;
      const isSurvivingRunner = !isRugged && (maxX >= 2.0 || curMcap >= entry * 0.70);
      let verdict = row.verdict || 'ACTIVE';
      let closedAt = null;

      if (isRugged) {
        if (maxX >= 3.0) verdict = '3x → RUG';
        else if (maxX >= 2.0) verdict = '2x → RUG';
        else verdict = 'RUG -90%';
        if (expired) closedAt = now;
      } else if (maxX >= 3.0) {
        verdict = '3x+ HIT';
        if (winnerExpired) closedAt = now;
      } else if (maxX >= 2.0) {
        verdict = '2x HIT';
        if (winnerExpired) closedAt = now;
      } else if (curMcap <= entry * 0.55 && expired) {
        verdict = 'STOP';
        closedAt = now;
      } else if (expired && !isSurvivingRunner) {
        verdict = maxX >= 1.3 ? 'SMALL WIN' : 'FLAT/DEAD';
        closedAt = now;
      } else if (winnerExpired) {
        verdict = maxX >= 1.3 ? 'SMALL WIN' : 'FLAT/DEAD';
        closedAt = now;
      }

      let nextFactorsJson = row.factors_json || '{}';
      try {
        const f = JSON.parse(nextFactorsJson);
        if (f && Number(f.tgAlertMcap || 0) > 0 && peakMcap > Number(f.tgPeakMcap || 0)) {
          f.tgPeakMcap = Math.round(peakMcap);
          nextFactorsJson = JSON.stringify(f);
        }
      } catch {}

      updateStmt.run(curMcap, peakMcap, minMcap, maxX, maxDdPct, verdict, nextFactorsJson, now, closedAt, row.id);
      if (pair) {
        const liveLiq = Number(pair.liquidity?.usd || 0);
        const liveVol1h = Number(pair.volume?.h1 || 0);
        const liveChg1h = Number(pair.priceChange?.h1 || 0);
        const isDumpedFromCall = curDdPct <= -60;
        const isDeadSignal = isRugged || isDumpedFromCall || curMcap < minLiveMcap || liveLiq < minLiveLiq || liveVol1h < 2500;
        if (isDeadSignal) {
          const reason = isRugged
            ? '💀 RUG -90% (умер после колла)'
            : isDumpedFromCall
              ? `📉 Слив ${Math.round(curDdPct)}% от кола ($${Math.round(entry / 1000)}K → $${Math.round(curMcap / 1000)}K)`
              : `💀 Умер (MCap $${Math.round(curMcap / 1000)}K / Liq $${Math.round(liveLiq / 1000)}K / Vol1h $${Math.round(liveVol1h)})`;
          demoteDeadSignalStmt.run(curMcap, curPrice, liveLiq, liveVol1h, liveChg1h, reason, now, cleanMint, c);
        } else {
          syncSignalLiveStmt.run(curMcap, curPrice, liveLiq, liveVol1h, liveChg1h, now, cleanMint, c);
        }
      }
      updated++;
    }
    if (c !== 'eth') {
      try {
        const { recalculateKeylessWallets } = require('./walletEngine');
        recalculateKeylessWallets(c);
      } catch {}
    }
  }

  return updated;
}

function isRugEntry(e) {
  if (!e) return false;
  if (String(e.verdict || '').includes('RUG')) return true;
  if (Number(e.max_dd_pct || 0) <= -90) return true;
  const entry = Number(e.entry_mcap || 0);
  const cur = Number(e.current_mcap || 0);
  return entry > 0 && cur > 0 && cur <= entry * 0.10;
}

function computeFactorAttribution(entries, chain = 'solana') {
  const c = normalizeChain(chain);
  const isEvm = isEvmChain(c);
  const defs = [
    { id: 'fav', label: '★ Избранное', test: (e) => Boolean(e.is_favorite) },
    { id: 'score75', label: 'Score ≥ 75', test: (e) => Number(e.score || 0) >= 75 },
    { id: 'smart', label: 'Smart Wallets ≥ 1', test: (e) => Number(e.smart_count || 0) >= 1 },
    { id: 'cvd60', label: 'CVD ≥ 60% (покупки)', test: (e) => Number(e.factors?.cvdPct || 0) >= 60 },
    { id: 'rev', label: 'База после -50..80%', test: (e) => String(e.factors?.baseStatus || '').includes('База') },
    { id: 'top10', label: 'Top-10 < 20%', test: (e) => Number(e.factors?.top10Pct ?? 99) >= 0 && Number(e.factors?.top10Pct ?? 99) < 20 },
    {
      id: 'cto',
      label: isEvm ? 'Renounced / 0% Tax' : 'Dev: Sold (CTO)',
      test: (e) => isEvm
        ? (String(e.factors?.devStatus || '').includes('Renounced') || (Number(e.factors?.buyTax ?? 99) === 0 && Number(e.factors?.sellTax ?? 99) === 0))
        : String(e.factors?.devStatus || '').includes('Sold')
    }
  ];

  return defs.map((d) => {
    const matched = entries.filter(d.test);
    const total = matched.length;
    const hit2x = matched.filter((e) => Number(e.max_x || 1) >= 2.0).length;
    const hit3x = matched.filter((e) => Number(e.max_x || 1) >= 3.0).length;
    const rugs = matched.filter(isRugEntry).length;
    const xs = matched.map((e) => Number(e.max_x || 1)).sort((a, b) => a - b);
    const med = xs.length ? xs[Math.floor(xs.length / 2)] : 0;
    const avg = xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : 0;
    return {
      id: d.id,
      label: d.label,
      total,
      hit2x,
      hit3x,
      mints: matched.map((e) => e.mint),
      pct2x: total ? Math.round((hit2x / total) * 100) : 0,
      pct3x: total ? Math.round((hit3x / total) * 100) : 0,
      pctRug: total ? Math.round((rugs / total) * 100) : 0,
      medianX: Number(med.toFixed(2)),
      avgX: Number(avg.toFixed(2))
    };
  }).filter((x) => x.total > 0).sort((a, b) => b.pct2x - a.pct2x || b.avgX - a.avgX);
}

function getJournalSummary(chain = 'solana') {
  const c = normalizeChain(chain);
  const cutoff14d = Date.now() - 14 * 24 * 3600 * 1000;
  const favSet = new Set(getFavoriteMints(c));
  const poolRows = db.prepare("SELECT mint, pool_address FROM signals WHERE COALESCE(chain, 'solana') = ? AND pool_address != ''").all(c);
  const poolByMint = new Map(poolRows.map((p) => [normalizeAddress(p.mint, c), p.pool_address]));
  const rows = db.prepare(`
    SELECT * FROM signal_journal
    WHERE COALESCE(chain, 'solana') = ? AND created_at >= ?
    ORDER BY created_at DESC LIMIT 150
  `).all(c, cutoff14d).map((r) => {
    let factors = {};
    try { factors = JSON.parse(r.factors_json || '{}'); } catch {}
    const rugged = isRugEntry(r);
    let verdict = r.verdict || 'ACTIVE';
    if (rugged && !String(verdict).includes('RUG')) {
      verdict = Number(r.max_x || 1) >= 3 ? '3x → RUG' : Number(r.max_x || 1) >= 2 ? '2x → RUG' : 'RUG -90%';
    }
    return {
      ...r,
      chain: c,
      pool_address: poolByMint.get(normalizeAddress(r.mint, c)) || '',
      verdict,
      is_rugged: rugged ? 1 : 0,
      is_favorite: favSet.has(r.mint) ? 1 : Number(r.is_favorite || 0),
      factors,
      factors_json: undefined
    };
  });

  const byStream = {};
  for (const r of rows) {
    const key = r.stream_label || r.stream || 'Other';
    if (!byStream[key]) byStream[key] = { label: key, total: 0, hit3x: 0, hit2x: 0, rugs: 0, maxXs: [], mints: [] };
    byStream[key].total++;
    if (r.max_x >= 3.0) byStream[key].hit3x++;
    if (r.max_x >= 2.0) byStream[key].hit2x++;
    if (r.is_rugged) byStream[key].rugs++;
    byStream[key].maxXs.push(Number(r.max_x || 1));
    byStream[key].mints.push(r.mint);
  }

  const streamStats = Object.values(byStream).map((s) => {
    const sorted = [...s.maxXs].sort((a, b) => a - b);
    const med = sorted.length ? sorted[Math.floor(sorted.length / 2)] : 1;
    return {
      label: s.label,
      total: s.total,
      hit2x: s.hit2x,
      hit3x: s.hit3x,
      mints: s.mints,
      pct3x: s.total ? Math.round((s.hit3x / s.total) * 100) : 0,
      pct2x: s.total ? Math.round((s.hit2x / s.total) * 100) : 0,
      pctRug: s.total ? Math.round((s.rugs / s.total) * 100) : 0,
      medianX: Number(med.toFixed(2))
    };
  }).sort((a, b) => b.pct3x - a.pct3x);

  const total = rows.length;
  const hit3xTotal = rows.filter((r) => r.max_x >= 3.0).length;
  const hit2xTotal = rows.filter((r) => r.max_x >= 2.0).length;
  const rugCount = rows.filter((r) => r.is_rugged).length;

  return {
    chain: c,
    total,
    favoritesCount: favSet.size,
    favoriteMints: [...favSet],
    rugCount,
    rugPct: total ? Math.round((rugCount / total) * 100) : 0,
    hit3xPct: total ? Math.round((hit3xTotal / total) * 100) : 0,
    hit2xPct: total ? Math.round((hit2xTotal / total) * 100) : 0,
    streamStats,
    factorStats: computeFactorAttribution(rows, c),
    entries: rows
  };
}

/**
 * Remove explicitly purged scam tokens and tokens rejected for critical contract backdoors
 * (owner_change_balance, hidden_owner, honeypot, pausable, etc.) from journal history & favorites.
 */
function purgeDangerousJournalEntries() {
  let removed = 0;
  for (const m of PURGED_MINTS) {
    removed += db.prepare('DELETE FROM signal_journal WHERE LOWER(mint) = LOWER(?)').run(m).changes;
    db.prepare('DELETE FROM signals WHERE LOWER(mint) = LOWER(?)').run(m);
    db.prepare('DELETE FROM favorites WHERE LOWER(mint) = LOWER(?)').run(m);
    db.prepare('DELETE FROM wallet_trades WHERE LOWER(mint) = LOWER(?)').run(m);
    db.prepare("DELETE FROM wallets WHERE is_manual = 0 AND audited_at IS NULL AND tokens_hit <= 1 AND LOWER(COALESCE(last_token_mint, '')) = LOWER(?)").run(m);
    db.prepare("UPDATE wallets SET last_token_mint = '', last_token_symbol = '' WHERE LOWER(COALESCE(last_token_mint, '')) = LOWER(?)").run(m);
  }
  const dangerRows = db.prepare(`
    SELECT mint FROM signals
    WHERE status = 'REJECTED' AND (
      reject_reason LIKE '%Owner может менять балансы%' OR
      reject_reason LIKE '%Скрытый владелец%' OR
      reject_reason LIKE '%Honeypot%' OR
      reject_reason LIKE '%Торги можно поставить на паузу%' OR
      reject_reason LIKE '%Нельзя продать 100%'
    )
  `).all();
  for (const r of dangerRows) {
    removed += db.prepare('DELETE FROM signal_journal WHERE LOWER(mint) = LOWER(?)').run(r.mint).changes;
  }
  // Sanitize phantom Liq=0 dust-trade MCap spikes on rugged entries (e.g. $155M with $0 liquidity)
  db.prepare(`
    UPDATE signal_journal
    SET peak_mcap = entry_mcap, current_mcap = 0, max_x = 1.0, max_dd_pct = -100, verdict = 'RUG -90%'
    WHERE (max_dd_pct <= -95 AND max_x >= 50 AND verdict LIKE '%RUG%')
       OR LOWER(mint) = '0xd6c6b5400bc788d41a91f10bf99cf2f253f0ef32'
  `).run();
  return removed;
}

module.exports = {
  recordSignalToJournal,
  toggleFavorite,
  getFavoriteMints,
  updateJournalOutcomes,
  purgeDangerousJournalEntries,
  getJournalSummary
};
