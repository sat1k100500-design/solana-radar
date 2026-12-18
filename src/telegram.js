'use strict';

const { db, addLog } = require('./db');
const { CHAIN_META, PURGED_MINTS, normalizeChain, normalizeAddress, canonStreamLabel } = require('./config');
const { getDexTokensBatch } = require('./providers');

const RADAR_LIVE_URL = process.env.RADAR_PUBLIC_URL || 'https://sat1k100500-design.github.io/solana-radar/';
const SIGNAL_COOLDOWN_MS = 24 * 3600 * 1000;
const MILESTONES = [2, 3, 5, 10];
// Which setups (stream_label) are sent to Telegram. Everything is still scanned & journaled.
// Override with TG_STREAMS="Восходящий тренд,Mid-Cap Pulse" or TG_STREAMS="all".
const TG_STREAMS = String(process.env.TG_STREAMS || 'Восходящий тренд,Восходящий тренд + смарт').split(',').map((x) => canonStreamLabel(x.trim()).toLowerCase()).filter(Boolean);
function isTgStream(label) {
  return TG_STREAMS.includes('all') || TG_STREAMS.includes(canonStreamLabel(String(label || '').trim()).toLowerCase());
}
// TG_MODE: 'paper' (default — instant Paper Trader open/TP/SL alerts only), 'legacy' (old scanner/journal alerts), or 'both'
function getTgMode() {
  const raw = String(process.env.TG_MODE || 'paper').trim().toLowerCase();
  if (raw === 'legacy' || raw === 'both' || raw === 'paper') return raw;
  return 'paper';
}

function getTgConfig() {
  const rawToken = String(process.env.TG_BOT_TOKEN || '').trim().replace(/^['"]|['"]$/g, '');
  const token = rawToken.replace(/^bot(?=\d+:)/i, '');
  const chatId = String(process.env.TG_CHAT_ID || '').trim().replace(/^['"]|['"]$/g, '');
  const minScore = Number(process.env.TG_MIN_SCORE || 70);
  return {
    enabled: Boolean(token && chatId),
    token,
    chatId,
    minScore: Number.isFinite(minScore) ? minScore : 70
  };
}

function escapeHtml(v) {
  return String(v ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function fmtUsd(n) {
  const v = Number(n || 0);
  if (!Number.isFinite(v) || v <= 0) return '$0';
  if (v >= 1_000_000) return `$${(v / 1_000_000).toFixed(2)}M`;
  if (v >= 1_000) return `$${(v / 1_000).toFixed(1)}K`;
  return `$${v.toFixed(0)}`;
}

function fmtPct(n, signed = true) {
  const v = Number(n || 0);
  if (!Number.isFinite(v)) return '0%';
  const s = signed && v > 0 ? '+' : '';
  return `${s}${v.toFixed(1)}%`;
}

function isPurged(mint) {
  if (!mint) return true;
  const s = String(mint).trim();
  return PURGED_MINTS.has(s) || PURGED_MINTS.has(s.toLowerCase());
}

const CHASE_WARN_PCT = Number(process.env.TG_CHASE_WARN_PCT || 25);
const FRESH_POOL_MIN = 180;

function fmtAgeMin(min) {
  const m = Math.max(0, Math.round(Number(min || 0)));
  if (m < 60) return `${m} мин`;
  const h = Math.floor(m / 60);
  if (h >= 48) return `${Math.round(h / 24)}д`;
  const rest = m % 60;
  return rest ? `${h}ч ${rest}м` : `${h}ч`;
}

/**
 * The journal entry is first written with the MCap seen at the START of the scan cycle, which on fast
 * movers is 1–3 min stale by the time Telegram delivers. Re-base the fresh call to the live price at the
 * moment of sending, so tracked X's reflect what a reader could actually buy.
 * Marked with factors.alertMcap; snapshot hydrate + browser merge treat a re-based row as authoritative.
 */
function rebaseJournalToAlert(c, mint, liveMcap, livePrice, alertAt) {
  if (!(liveMcap > 0)) return false;
  const row = db.prepare(`
    SELECT id, entry_mcap, created_at, factors_json FROM signal_journal
    WHERE mint = ? AND COALESCE(chain, 'solana') = ?
    ORDER BY created_at DESC LIMIT 1
  `).get(mint, c);
  if (!row) return false;
  if (alertAt - Number(row.created_at || 0) > 20 * 60 * 1000) return false; // older call from another setup: keep its history
  let f = {};
  try { f = JSON.parse(row.factors_json || '{}') || {}; } catch {}
  if (Number(f.alertMcap || 0) > 0) return false;
  f.signalMcap = Number(row.entry_mcap || 0);
  f.alertMcap = Math.round(liveMcap);
  f.alertAt = alertAt;
  db.prepare(`
    UPDATE signal_journal SET
      entry_mcap = ?, entry_price = ?, current_mcap = ?, peak_mcap = ?, min_mcap = ?,
      max_x = 1.0, max_dd_pct = 0, verdict = 'ACTIVE', created_at = ?, updated_at = ?, factors_json = ?
    WHERE id = ?
  `).run(liveMcap, Number(livePrice || 0), liveMcap, liveMcap, liveMcap, alertAt, alertAt, JSON.stringify(f), row.id);
  return true;
}

/**
 * When the token was journaled earlier by another setup (row older than the re-base window), its journal
 * history stays honest for that setup, but Telegram X's must count from the alert price. Stored as
 * factors.tgAlertMcap / tgPeakMcap (NOT alertMcap, so hydrate/merge keep treating the row as un-rebased).
 * Old milestone keys for the mint referred to the old base, so they are cleared.
 */
function markTgAlertBase(c, mint, liveMcap, alertAt) {
  if (!(liveMcap > 0)) return false;
  const row = db.prepare(`
    SELECT id, factors_json FROM signal_journal
    WHERE mint = ? AND COALESCE(chain, 'solana') = ?
    ORDER BY created_at DESC LIMIT 1
  `).get(mint, c);
  if (!row) return false;
  let f = {};
  try { f = JSON.parse(row.factors_json || '{}') || {}; } catch {}
  if (Number(f.alertMcap || 0) > 0 || Number(f.tgAlertMcap || 0) > 0) return false;
  f.tgAlertMcap = Math.round(liveMcap);
  f.tgAlertAt = alertAt;
  f.tgPeakMcap = Math.round(liveMcap);
  db.prepare('UPDATE signal_journal SET factors_json = ? WHERE id = ?').run(JSON.stringify(f), row.id);
  db.prepare('DELETE FROM tg_alerts WHERE alert_key LIKE ?').run(`${c}:${mint}:milestone:%`);
  return true;
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function getAlertRecord(key) {
  return db.prepare('SELECT sent_at FROM tg_alerts WHERE alert_key = ?').get(key);
}

function markAlertSent(key, ts = Date.now()) {
  db.prepare(`
    INSERT INTO tg_alerts (alert_key, sent_at) VALUES (?, ?)
    ON CONFLICT(alert_key) DO UPDATE SET sent_at = excluded.sent_at
  `).run(key, ts);
}

function exportTgAlertKeys(limit = 300) {
  try {
    const cutoff = Date.now() - 7 * 24 * 3600 * 1000;
    db.prepare('DELETE FROM tg_alerts WHERE sent_at < ?').run(cutoff);
    return db
      .prepare('SELECT alert_key AS k, sent_at AS t FROM tg_alerts ORDER BY sent_at DESC LIMIT ?')
      .all(limit);
  } catch {
    return [];
  }
}

function hydrateTgAlertKeys(items) {
  if (!Array.isArray(items) || !items.length) return 0;
  const stmt = db.prepare(`
    INSERT INTO tg_alerts (alert_key, sent_at) VALUES (?, ?)
    ON CONFLICT(alert_key) DO UPDATE SET sent_at = MAX(tg_alerts.sent_at, excluded.sent_at)
  `);
  let count = 0;
  for (const item of items) {
    if (!item || typeof item.k !== 'string' || !item.k) continue;
    stmt.run(item.k, Number(item.t || Date.now()));
    count++;
  }
  return count;
}

async function tgApiCall(method, payload = null) {
  const cfg = getTgConfig();
  if (!cfg.token) return { ok: false, reason: 'no_token' };
  const url = `https://api.telegram.org/bot${cfg.token}/${method}`;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 12000);
  try {
    const res = await fetch(url, {
      method: payload ? 'POST' : 'GET',
      headers: payload ? { 'Content-Type': 'application/json' } : undefined,
      body: payload ? JSON.stringify(payload) : undefined,
      signal: ctrl.signal
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) {
      return { ok: false, reason: data.description || `HTTP ${res.status}`, code: data.error_code || res.status };
    }
    return { ok: true, result: data.result };
  } catch (err) {
    return { ok: false, reason: err?.message || 'network_error' };
  } finally {
    clearTimeout(timer);
  }
}

async function sendTelegramMessage(text, replyMarkup = null, chatIdOverride = null) {
  const cfg = getTgConfig();
  const targetChat = chatIdOverride || cfg.chatId;
  if (!cfg.token || !targetChat) return { ok: false, reason: 'not_configured' };

  const body = {
    chat_id: targetChat,
    text,
    parse_mode: 'HTML',
    disable_web_page_preview: true
  };
  if (replyMarkup) body.reply_markup = replyMarkup;

  const res = await tgApiCall('sendMessage', body);
  if (!res.ok) return { ok: false, reason: res.reason, code: res.code };
  return { ok: true, messageId: res.result?.message_id || null };
}

/**
 * If TG_CHAT_ID fails with "chat not found", checks getUpdates to see if the owner
 * already pressed /start in the bot so we can diagnose immediately (without leaking secrets).
 */
async function diagnoseTelegramFailure(sendRes) {
  const me = await tgApiCall('getMe');
  if (!me.ok) {
    return `Invalid TG_BOT_TOKEN (${me.reason})`;
  }
  const botUser = me.result?.username ? `@${me.result.username}` : 'bot';
  const upd = await tgApiCall('getUpdates');
  const chats = [];
  if (upd.ok && Array.isArray(upd.result)) {
    const seen = new Set();
    for (const u of upd.result) {
      const c = u.message?.chat || u.edited_message?.chat || u.my_chat_member?.chat;
      if (c?.id && !seen.has(String(c.id))) {
        seen.add(String(c.id));
        chats.push({ id: String(c.id), type: c.type || 'private' });
      }
    }
  }
  return `Bot ${botUser} is valid, but sendMessage failed: "${sendRes.reason}". Active /start chats seen: ${chats.length} (${chats.map(c => c.type).join(', ') || 'none — press /start in ' + botUser})`;
}

function buildTokenLinks(mint, chain) {
  const c = normalizeChain(chain);
  const meta = CHAIN_META[c] || CHAIN_META.solana;
  const cleanMint = normalizeAddress(mint, c);
  const gmgn = `https://gmgn.ai/${meta.gmgnPath}/token/${cleanMint}`;
  const dex = `https://dexscreener.com/${meta.dexId}/${cleanMint}`;
  return { gmgn, dex, radar: RADAR_LIVE_URL };
}

function getSmartMetrics(sig) {
  try {
    const payload = typeof sig.payload_json === 'string'
      ? JSON.parse(sig.payload_json || '{}')
      : (sig.payload || {});
    const list = Array.isArray(payload.walletsInside)
      ? payload.walletsInside
      : (Array.isArray(sig.walletsInside) ? sig.walletsInside : null);
    if (list && list.length) {
      const smarts = list.filter((w) => w && w.tier !== 'New Whale');
      const holdingList = smarts.filter((w) => w.ok);
      const holding = holdingList.length;
      const total = Math.max(smarts.length, Number(sig.smart_wallets_count || 0));
      const exited = Math.max(0, total - holding);
      const holdingUsd = holdingList.reduce((acc, w) => acc + Number(w.buyUsd || 0), 0);
      const strongSmart = holding >= 1 && holdingUsd >= 400 && holding >= exited;
      return { total, holding, exited, holdingUsd: Math.round(holdingUsd), strongSmart };
    }
  } catch {}
  const m = String(sig.smart_summary || '').match(/(\d+)\s*\/\s*(\d+)\s*держат/i);
  if (m) {
    const holding = Number(m[1] || 0);
    const total = Number(m[2] || 0);
    const exited = Math.max(0, total - holding);
    return { total, holding, exited, holdingUsd: 0, strongSmart: holding >= 1 && holding >= exited };
  }
  return { total: Number(sig.smart_wallets_count || 0), holding: 0, exited: Number(sig.smart_wallets_count || 0), holdingUsd: 0, strongSmart: false };
}

function buildEntryHint(sig, sm = null) {
  const ch1h = Number(sig.price_change_1h || 0);
  const dd = Math.abs(Number(sig.drawdown_pct || 0));
  const cvd = Number(sig.cvd_pct || 50);
  const smarts = sm || getSmartMetrics(sig);
  if (smarts.total >= 2 && smarts.exited > smarts.holding) {
    return `⚠️ Часть смартов уже вышла (${smarts.holding}/${smarts.total} держат) — осторожно`;
  }
  if (ch1h >= 65) return `⚠️ Перегрет (${fmtPct(ch1h)} за 1ч) — лучше ждать откат`;
  if (ch1h >= 35 && dd < 12) return `🟡 Импульс (${fmtPct(ch1h)} за 1ч) — заходи аккуратно`;
  if (dd >= 20 && cvd >= 52) return `✅ Откат от ATH (-${dd.toFixed(0)}%) + зелёный CVD — комфортный вход`;
  if (dd >= 20) return `🟡 Откат от ATH (-${dd.toFixed(0)}%) — проверь свечу в GMGN`;
  return `✅ Живой объём + спокойная база — нормальный вход`;
}

function formatSignalMessage(sig, liveMeta = null) {
  const c = normalizeChain(sig.chain);
  const chainBadge = c === 'bsc' ? '🟡 BNB' : '🟣 SOL';
  const sm = getSmartMetrics(sig);
  const score = Number(sig.score || 0);
  const streamName = sig.stream_label || sig.stream || 'Radar';
  const cvd = Number(sig.cvd_pct || 50);
  const top10 = Number(sig.top10_pct ?? -1);
  const top10Text = top10 >= 0 ? `${top10.toFixed(1)}%` : 'н/д';
  const devText = sig.dev_status || 'н/д';
  const usdSuffix = sm.holdingUsd > 0 ? `, ~${fmtUsd(sm.holdingUsd)}` : '';
  const smartLine = sm.holding > 0
    ? `🧠 Смарты держат: <b>${sm.holding}/${sm.total}</b>${usdSuffix}`
    : (sm.total > 0
      ? `🧠 Смарты: <b>0 держат</b> (вышли: ${sm.total})`
      : `🧠 Смарты внутри: 0`);

  let sigPayload = {};
  try { sigPayload = typeof sig.payload_json === 'string' ? JSON.parse(sig.payload_json || '{}') : (sig.payload || {}); } catch {}
  const edgeTag = sigPayload.edgeTag || null;
  const isRevival = Boolean(sigPayload.isVeteranRevival) || (edgeTag && edgeTag.startsWith('🧟'));
  const ddPct = Math.abs(Number(sig.drawdown_pct || 0));
  const isWf = (sig.stream === 'wallet' || sig.stream === 'wallet_first') && sm.strongSmart;
  const headerTag = isWf
    ? '🚨 <b>WALLET-FIRST</b>'
    : (edgeTag && (edgeTag.startsWith('🧟') || edgeTag.startsWith('🔥'))
      ? `<b>${escapeHtml(edgeTag)}</b>`
      : (sm.strongSmart && score >= 75 ? '🔥 <b>TOP A+ СИГНАЛ</b>' : '📡 <b>НОВЫЙ СИГНАЛ</b>'));

  const vol5mPart = liveMeta && Number(liveMeta.vol5m || 0) > 0 ? ` (5м: ${fmtUsd(liveMeta.vol5m)})` : '';
  const runUp = Number(liveMeta?.runUpPct || 0);
  const signalMcap = Number(liveMeta?.signalMcap || 0);
  const prior = liveMeta?.prior || null;
  const priorRunUp = prior ? Number(prior.runUpPct || 0) : 0;
  const chaseLine = prior && priorRunUp >= 5
    ? `⏱ Радар засёк <b>${fmtAgeMin(prior.ageMin)}</b> назад на <b>${fmtUsd(prior.mcap)}</b> (${escapeHtml(prior.label || 'другой сетап')}) → сейчас уже <b>${fmtPct(priorRunUp)}</b>`
    : (signalMcap > 0 && runUp >= 5
      ? `⏱ Сигнал был на <b>${fmtUsd(signalMcap)}</b> → сейчас уже <b>${fmtPct(runUp)}</b>`
      : null);
  const chasePct = Math.max(runUp, prior && Number(prior.ageMin || 0) <= 360 ? priorRunUp : 0);
  const ageMin = Number.isFinite(liveMeta?.ageMin)
    ? liveMeta.ageMin
    : (Number(sig.age_hours || 0) > 0 ? Number(sig.age_hours) * 60 : NaN);
  const freshLine = Number.isFinite(ageMin) && ageMin < FRESH_POOL_MIN
    ? `🆕 ${liveMeta?.dexId === 'pumpswap' ? 'Мигрировал с pump.fun' : 'Пул создан'} <b>${fmtAgeMin(ageMin)}</b> назад — движения за минуты, высокий риск рага`
    : (Number.isFinite(ageMin) && ageMin >= FRESH_POOL_MIN
      ? `⏳ Возраст пары: <b>${fmtAgeMin(ageMin)}</b> | Откат от ATH: <b>-${ddPct.toFixed(0)}%</b>`
      : null);
  const hint = chasePct >= CHASE_WARN_PCT
    ? `⛔ Уже ${fmtPct(chasePct)} от первого сигнала — не догонять, вход только на откате`
    : `🎯 ${buildEntryHint(sig, sm)}`;
  const planLine = chasePct < CHASE_WARN_PCT
    ? (isRevival
      ? `💡 Старая монета (тихий набор): стоп <b>-30%</b>, фикс <b>50% на 2x</b>, остаток на иксы`
      : `💡 План: стоп <b>-40%</b>, фикс <b>50% на 2x</b> → безубыток`)
    : null;
  const lines = [
    `${headerTag} • ${chainBadge}`,
    `<b>$${escapeHtml(sig.symbol || 'TOKEN')}</b> — Score <b>${score}/100</b>`,
    `Поток: <i>${escapeHtml(streamName)}</i>`,
    freshLine,
    ``,
    `💰 MCap сейчас: <b>${fmtUsd(sig.mcap)}</b> | Liq: <b>${fmtUsd(sig.liquidity)}</b>`,
    chaseLine,
    `📈 Vol 1h: <b>${fmtUsd(sig.volume_1h)}</b>${vol5mPart} | 1ч: <b>${fmtPct(sig.price_change_1h)}</b>`,
    `📊 CVD: <b>${cvd.toFixed(0)}%</b> | Top-10: <b>${top10Text}</b> | Dev: <b>${escapeHtml(devText)}</b>`,
    smartLine,
    hint,
    planLine,
    ``,
    `CA: <code>${escapeHtml(sig.mint)}</code>`
  ].filter((l) => l !== null);

  const meta = CHAIN_META[c] || CHAIN_META.solana;
  const links = buildTokenLinks(sig.mint, c);
  const keyboard = {
    inline_keyboard: [
      [
        { text: '⚡ Открыть в GMGN', url: links.gmgn },
        { text: '📈 DexScreener', url: links.dex }
      ],
      [
        { text: `📡 Открыть ${meta.label} Радар`, url: links.radar }
      ]
    ]
  };

  return { text: lines.join('\n'), keyboard };
}

function formatMilestoneMessage(row, milestone) {
  const c = normalizeChain(row.chain);
  const chainBadge = c === 'bsc' ? '🟡 BNB' : '🟣 SOL';
  const emoji = milestone >= 10 ? '🚀🚀🚀' : milestone >= 5 ? '🔥🔥' : milestone >= 3 ? '🚀' : '✅';
  const tip = milestone === 2
    ? '💡 По плану: забери 50% (верни тело в безубыток)!'
    : milestone === 3
      ? '💡 По плану: можно зафиксить часть прибыли + оставить Moonbag.'
      : '💡 Сильный раннер — держи трейлинг по структуре!';

  const lines = [
    `${emoji} <b>${milestone}x HIT!</b> • ${chainBadge}`,
    `<b>$${escapeHtml(row.symbol || 'TOKEN')}</b> достиг <b>${Number(row.max_x || milestone).toFixed(2)}x</b>`,
    ``,
    `Вход: <b>${fmtUsd(row.entry_mcap)}</b> → Пик: <b>${fmtUsd(row.peak_mcap)}</b>`,
    `Текущая капа: <b>${fmtUsd(row.current_mcap)}</b>`,
    tip,
    ``,
    `CA: <code>${escapeHtml(row.mint)}</code>`
  ];

  const links = buildTokenLinks(row.mint, c);
  const keyboard = {
    inline_keyboard: [
      [
        { text: '⚡ Закрыть / TP в GMGN', url: links.gmgn },
        { text: '📈 DexScreener', url: links.dex }
      ]
    ]
  };

  return { text: lines.join('\n'), keyboard };
}

async function sendTestPing() {
  const cfg = getTgConfig();
  if (!cfg.enabled) return { ok: false, reason: 'TG_BOT_TOKEN or TG_CHAT_ID not set' };

  const solSigs = db.prepare("SELECT COUNT(*) AS c FROM signals WHERE status = 'ACTIVE' AND COALESCE(chain, 'solana') = 'solana'").get().c;
  const bscSigs = db.prepare("SELECT COUNT(*) AS c FROM signals WHERE status = 'ACTIVE' AND COALESCE(chain, 'solana') = 'bsc'").get().c;
  const solW = db.prepare("SELECT COUNT(*) AS c FROM wallets WHERE is_banned = 0 AND COALESCE(chain, 'solana') = 'solana'").get().c;
  const bscW = db.prepare("SELECT COUNT(*) AS c FROM wallets WHERE is_banned = 0 AND COALESCE(chain, 'solana') = 'bsc'").get().c;

  const text = [
    `✅ <b>Radar Alert Bot подключён!</b>`,
    ``,
    `🟣 <b>SOL:</b> ${solSigs} активных сигналов • ${solW} смартов`,
    `🟡 <b>BNB:</b> ${bscSigs} активных сигналов • ${bscW} смартов`,
    ``,
    `Буду присылать только <b>A+ сигналы</b> (Score ≥ ${cfg.minScore}, Smart Wallets ≥ 1, Wallet-First) и <b>иксы (2x / 3x / 5x / 10x)</b> без спама.`
  ].join('\n');

  const keyboard = {
    inline_keyboard: [[{ text: '📡 Открыть Радар', url: RADAR_LIVE_URL }]]
  };

  const res = await sendTelegramMessage(text, keyboard);
  if (!res.ok) {
    const diag = await diagnoseTelegramFailure(res);
    console.error('[tg] Test ping failed:', diag);
    return { ok: false, reason: diag };
  }
  return res;
}

/**
 * Evaluates active A+ signals and newly crossed journal milestones (2x/3x/5x/10x),
 * sending deduplicated Telegram alerts with inline GMGN/DexScreener buttons.
 */
async function dispatchTelegramAlerts({ sendPing = false } = {}) {
  const cfg = getTgConfig();
  if (!cfg.enabled) {
    return { skipped: true, reason: 'not_configured', sentSignals: 0, sentMilestones: 0 };
  }

  const now = Date.now();
  let pingResult = null;
  if (sendPing) {
    pingResult = await sendTestPing();
    await sleep(300);
  }

  // In default 'paper' mode, Telegram notifications come directly from Paper Trader (BUY / TP / SL)
  // at the exact trade entry price — no delayed/mismatched scanner or journal alerts.
  if (getTgMode() === 'paper') {
    return {
      skipped: true,
      reason: 'paper_mode',
      pingOk: pingResult ? pingResult.ok : null,
      pingReason: pingResult && !pingResult.ok ? pingResult.reason : null,
      sentSignals: 0,
      sentMilestones: 0,
      errors: 0
    };
  }

  const totalPrevAlerts = db.prepare('SELECT COUNT(*) AS c FROM tg_alerts').get().c;
  const isFirstEverRun = totalPrevAlerts === 0;

  // 1) Gather active A+ signal candidates (SOL + BNB)
  const freshCutoff = now - 35 * 60 * 1000; // scanned within last 35 min
  const activeSignals = db.prepare(`
    SELECT * FROM signals
    WHERE status = 'ACTIVE' AND updated_at >= ?
    ORDER BY (smart_wallets_count > 0) DESC, score DESC, updated_at DESC
    LIMIT 60
  `).all(freshCutoff);

  const strictMidcap = process.env.TG_MIDCAP_STRICT !== '0';
  const signalCandidates = [];
  for (const sig of activeSignals) {
    const c = normalizeChain(sig.chain);
    if (c === 'eth') continue; // ETH runs in observer-only mode (no Telegram spam)
    const mint = normalizeAddress(sig.mint, c);
    if (!mint || isPurged(mint)) continue;

    const score = Number(sig.score || 0);
    const sm = getSmartMetrics(sig);
    const liveMcap = Number(sig.mcap || 0);
    const liveLiq = Number(sig.liquidity || 0);
    const liveVol1h = Number(sig.volume_1h || 0);
    const liveChg1h = Number(sig.price_change_1h || 0);
    const cvd = Number(sig.cvd_pct || 50);
    const dd = Math.abs(Number(sig.drawdown_pct || 0));
    const ageHours = Number(sig.age_hours || 0);
    let sigPayload = {};
    try { sigPayload = typeof sig.payload_json === 'string' ? JSON.parse(sig.payload_json || '{}') : {}; } catch {}

    const isVeteranRevival = c === 'solana' && ageHours >= 14 * 24 && liveMcap >= 100000 && liveMcap <= 850000 && dd <= 55 && (
      Boolean(sigPayload.isVeteranRevival)
      || (dd >= 15 && (sig.stream_label === 'Восходящий тренд' || Number(sigPayload.volWakeupRatio || 0) >= 0.85))
    );

    if (liveMcap < 25000 || liveLiq < 6000 || liveVol1h < 2500) continue;
    if (liveChg1h <= -15) continue;
    // Veteran revivals (14d+ old cults) often show CVD 40–47% during quiet accumulation as old bagholders sell into bids (e.g. Punch 42.7%, hacked 43.1%)
    const minCvd = isVeteranRevival ? 40 : 48;
    if (cvd > 0 && cvd < minCvd) continue;
    const jEntry = db.prepare(`
      SELECT entry_mcap FROM signal_journal
      WHERE mint = ? AND COALESCE(chain, 'solana') = ?
      ORDER BY created_at DESC LIMIT 1
    `).get(mint, c);
    if (jEntry && Number(jEntry.entry_mcap || 0) > 0 && liveMcap <= Number(jEntry.entry_mcap) * 0.75) continue;

    const isWalletFirst = (sig.stream === 'wallet' || sig.stream === 'wallet_first') && sm.strongSmart;
    const isMultiSmart = isWalletFirst && sm.holding >= 2;
    const isSolMaturePullback = c === 'solana' && ageHours >= 3 && dd >= 15 && dd <= 55 && liveMcap >= 100000 && liveMcap <= 650000;
    const isBscSmartEarly = c === 'bsc' && liveMcap < 250000 && sm.holding >= 2 && sm.strongSmart;

    if (!isTgStream(sig.stream_label) && !isWalletFirst && !isSolMaturePullback && !isVeteranRevival && !isBscSmartEarly) continue;

    // Mid-Cap Edge filter (journal_path backtest):
    // - SOL: block fresh pools (<3h: 57% instant rugs, -19.9R), near-ATH FOMO (<15% DD: -12.2R), deep bleeds (>55% DD: 70% rugs)
    // - BSC: focus on <$250K with >=2 smart wallets holding (above $250K: 3.8% 2x, -3.9R; 0 smarts: 60% rugs)
    if (strictMidcap) {
      if (c === 'solana' && !isMultiSmart) {
        if (ageHours > 0 && ageHours < 3) continue;
        if (!isVeteranRevival && (dd < 15 || dd > 55)) continue;
      }
      if (c === 'bsc') {
        if (liveMcap >= 250000) continue;
        if (sm.holding < 2) continue;
      }
    }

    const qualifies = isWalletFirst || isBscSmartEarly || (isVeteranRevival && score >= 65) || score >= cfg.minScore || (sm.strongSmart && score >= 58);
    if (!qualifies) continue;

    const key = `${c}:${mint}:signal`;
    const prev = getAlertRecord(key);
    if (prev && (now - Number(prev.sent_at || 0)) < SIGNAL_COOLDOWN_MS) continue;

    // On first-ever run, seed older signals (>6h) silently so we never flood on setup
    const ageSinceFirstSeen = now - Number(sig.first_seen_at || now);
    if (isFirstEverRun && ageSinceFirstSeen > 6 * 3600 * 1000) {
      markAlertSent(key, now);
      continue;
    }

    signalCandidates.push({ sig, key, chain: c, mint, sm, isMultiSmart });
  }

  // Live pre-send check via DexScreener: block decaying volume, dead 5m tape, or active 5m dumps right before sending
  const liveCandidates = [];
  if (signalCandidates.length) {
    const dexByChain = new Map();
    for (const c of [...new Set(signalCandidates.map((x) => x.chain))]) {
      const mints = signalCandidates.filter((x) => x.chain === c).map((x) => x.mint);
      try {
        dexByChain.set(c, await getDexTokensBatch(mints, c));
      } catch {
        dexByChain.set(c, new Map());
      }
    }

    for (const item of signalCandidates) {
      const pair = dexByChain.get(item.chain)?.get(item.mint);
      let liveMeta = null;
      if (pair) {
        const curMcap = Number(pair.marketCap || pair.fdv || item.sig.mcap || 0);
        const curLiq = Number(pair.liquidity?.usd || item.sig.liquidity || 0);
        const vol5m = Number(pair.volume?.m5 || 0);
        const vol1h = Number(pair.volume?.h1 || item.sig.volume_1h || 0);
        const vol6h = Number(pair.volume?.h6 || 0);
        const chg5m = Number(pair.priceChange?.m5 || 0);
        const chg1h = Number(pair.priceChange?.h1 || item.sig.price_change_1h || 0);

        const minVol1h = item.sm.strongSmart ? (item.chain === 'bsc' ? 6000 : 8000) : (item.chain === 'bsc' ? 10000 : 15000);
        const avgHourly6h = vol6h / 6;
        const isVolDecaying = avgHourly6h > 0 && vol1h < avgHourly6h * 0.35 && vol1h < 35000;
        const isDeadTape5m = vol5m < 1200;
        const isDumpingNow = chg5m <= -8 || chg1h <= -15;

        if (curMcap < 25000 || curLiq < 6000 || vol1h < minVol1h || isVolDecaying || isDeadTape5m || isDumpingNow) {
          continue;
        }
        // Reference = the MCap the call was made at (fresh journal entry, else the scan-time MCap)
        const jRow = db.prepare(`
          SELECT entry_mcap, created_at, factors_json, stream_label FROM signal_journal
          WHERE mint = ? AND COALESCE(chain, 'solana') = ?
          ORDER BY created_at DESC LIMIT 1
        `).get(item.mint, item.chain);
        const jFresh = jRow && (now - Number(jRow.created_at || 0)) <= 20 * 60 * 1000 && !/"alertMcap"/.test(String(jRow.factors_json || ''));
        const signalMcap = jFresh ? Number(jRow.entry_mcap || 0) : Number(item.sig.mcap || 0);
        const runUpPct = signalMcap > 0 ? ((curMcap / signalMcap) - 1) * 100 : 0;
        const createdMs = Number(pair.pairCreatedAt || 0);
        const ageMin = createdMs > 0 ? (Date.now() - createdMs) / 60000 : NaN;

        // Re-verify strict mid-cap edge with live DexScreener age & MCap
        if (strictMidcap) {
          if (item.chain === 'solana' && !item.isMultiSmart && Number.isFinite(ageMin) && ageMin < FRESH_POOL_MIN) {
            continue;
          }
          if (item.chain === 'bsc' && curMcap >= 250000) {
            continue;
          }
        }

        item.sig = { ...item.sig, mcap: curMcap, liquidity: curLiq, volume_1h: vol1h, price_change_1h: chg1h };
        const jAgeMin = jRow ? (now - Number(jRow.created_at || 0)) / 60000 : 0;
        const prior = jRow && !jFresh && Number(jRow.entry_mcap || 0) > 0 && jAgeMin <= 24 * 60
          && !/"alertMcap"|"tgAlertMcap"/.test(String(jRow.factors_json || ''))
          ? { mcap: Number(jRow.entry_mcap), ageMin: jAgeMin, label: jRow.stream_label || '', runUpPct: ((curMcap / Number(jRow.entry_mcap)) - 1) * 100 }
          : null;
        liveMeta = {
          prior,
          vol5m, vol6h, chg5m,
          priceUsd: Number(pair.priceUsd || 0),
          signalMcap, runUpPct, ageMin,
          dexId: String(pair.dexId || '')
        };
      }
      liveCandidates.push({ ...item, liveMeta });
    }
  }

  // Cap per-run sends (max 2 on first run, max 5 normally)
  const maxSignalSends = isFirstEverRun ? 2 : 5;
  let sentSignals = 0;
  let errors = 0;

  for (const { sig, key, chain, mint, liveMeta } of liveCandidates.slice(0, maxSignalSends)) {
    const { text, keyboard } = formatSignalMessage(sig, liveMeta);
    const res = await sendTelegramMessage(text, keyboard);
    if (res.ok) {
      markAlertSent(key, now);
      if (liveMeta) {
        try {
          const alertAt = Date.now();
          if (!rebaseJournalToAlert(chain, mint, Number(sig.mcap || 0), liveMeta.priceUsd, alertAt)) {
            markTgAlertBase(chain, mint, Number(sig.mcap || 0), alertAt);
          }
        } catch (e) {
          console.error(`[tg] journal rebase failed $${sig.symbol}:`, e?.message || e);
        }
      }
      sentSignals++;
      await sleep(350);
    } else {
      errors++;
      console.error(`[tg] Failed to send signal $${sig.symbol}:`, res.reason);
    }
  }

  // On first run, mark remaining active candidates as baseline so next tick only alerts genuinely new ones
  if (isFirstEverRun && liveCandidates.length > maxSignalSends) {
    for (const { key } of liveCandidates.slice(maxSignalSends)) {
      markAlertSent(key, now);
    }
  }

  // 2) Check open journal milestones (2x / 3x / 5x / 10x)
  const recentJournal = db.prepare(`
    SELECT * FROM signal_journal
    WHERE created_at >= ?
    ORDER BY max_x DESC
    LIMIT 60
  `).all(now - 48 * 3600 * 1000);

  let sentMilestones = 0;
  for (const jr of recentJournal) {
    let row = jr;
    let rf = {};
    try { rf = JSON.parse(jr.factors_json || '{}') || {}; } catch {}
    const tgBase = Number(rf.tgAlertMcap || 0);
    if (tgBase > 0) {
      const cur = Number(jr.current_mcap || 0);
      const tgPeak = Math.max(Number(rf.tgPeakMcap || tgBase), cur);
      if (tgPeak > Number(rf.tgPeakMcap || 0)) {
        rf.tgPeakMcap = Math.round(tgPeak);
        try { db.prepare('UPDATE signal_journal SET factors_json = ? WHERE id = ?').run(JSON.stringify(rf), jr.id); } catch {}
      }
      row = {
        ...jr,
        entry_mcap: tgBase,
        peak_mcap: tgPeak,
        max_x: tgPeak / tgBase,
        max_dd_pct: cur > 0 && tgPeak > 0 ? ((cur / tgPeak) - 1) * 100 : 0
      };
    }
    const c = normalizeChain(row.chain);
    const mint = normalizeAddress(row.mint, c);
    if (!mint || isPurged(mint)) continue;

    // X-alerts only for tokens whose signal actually reached Telegram: a '2x HIT' for a call the reader never
    // got (journaled by an allowed setup but stopped by the Telegram filters) is noise, e.g. $ACR 2026-12-09
    if (!getAlertRecord(`${c}:${mint}:signal`)) continue;

    const maxX = Number(row.max_x || 1);
    let highestNewMilestone = 0;
    const keysToMark = [];

    for (const m of MILESTONES) {
      if (maxX >= m) {
        const mKey = `${c}:${mint}:milestone:${m}x`;
        if (!getAlertRecord(mKey)) {
          highestNewMilestone = m;
          keysToMark.push(mKey);
        }
      }
    }

    if (highestNewMilestone > 0) {
      const entryMcap = Number(row.entry_mcap || 0);
      const curMcap = Number(row.current_mcap || 0);
      const alreadyDeadOrDumped =
        String(row.verdict || '').includes('RUG') ||
        Number(row.max_dd_pct || 0) <= -90 ||
        (entryMcap > 0 && curMcap > 0 && curMcap < entryMcap * 1.15);

      // Silently mark milestones on first run or if token spiked & already crashed before cron saw it
      if (isFirstEverRun || alreadyDeadOrDumped) {
        for (const k of keysToMark) markAlertSent(k, now);
        continue;
      }
      if (sentMilestones >= 3) break;
      const { text, keyboard } = formatMilestoneMessage(row, highestNewMilestone);
      const res = await sendTelegramMessage(text, keyboard);
      if (res.ok) {
        for (const k of keysToMark) markAlertSent(k, now);
        sentMilestones++;
        await sleep(350);
      } else {
        errors++;
        console.error(`[tg] Failed to send milestone $${row.symbol} ${highestNewMilestone}x:`, res.reason);
      }
    }
  }

  if (sentSignals > 0 || sentMilestones > 0) {
    addLog('telegram', `Отправлено в Telegram: ${sentSignals} сигналов, ${sentMilestones} икс-хитов`, 'info');
  }

  return {
    skipped: false,
    isFirstEverRun,
    pingOk: pingResult ? pingResult.ok : null,
    pingReason: pingResult && !pingResult.ok ? pingResult.reason : null,
    sentSignals,
    sentMilestones,
    errors
  };
}

function formatPaperOpenMessage(trade) {
  const c = normalizeChain(trade.chain);
  const chainBadge = c === 'bsc' ? '🟡 BNB' : '🟣 SOL';
  const symbol = escapeHtml(trade.symbol || 'TOKEN');
  const setupLabel = escapeHtml(trade.setupLabel || trade.setup?.label || 'Paper Setup');
  const score = Math.round(Number(trade.score || 0));
  const slPct = Math.round(Number(trade.slPct ?? trade.setup?.slPct ?? 0.40) * 100);
  const betUsd = Number(trade.betUsd || 20);
  const entryMcap = Number(trade.entryMcap || 0);
  const fillMcap = Number(trade.fillMcap || entryMcap);
  const liq = Number(trade.liquidity || 0);
  const vol1h = Number(trade.vol1h || 0);
  const vol5m = Number(trade.vol5m || 0);
  const ch1h = Number(trade.ch1h || 0);
  const cvd = Number(trade.cvdPct || 50);
  const dd = Math.abs(Number(trade.drawdownPct || 0));
  const ageH = Number(trade.ageHours || 0);
  const smartCnt = Number(trade.smartHoldingCount || 0);

  const vol5mPart = vol5m > 0 ? ` (5м: <b>${fmtUsd(vol5m)}</b>)` : '';
  const agePart = ageH > 0 ? ` | Возраст: <b>${fmtAgeMin(ageH * 60)}</b>` : '';
  const smartLine = smartCnt > 0 ? `🧠 Смарты держат: <b>${smartCnt}</b>` : null;

  const isSleeper = trade.setup?.id === 'sol_sleeper' || trade.setupId === 'sol_sleeper';
  const setupMeta = isSleeper && Number(trade.firstWavePeak || 0) > 0
    ? `(1-я волна <b>${fmtUsd(trade.firstWavePeak)}</b> • <b>${Number(trade.fromLowX || 1).toFixed(1)}x</b> от дна)`
    : `(Score <b>${score}/100</b>)`;

  const lines = [
    `📝 <b>НОВАЯ СДЕЛКА #${trade.id}</b> • ${chainBadge}`,
    `<b>$${symbol}</b> — <b>${setupLabel}</b> ${setupMeta}`,
    ``,
    `💰 Вход: <b>${fmtUsd(entryMcap)}</b> (fill <b>${fmtUsd(fillMcap)}</b>) • Ставка: <b>$${betUsd}</b>`,
    `💧 Liq: <b>${fmtUsd(liq)}</b> | Vol 1h: <b>${fmtUsd(vol1h)}</b>${vol5mPart}`,
    `📊 CVD: <b>${cvd.toFixed(0)}%</b> | Откат: <b>-${dd.toFixed(0)}%</b>${agePart} | 1ч: <b>${fmtPct(ch1h)}</b>`,
    smartLine,
    `🎯 План: SL <b>-${slPct}%</b> | TP1 <b>2x (50%, трейл -40%)</b> → TP2 <b>4x (40%)</b> → TP3 <b>10x (10%)</b>`,
    ``,
    `CA: <code>${escapeHtml(trade.mint)}</code>`
  ].filter((l) => l !== null);

  const links = buildTokenLinks(trade.mint, c);
  const keyboard = {
    inline_keyboard: [
      [
        { text: '⚡ Открыть в GMGN', url: links.gmgn },
        { text: '📈 DexScreener', url: links.dex }
      ],
      [
        { text: '📝 Открыть Бумажный трейд', url: links.radar }
      ]
    ]
  };
  return { text: lines.join('\n'), keyboard };
}

function formatPaperEventMessage(trade, ev, cashUsd = null) {
  const c = normalizeChain(trade.chain);
  const chainBadge = c === 'bsc' ? '🟡 BNB' : '🟣 SOL';
  const symbol = escapeHtml(trade.symbol || 'TOKEN');
  const entryMcap = Number(trade.entry_mcap || 0);
  const fillMcap = Number(trade.fill_mcap || entryMcap || 1);
  const curMcap = Number(trade.cur_mcap || ev?.mcap || 0);
  const peakMcap = Number(trade.peak_mcap || curMcap);
  const betUsd = Number(trade.bet_usd || 20);
  const netCost = Number(trade.net_cost_usd || betUsd);
  const remShare = Number(trade.remaining_share || 0);
  const realized = Number(trade.realized_usd || 0);
  const isClosed = trade.status === 'CLOSED' || remShare <= 0.0001;
  const markVal = !isClosed && remShare > 0 ? netCost * remShare * (curMcap / fillMcap) : 0;
  const totalVal = realized + markVal;
  const pnlUsd = totalVal - betUsd;
  const pnlPct = betUsd > 0 ? (pnlUsd / betUsd) * 100 : 0;
  const pnlStr = `${pnlUsd >= 0 ? '+' : ''}$${pnlUsd.toFixed(2)} (${pnlPct >= 0 ? '+' : ''}${pnlPct.toFixed(1)}%)`;
  const xCur = fillMcap > 0 ? (curMcap / fillMcap) : 0;
  const evType = String(ev?.type || trade.exit_reason || 'EVENT');

  let header = '';
  if (evType.startsWith('TP3')) header = `🚀🚀🚀 <b>TP3 10x HIT!</b> • #${trade.id} • ${chainBadge}`;
  else if (evType.startsWith('TP2')) header = `🚀 <b>TP2 4x HIT!</b> • #${trade.id} • ${chainBadge}`;
  else if (evType.startsWith('TP1')) header = `✅ <b>TP1 2x HIT!</b> • #${trade.id} • ${chainBadge}`;
  else if (evType === 'TRAIL_SL') header = `🛡 <b>ТРЕЙЛ-СТОП (${escapeHtml(trade.exit_reason || 'Трейл -40%')})</b> • #${trade.id} • ${chainBadge}`;
  else if (evType === 'PROTECT_SL') header = `🛡 <b>ЗАЩИТНЫЙ СТОП (${escapeHtml(trade.exit_reason || 'Защита -15%')})</b> • #${trade.id} • ${chainBadge}`;
  else if (evType === 'SL') header = `🛑 <b>СТОП (${escapeHtml(trade.exit_reason || 'SL')})</b> • #${trade.id} • ${chainBadge}`;
  else if (evType === 'RUG') header = `💀 <b>RUG (нет ликвы)</b> • #${trade.id} • ${chainBadge}`;
  else header = `⏱ <b>ЗАКРЫТА (${escapeHtml(trade.exit_reason || evType)})</b> • #${trade.id} • ${chainBadge}`;

  const lines = [
    header,
    `<b>$${symbol}</b> — ${escapeHtml(trade.setup_label || '')}`,
    ``
  ];

  if (!isClosed) {
    const soldPct = Math.round(Number(ev?.share || 0) * 100);
    const remPct = Math.round(remShare * 100);
    lines.push(`Продано <b>${soldPct}%</b> → <b>+$${Number(ev?.usd || 0).toFixed(2)}</b> (осталось <b>${remPct}%</b>)`);
    lines.push(`Вход: <b>${fmtUsd(entryMcap)}</b> → Сейчас: <b>${fmtUsd(curMcap)}</b> (<b>${xCur.toFixed(2)}x</b>)`);
    lines.push(`Зафиксировано: <b>$${realized.toFixed(2)}</b> | В позиции: <b>~$${markVal.toFixed(2)}</b>`);
    if (evType.startsWith('TP1') && !trade.tp2_hit) {
      const trailDd = Number(process.env.PAPER_POST_TP1_TRAIL_DD || 0.40);
      const trailFloorX = Number(process.env.PAPER_POST_TP1_FLOOR_X || 1.0);
      const peakX = fillMcap > 0 ? Math.max(2.0, peakMcap / fillMcap) : 2.0;
      const trailStopX = Math.max(trailFloorX, peakX * (1 - trailDd));
      const trailMcap = fillMcap * trailStopX;
      lines.push(`🛡 Трейл-стоп: <b>${trailStopX.toFixed(2)}x</b> (<b>${fmtUsd(trailMcap)}</b>, -${Math.round(trailDd * 100)}% от пика, пол ${trailFloorX.toFixed(1)}x)`);
    } else if (evType.startsWith('TP2')) {
      const tailDd = Number(process.env.PAPER_MOONBAG_TRAIL_DD || 0.50);
      const tailFloorX = Number(process.env.PAPER_MOONBAG_FLOOR_X || 2.0);
      lines.push(`🌙 Хвост <b>${remPct}%</b> под трейл-стопом <b>-${Math.round(tailDd * 100)}%</b> от пика (пол <b>${tailFloorX.toFixed(1)}x</b>) до <b>10x</b>`);
    }
    lines.push(`💼 PnL по сделке: <b>${pnlStr}</b>`);
  } else {
    lines.push(`Вход: <b>${fmtUsd(entryMcap)}</b> → Выход: <b>${fmtUsd(curMcap)}</b> (пик: <b>${fmtUsd(peakMcap)}</b>)`);
    lines.push(`Возврат: <b>$${realized.toFixed(2)}</b> из <b>$${betUsd}</b> → <b>${pnlStr}</b>`);
    if (cashUsd !== null && Number.isFinite(Number(cashUsd))) {
      lines.push(`💼 Свободный банк: <b>$${Number(cashUsd).toFixed(2)}</b>`);
    }
  }

  lines.push(``);
  lines.push(`CA: <code>${escapeHtml(trade.mint)}</code>`);

  const links = buildTokenLinks(trade.mint, c);
  const keyboard = {
    inline_keyboard: [
      [
        { text: '⚡ GMGN', url: links.gmgn },
        { text: '📈 DexScreener', url: links.dex }
      ]
    ]
  };
  return { text: lines.join('\n'), keyboard };
}

async function sendPaperOpenAlert(trade) {
  const mode = getTgMode();
  if (mode !== 'paper' && mode !== 'both') return { skipped: true, reason: 'mode' };
  const cfg = getTgConfig();
  if (!cfg.enabled) return { skipped: true, reason: 'not_configured' };

  const key = `paper:${trade.id}:open`;
  if (getAlertRecord(key)) return { skipped: true, reason: 'already_sent' };

  const { text, keyboard } = formatPaperOpenMessage(trade);
  const res = await sendTelegramMessage(text, keyboard);
  if (res.ok) {
    markAlertSent(key, Date.now());
    try { addLog('telegram', `[PAPER TG] Открыта сделка #${trade.id} $${trade.symbol} @ ${fmtUsd(trade.entryMcap)}`, 'info'); } catch {}
  } else {
    console.error(`[tg] Failed to send paper open #$${trade.symbol}:`, res.reason);
  }
  return res;
}

async function sendPaperEventAlert(trade, ev, cashUsd = null) {
  const mode = getTgMode();
  if (mode !== 'paper' && mode !== 'both') return { skipped: true, reason: 'mode' };
  const cfg = getTgConfig();
  if (!cfg.enabled) return { skipped: true, reason: 'not_configured' };

  const evType = String(ev?.type || trade.exit_reason || 'event');
  const key = `paper:${trade.id}:${evType}`;
  if (getAlertRecord(key)) return { skipped: true, reason: 'already_sent' };

  const { text, keyboard } = formatPaperEventMessage(trade, ev, cashUsd);
  const res = await sendTelegramMessage(text, keyboard);
  if (res.ok) {
    markAlertSent(key, Date.now());
    try { addLog('telegram', `[PAPER TG] #${trade.id} $${trade.symbol}: ${evType}`, 'info'); } catch {}
  } else {
    console.error(`[tg] Failed to send paper event #${trade.id} ${evType}:`, res.reason);
  }
  return res;
}

function formatSleeperWakeupMessage(call) {
  const sym = escapeHtml(call.symbol || 'TOKEN');
  const srcLabel = call.source === 'manual' ? 'ручной список' : call.source === 'migration' ? 'миграция PumpSwap' : 'радар';
  const ageTxt = call.ageHours >= 48 ? `${Math.round(call.ageHours / 24)}д` : `${Math.round(call.ageHours || 0)}ч`;
  const lines = [
    `🌱 <b>ПРОБУЖДЕНИЕ СПЯЩЕГО • 🟣 SOL</b>`,
    `<b>$${sym}</b> <i>(${srcLabel} • ${ageTxt})</i>`,
    ``,
    `📉 1-я волна: <b>${fmtUsd(call.firstWavePeak)}</b> → дно: <b>${fmtUsd(call.troughMcap)}</b>`,
    `🚀 Сейчас: <b>${fmtUsd(call.entryMcap)}</b> (<b>${Number(call.fromLowX || 1).toFixed(1)}x</b> от дна) | Liq: <b>${fmtUsd(call.liq)}</b>`,
    `📈 Vol 1h: <b>${fmtUsd(call.vol1h)}</b> (5м: ${fmtUsd(call.vol5m)}) | 1ч: <b>${fmtPct(call.ch1h)}</b>`,
    `🟢 Покупки 1ч: <b>${Number(call.buyRatio || 50).toFixed(0)}%</b> (${call.buys1h || 0}B / ${call.sells1h || 0}S)`,
    `🧪 <i>До трендов • сбор статистики (без авто-входа)</i>`,
    ``,
    `CA: <code>${escapeHtml(call.mint)}</code>`
  ];
  const links = buildTokenLinks(call.mint, 'solana');
  const keyboard = {
    inline_keyboard: [
      [
        { text: '⚡ GMGN', url: links.gmgn },
        { text: '📈 DexScreener', url: links.dex }
      ]
    ]
  };
  return { text: lines.join('\n'), keyboard };
}

async function sendSleeperWakeupAlert(call) {
  if (process.env.TG_SLEEPERS === '0') return { skipped: true, reason: 'disabled' };
  const cfg = getTgConfig();
  if (!cfg.enabled) return { skipped: true, reason: 'not_configured' };

  const key = `sleeper:${call.mint}`;
  const prev = getAlertRecord(key);
  if (prev && Date.now() - Number(prev.sent_at || 0) < 48 * 3600 * 1000) {
    return { skipped: true, reason: 'cooldown' };
  }

  const { text, keyboard } = formatSleeperWakeupMessage(call);
  const res = await sendTelegramMessage(text, keyboard);
  if (res.ok) {
    markAlertSent(key, Date.now());
    try { addLog('telegram', `[SLEEPER TG] 🌱 $${call.symbol} @ ${fmtUsd(call.entryMcap)}`, 'info'); } catch {}
  } else {
    console.error(`[tg] Failed to send sleeper alert $${call.symbol}:`, res.reason);
  }
  return res;
}

module.exports = {
  getTgConfig,
  getTgMode,
  sendTelegramMessage,
  sendTestPing,
  dispatchTelegramAlerts,
  formatPaperOpenMessage,
  formatPaperEventMessage,
  sendPaperOpenAlert,
  sendPaperEventAlert,
  formatSleeperWakeupMessage,
  sendSleeperWakeupAlert,
  exportTgAlertKeys,
  hydrateTgAlertKeys
};
