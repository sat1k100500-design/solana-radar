'use strict';

const { db, addLog } = require('./db');
const { CHAIN_META, PURGED_MINTS, normalizeChain, normalizeAddress } = require('./config');

const RADAR_LIVE_URL = process.env.RADAR_PUBLIC_URL || 'https://sat1k100500-design.github.io/solana-radar/';
const SIGNAL_COOLDOWN_MS = 24 * 3600 * 1000;
const MILESTONES = [2, 3, 5, 10];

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

function buildEntryHint(sig) {
  const ch1h = Number(sig.price_change_1h || 0);
  const dd = Math.abs(Number(sig.drawdown_pct || 0));
  if (ch1h >= 65) return `⚠️ Перегрет (${fmtPct(ch1h)} за 1ч) — лучше ждать откат`;
  if (ch1h >= 35 && dd < 12) return `🟡 Импульс (${fmtPct(ch1h)} за 1ч) — заходи аккуратно`;
  if (dd >= 20) return `✅ Откат от ATH (-${dd.toFixed(0)}%) — комфортный вход`;
  return `✅ Спокойная база — нормальный вход`;
}

function getHoldingSmartCount(sig) {
  try {
    const payload = typeof sig.payload_json === 'string'
      ? JSON.parse(sig.payload_json || '{}')
      : (sig.payload || {});
    const list = Array.isArray(payload.walletsInside)
      ? payload.walletsInside
      : (Array.isArray(sig.walletsInside) ? sig.walletsInside : null);
    if (list && list.length) {
      return list.filter((w) => w && w.ok && w.tier !== 'New Whale').length;
    }
  } catch {}
  const m = String(sig.smart_summary || '').match(/(\d+)\s*\/\s*\d+\s*держат/i);
  if (m) return Number(m[1] || 0);
  return 0;
}

function formatSignalMessage(sig) {
  const c = normalizeChain(sig.chain);
  const meta = CHAIN_META[c] || CHAIN_META.solana;
  const chainBadge = c === 'bsc' ? '🟡 BNB' : '🟣 SOL';
  const smarts = Number(sig.smart_wallets_count || 0);
  const holdingSmarts = getHoldingSmartCount(sig);
  const score = Number(sig.score || 0);
  const streamName = sig.stream_label || sig.stream || 'Radar';
  const cvd = Number(sig.cvd_pct || 50);
  const top10 = Number(sig.top10_pct ?? -1);
  const top10Text = top10 >= 0 ? `${top10.toFixed(1)}%` : 'н/д';
  const devText = sig.dev_status || 'н/д';
  const smartLine = holdingSmarts > 0
    ? `🧠 Смарты держат: <b>${holdingSmarts}</b>${sig.smart_summary ? ` (${escapeHtml(sig.smart_summary.slice(0, 80))})` : ''}`
    : (smarts > 0
      ? `🧠 Смарты: <b>0 держат</b> (вышли: ${smarts})`
      : `🧠 Смарты внутри: 0`);

  const isWf = (sig.stream === 'wallet' || sig.stream === 'wallet_first') && holdingSmarts > 0;
  const headerTag = isWf
    ? '🚨 <b>WALLET-FIRST</b>'
    : (holdingSmarts > 0 && score >= 75 ? '🔥 <b>TOP A+ СИГНАЛ</b>' : '📡 <b>НОВЫЙ СИГНАЛ</b>');

  const lines = [
    `${headerTag} • ${chainBadge}`,
    `<b>$${escapeHtml(sig.symbol || 'TOKEN')}</b> — Score <b>${score}/100</b>`,
    `Поток: <i>${escapeHtml(streamName)}</i>`,
    ``,
    `💰 MCap: <b>${fmtUsd(sig.mcap)}</b> | Liq: <b>${fmtUsd(sig.liquidity)}</b>`,
    `📈 Vol 1h: <b>${fmtUsd(sig.volume_1h)}</b> | 1ч: <b>${fmtPct(sig.price_change_1h)}</b>`,
    `📊 CVD: <b>${cvd.toFixed(0)}%</b> | Top-10: <b>${top10Text}</b> | Dev: <b>${escapeHtml(devText)}</b>`,
    smartLine,
    `🎯 ${buildEntryHint(sig)}`,
    ``,
    `CA: <code>${escapeHtml(sig.mint)}</code>`
  ];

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

  const signalCandidates = [];
  for (const sig of activeSignals) {
    const c = normalizeChain(sig.chain);
    const mint = normalizeAddress(sig.mint, c);
    if (!mint || isPurged(mint)) continue;

    const score = Number(sig.score || 0);
    const holdingSmarts = getHoldingSmartCount(sig);
    const liveMcap = Number(sig.mcap || 0);
    const liveLiq = Number(sig.liquidity || 0);
    const liveVol1h = Number(sig.volume_1h || 0);
    const liveChg1h = Number(sig.price_change_1h || 0);
    if (liveMcap < 25000 || liveLiq < 6000 || liveVol1h < 2500) continue;
    if (liveChg1h <= -20) continue;
    const jEntry = db.prepare(`
      SELECT entry_mcap FROM signal_journal
      WHERE mint = ? AND COALESCE(chain, 'solana') = ?
      ORDER BY created_at DESC LIMIT 1
    `).get(mint, c);
    if (jEntry && Number(jEntry.entry_mcap || 0) > 0 && liveMcap <= Number(jEntry.entry_mcap) * 0.75) continue;
    const isWalletFirst = (sig.stream === 'wallet' || sig.stream === 'wallet_first') && holdingSmarts >= 1;
    const qualifies = isWalletFirst || score >= cfg.minScore || (holdingSmarts >= 1 && score >= 55);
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

    signalCandidates.push({ sig, key });
  }

  // Cap per-run sends (max 2 on first run, max 5 normally)
  const maxSignalSends = isFirstEverRun ? 2 : 5;
  let sentSignals = 0;
  let errors = 0;

  for (const { sig, key } of signalCandidates.slice(0, maxSignalSends)) {
    const { text, keyboard } = formatSignalMessage(sig);
    const res = await sendTelegramMessage(text, keyboard);
    if (res.ok) {
      markAlertSent(key, now);
      sentSignals++;
      await sleep(350);
    } else {
      errors++;
      console.error(`[tg] Failed to send signal $${sig.symbol}:`, res.reason);
    }
  }

  // On first run, mark remaining active candidates as baseline so next tick only alerts genuinely new ones
  if (isFirstEverRun && signalCandidates.length > maxSignalSends) {
    for (const { key } of signalCandidates.slice(maxSignalSends)) {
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
  for (const row of recentJournal) {
    const c = normalizeChain(row.chain);
    const mint = normalizeAddress(row.mint, c);
    if (!mint || isPurged(mint)) continue;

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

module.exports = {
  getTgConfig,
  sendTelegramMessage,
  sendTestPing,
  dispatchTelegramAlerts,
  exportTgAlertKeys,
  hydrateTgAlertKeys
};
