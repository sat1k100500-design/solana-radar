'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { getSettings, addLog } = require('./db');
const { runMarketScan } = require('./scanner');
const { updateJournalOutcomes, purgeDangerousJournalEntries } = require('./journal');
const { runWalletDiscovery, scanSmartWalletBuys } = require('./walletEngine');
const { hydrateDbFromSnapshot, embedSnapshotIntoHtml } = require('./snapshot');
const { dispatchTelegramAlerts, sendTestPing } = require('./telegram');

const INDEX_HTML_PATH = path.join(__dirname, '..', 'public', 'index.html');
const SNAPSHOT_JSON_PATH = path.join(__dirname, '..', 'public', 'snapshot.json');

async function main() {
  const startedAt = Date.now();
  console.log('[cron] Starting 24/7 Radar Auto-Scan...');

  const hydrated = hydrateDbFromSnapshot();
  console.log('[cron] DB hydrate:', JSON.stringify(hydrated));
  const purged = purgeDangerousJournalEntries();
  if (purged > 0) console.log('[cron] Purged dangerous journal entries:', purged);

  if (String(process.env.TG_SEND_TEST_PING || '').toLowerCase() === 'true') {
    const pingRes = await sendTestPing();
    console.log('[cron] Fast Telegram test ping:', JSON.stringify(pingRes));
    return;
  }

  const settings = getSettings();
  const hasHelius = Boolean(settings.heliusApiKey);

  // Wallet-First 2.0: poll latest buys of our top Tier-S/A Solana wallets BEFORE market scan
  if (hasHelius) {
    try {
      const wfRes = await scanSmartWalletBuys('solana', 10);
      console.log('[cron] Wallet-First 2.0 (solana):', JSON.stringify(wfRes));
    } catch (err) {
      console.error('[cron] Wallet-First 2.0 failed:', err?.message || err);
    }
  }

  for (const chain of ['solana', 'bsc', 'eth']) {
    try {
      const res = await runMarketScan(chain);
      console.log(`[cron] Market scan (${chain}):`, JSON.stringify(res));
    } catch (err) {
      console.error(`[cron] Market scan (${chain}) failed:`, err?.message || err);
      addLog('cron', `[${chain.toUpperCase()}] Ошибка авто-скана: ${err?.message || err}`, 'error');
    }
  }

  // Fast path: alert on fresh signals immediately (the slow journal/wallet jobs below can hit the job timeout)
  try {
    const tgFast = await dispatchTelegramAlerts({});
    console.log('[cron] Telegram alerts (fast):', JSON.stringify(tgFast));
  } catch (err) {
    console.error('[cron] Telegram alerts (fast) failed:', err?.message || err);
  }

  try {
    const updated = await updateJournalOutcomes();
    console.log(`[cron] Journal outcomes updated: ${updated}`);
  } catch (err) {
    console.error('[cron] Journal outcomes update failed:', err?.message || err);
    addLog('cron', `Ошибка обновления цен/OHLCV журнала: ${err?.message || err}`, 'error');
  }

  if (hasHelius) {
    try {
      const wRes = await runWalletDiscovery('solana', { maxHeliusAudits: 3 });
      console.log('[cron] Helius wallet discovery (solana):', JSON.stringify(wRes));
    } catch (err) {
      console.error('[cron] Helius wallet discovery failed:', err?.message || err);
      addLog('cron', `[SOL] Ошибка Helius-аудита: ${err?.message || err}`, 'error');
    }
  } else {
    console.log('[cron] HELIUS_API_KEY not configured; skipping Helius wallet audit');
  }

  try {
    const bscWRes = await runWalletDiscovery('bsc');
    console.log('[cron] Wallet discovery (bsc):', JSON.stringify(bscWRes));
  } catch (err) {
    console.error('[cron] Wallet discovery (bsc) failed:', err?.message || err);
  }

  try {
    const sendPing = String(process.env.TG_SEND_TEST_PING || '').toLowerCase() === 'true';
    const tgRes = await dispatchTelegramAlerts({ sendPing });
    console.log('[cron] Telegram alerts:', JSON.stringify(tgRes));
  } catch (err) {
    console.error('[cron] Telegram alerts failed:', err?.message || err);
  }

  const ok = embedSnapshotIntoHtml();
  if (!ok) {
    throw new Error('embedSnapshotIntoHtml() returned false');
  }

  // Strict leak guard: ensure secrets NEVER appear in public files
  const secretsToGuard = [
    ['HELIUS_API_KEY', hasHelius ? settings.heliusApiKey : ''],
    ['TG_BOT_TOKEN', String(process.env.TG_BOT_TOKEN || '').trim()]
  ].filter(([, val]) => val && val.length >= 12);

  if (secretsToGuard.length) {
    const html = fs.readFileSync(INDEX_HTML_PATH, 'utf8');
    const json = fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8');
    for (const [name, val] of secretsToGuard) {
      if (html.includes(val) || json.includes(val)) {
        throw new Error(`SECURITY ABORT: ${name} detected in public snapshot output!`);
      }
    }
  }

  const elapsedSec = ((Date.now() - startedAt) / 1000).toFixed(1);
  console.log(`[cron] Completed cleanly in ${elapsedSec}s.`);
}

main().catch((err) => {
  console.error('[cron] Fatal error:', err?.message || err);
  process.exit(1);
});
