'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { getSettings, addLog } = require('./db');
const { runMarketScan } = require('./scanner');
const { updateJournalOutcomes, purgeDangerousJournalEntries } = require('./journal');
const { runWalletDiscovery, scanSmartWalletBuys } = require('./walletEngine');
const { hydrateDbFromSnapshot, embedSnapshotIntoHtml } = require('./snapshot');

const INDEX_HTML_PATH = path.join(__dirname, '..', 'public', 'index.html');
const SNAPSHOT_JSON_PATH = path.join(__dirname, '..', 'public', 'snapshot.json');

async function main() {
  const startedAt = Date.now();
  console.log('[cron] Starting 24/7 Radar Auto-Scan...');

  const hydrated = hydrateDbFromSnapshot();
  console.log('[cron] DB hydrate:', JSON.stringify(hydrated));
  const purged = purgeDangerousJournalEntries();
  if (purged > 0) console.log('[cron] Purged dangerous journal entries:', purged);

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

  for (const chain of ['solana', 'bsc']) {
    try {
      const res = await runMarketScan(chain);
      console.log(`[cron] Market scan (${chain}):`, JSON.stringify(res));
    } catch (err) {
      console.error(`[cron] Market scan (${chain}) failed:`, err?.message || err);
      addLog('cron', `[${chain.toUpperCase()}] Ошибка авто-скана: ${err?.message || err}`, 'error');
    }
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
      const wRes = await runWalletDiscovery('solana', { maxHeliusAudits: 12 });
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

  const ok = embedSnapshotIntoHtml();
  if (!ok) {
    throw new Error('embedSnapshotIntoHtml() returned false');
  }

  // Strict leak guard: ensure HELIUS_API_KEY never appears in public files
  if (hasHelius && settings.heliusApiKey.length >= 12) {
    const key = settings.heliusApiKey;
    const html = fs.readFileSync(INDEX_HTML_PATH, 'utf8');
    const json = fs.readFileSync(SNAPSHOT_JSON_PATH, 'utf8');
    if (html.includes(key) || json.includes(key)) {
      throw new Error('SECURITY ABORT: HELIUS_API_KEY detected in public snapshot output!');
    }
  }

  const elapsedSec = ((Date.now() - startedAt) / 1000).toFixed(1);
  console.log(`[cron] Completed cleanly in ${elapsedSec}s.`);
}

main().catch((err) => {
  console.error('[cron] Fatal error:', err?.message || err);
  process.exit(1);
});
