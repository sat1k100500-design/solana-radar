'use strict';

/**
 * 24/7 local PC runner (replaces the 15-min GitHub Actions cron while the PC is on).
 *
 *  FAST loop  (~every FAST_SEC): Wallet-First buys → market scan (SOL; BSC every other cycle) → Telegram right away
 *  SLOW loop  (every SLOW_MIN):  journal outcomes/OHLCV → wallet discovery → milestones → snapshot → git push
 *
 * Must run inside a DEDICATED clone (not the dev working copy): every SLOW cycle it hard-resets to origin/main,
 * so code pushed to main is picked up automatically (exit code 75 → the wrapper restarts us with the new code).
 * While it publishes snapshots tagged runner=local, the GitHub Actions cron stands down (see radar-cron.yml).
 */

const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const ROOT = path.join(__dirname, '..');

// Minimal .env loader (no deps): KEY=VALUE lines in <clone>/.env
(function loadEnv() {
  const envPath = path.join(ROOT, '.env');
  if (!fs.existsSync(envPath)) return;
  for (const line of fs.readFileSync(envPath, 'utf8').split(/\r?\n/)) {
    const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*)\s*$/);
    if (m && !process.env[m[1]]) process.env[m[1]] = m[2].replace(/^['"]|['"]$/g, '');
  }
})();
process.env.RADAR_RUNNER = 'local';

const { getSettings, addLog } = require('./db');
const { runMarketScan } = require('./scanner');
const { updateJournalOutcomes, purgeDangerousJournalEntries } = require('./journal');
const { runWalletDiscovery, scanSmartWalletBuys } = require('./walletEngine');
const { hydrateDbFromSnapshot, embedSnapshotIntoHtml } = require('./snapshot');
const { dispatchTelegramAlerts } = require('./telegram');
const { startCurveWatch } = require('./curveWatch');
const { startBscCurve } = require('./bscCurve');
const { startWalletHarvest } = require('./walletHarvest');
const { getDexHealth } = require('./providers');
const { recordJournalPaths } = require('./journalPath');
const { recordJournalBundles } = require('./journalBundle');
const { startPaperMonitor, updatePaperPositions, purgeInvalidPaperTrades } = require('./paperTrader');
const { runSleeperScan } = require('./sleeperRadar');
const { startRevivalRadar } = require('./revivalRadar');

const FAST_SEC = Number(process.env.RUNNER_FAST_SEC || 120);
const SLOW_MIN = Number(process.env.RUNNER_SLOW_MIN || 12);
const SLEEPER_MIN = Number(process.env.RUNNER_SLEEPER_MIN || 6);
const NO_PUSH = process.env.RUNNER_NO_PUSH === '1';
const EXIT_CODE_UPDATED = 75;
const DEX_YIELD_MIN = Number(process.env.RUNNER_DEX_YIELD_MIN || 10);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const ts = () => new Date().toLocaleTimeString('ru-RU', { hour12: false });
const log = (...a) => console.log(`[runner ${ts()}]`, ...a);

function git(args) {
  return execFileSync('git', args, { cwd: ROOT, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
}

function codeFingerprint() {
  try { return git(['rev-parse', 'HEAD:src']) + ':' + git(['rev-parse', 'HEAD:package.json']); } catch { return ''; }
}

async function step(name, fn) {
  const t0 = Date.now();
  try {
    const res = await fn();
    log(`${name} ✓ ${((Date.now() - t0) / 1000).toFixed(0)}s`, res === undefined ? '' : JSON.stringify(res).slice(0, 220));
    return res;
  } catch (err) {
    log(`${name} ✗`, err?.message || err);
    try { addLog('runner', `${name}: ${err?.message || err}`, 'error'); } catch {}
    return null;
  }
}

function assertNoSecretsLeaked() {
  const secrets = [process.env.HELIUS_API_KEY, getSettings().heliusApiKey, process.env.TG_BOT_TOKEN]
    .map((v) => String(v || '').trim())
    .filter((v) => v.length >= 12);
  if (!secrets.length) return;
  for (const f of ['public/index.html', 'public/snapshot.json']) {
    const body = fs.readFileSync(path.join(ROOT, f), 'utf8');
    if (secrets.some((s) => body.includes(s))) throw new Error(`SECURITY ABORT: secret detected in ${f}`);
  }
}

/** Sync to origin/main, regenerate snapshot, push. Returns true if server code changed (→ restart). */
function publishSnapshot(startFingerprint) {
  git(['fetch', '-q', 'origin', 'main']);
  git(['reset', '-q', '--hard', 'origin/main']);
  const codeChanged = codeFingerprint() !== startFingerprint;
  if (!embedSnapshotIntoHtml()) throw new Error('embedSnapshotIntoHtml() returned false');
  assertNoSecretsLeaked();
  git(['add', 'public/snapshot.json', 'public/index.html']);
  let committed = false;
  try { git(['diff', '--cached', '--quiet']); } catch { committed = true; }
  if (committed && !NO_PUSH) {
    git(['-c', 'user.name=radar-bot[pc]', '-c', 'user.email=radar-pc@users.noreply.github.com',
      'commit', '-q', '-m', 'chore: pc-runner snapshot [skip ci]']);
    git(['push', '-q', 'origin', 'HEAD:main']);
  }
  return { committed, pushed: committed && !NO_PUSH, codeChanged };
}

async function main() {
  log(`start: fast=${FAST_SEC}s slow=${SLOW_MIN}min push=${!NO_PUSH} tg=${Boolean(process.env.TG_BOT_TOKEN)} helius=${Boolean(getSettings().heliusApiKey)}`);
  // Modules were required from the checkout as it was BEFORE this sync: if the sync changed src/, the
  // process would keep running stale code that the later fingerprint check can't see → restart now.
  const loadedFingerprint = codeFingerprint();
  try { git(['fetch', '-q', 'origin', 'main']); git(['reset', '-q', '--hard', 'origin/main']); } catch (e) { log('initial git sync failed:', e.message); }
  const startFingerprint = codeFingerprint();
  if (loadedFingerprint && startFingerprint && loadedFingerprint !== startFingerprint) {
    log('code changed during startup sync → restarting on the new code');
    process.exit(EXIT_CODE_UPDATED);
  }

  await step('hydrate', () => hydrateDbFromSnapshot());
  await step('purge', () => purgeDangerousJournalEntries());
  await step('paper purge', () => purgeInvalidPaperTrades());
  if (process.env.RUNNER_CURVE !== '0') { startCurveWatch(); log('curve watch started (pump.fun pre-migration, journal only)'); }
  if (process.env.RUNNER_BSC_CURVE !== '0') { startBscCurve(); log('bsc curve started (flap.sh + four.meme, statistics only)'); }
  if (process.env.RUNNER_WALLET_HUNT !== '0') { startWalletHarvest(); log('wallet hunt started (early buyers of our winners, free-RPC audit, promotes S/A to active wallets)'); }
  if (process.env.PAPER_TRADING !== '0') { startPaperMonitor(); log('paper trader started (top setups @ discovery, $20/trade, 30s live TP/SL monitor)'); }

  if (process.env.RUNNER_REVIVAL !== '0') { startRevivalRadar(); log('revival radar started (own list of 14d+ coins, statistics only)'); }

  let cycle = 0;
  let lastSlow = 0;
  let lastSleeper = 0;
  let yielding = false; // Dexscreener blocks this PC → stop publishing so the GitHub Actions fallback takes over
  for (;;) {
    const t0 = Date.now();
    cycle++;
    const hasHelius = Boolean(getSettings().heliusApiKey);

    // ---- FAST: find & alert ----
    if (hasHelius) await step('wallet-first sol', () => scanSmartWalletBuys('solana', 10));
    await step('scan sol', () => runMarketScan('solana'));
    // Send SOL alerts & record journal paths immediately so BSC scan never delays Solana notifications
    await step('telegram', () => dispatchTelegramAlerts({}));
    await step('journal path', () => recordJournalPaths());
    if (cycle % 2 === 1) {
      await step('scan bsc', () => runMarketScan('bsc'));
      await step('telegram bsc', () => dispatchTelegramAlerts({}));
    }
    await step('journal bundle', () => recordJournalBundles());

    // ---- SLEEPER RADAR: pre-trend re-accumulation wakeups (~every 6 min) ----
    if (process.env.RUNNER_SLEEPERS !== '0' && Date.now() - lastSleeper >= SLEEPER_MIN * 60_000) {
      lastSleeper = Date.now();
      await step('sleepers sol', () => runSleeperScan({ notify: true }));
    }

    const dex = getDexHealth();
    if (!yielding && dex.down && Date.now() - dex.okAt > DEX_YIELD_MIN * 60_000) {
      yielding = true;
      log(`dexscreener unreachable for ${Math.round((Date.now() - dex.okAt) / 60000)} min → pausing publish, GitHub Actions fallback takes over`);
      try { addLog('runner', 'Dexscreener недоступен с ПК → сканирование передано GitHub Actions', 'warn'); } catch {}
    } else if (yielding && !dex.down && Date.now() - dex.okAt < 5 * 60_000) {
      // Restart: startup hydrate merges what the fallback collected meanwhile, then we publish again
      log('dexscreener reachable again → restarting to merge fallback snapshot and resume');
      process.exit(EXIT_CODE_UPDATED);
    }

    // ---- SLOW: eth observer, outcomes, wallets, publish ----
    if (!yielding && Date.now() - lastSlow >= SLOW_MIN * 60_000) {
      lastSlow = Date.now();
      await step('scan eth', () => runMarketScan('eth'));
      await step('paper sync', () => updatePaperPositions());
      await step('journal outcomes', () => updateJournalOutcomes());
      if (hasHelius) await step('wallets sol', () => runWalletDiscovery('solana', { maxHeliusAudits: 3 }));
      await step('wallets bsc', () => runWalletDiscovery('bsc'));
      await step('telegram milestones', () => dispatchTelegramAlerts({}));
      const pub = await step('publish', () => publishSnapshot(startFingerprint));
      if (pub?.codeChanged) {
        log('new code on main → restarting');
        process.exit(EXIT_CODE_UPDATED);
      }
    }

    if (yielding) {
      // keep pulling new code while paused (fixes can still ship)
      try {
        git(['fetch', '-q', 'origin', 'main']);
        if (git(['rev-parse', 'origin/main:src']) !== git(['rev-parse', 'HEAD:src'])) {
          log('new code on main while yielding → restarting');
          process.exit(EXIT_CODE_UPDATED);
        }
      } catch {}
    }

    const wait = FAST_SEC * 1000 - (Date.now() - t0);
    log(`cycle ${cycle} done in ${((Date.now() - t0) / 1000).toFixed(0)}s${wait > 0 ? `, next in ${Math.round(wait / 1000)}s` : ''}`);
    if (wait > 0) await sleep(wait);
  }
}

process.on('unhandledRejection', (e) => log('unhandledRejection:', e?.message || e));
main().catch((err) => {
  log('fatal:', err?.message || err);
  process.exit(1);
});
