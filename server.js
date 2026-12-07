const http = require('node:http');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { PORT } = require('./src/config');
const { getSettings, saveSettings, getLogs, addLog } = require('./src/db');
const { runMarketScan, getRadarSignals, checkSingleToken } = require('./src/scanner');
const {
  runWalletDiscovery,
  addManualWallet,
  removeWallet,
  auditWalletWithHelius,
  getWalletStatsAndList
} = require('./src/walletEngine');
const { updateJournalOutcomes, getJournalSummary, toggleFavorite } = require('./src/journal');
const { embedSnapshotIntoHtml } = require('./src/snapshot');

const PUBLIC_DIR = path.join(__dirname, 'public');

let walletJobRunning = false;

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store'
  });
  res.end(body);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
      if (raw.length > 1_000_000) {
        reject(new Error('Body too large'));
        req.destroy();
      }
    });
    req.on('end', () => {
      if (!raw) return resolve({});
      try { resolve(JSON.parse(raw)); }
      catch { reject(new Error('Invalid JSON')); }
    });
    req.on('error', reject);
  });
}

function getSafeSettings() {
  const s = getSettings();
  return {
    ...s,
    heliusConfigured: Boolean(s.heliusApiKey),
    heliusApiKey: s.heliusApiKey ? `${s.heliusApiKey.slice(0, 4)}••••${s.heliusApiKey.slice(-4)}` : ''
  };
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  const pathname = url.pathname;

  try {
    // --- API Routes ---
    if (pathname === '/api/state' && req.method === 'GET') {
      const radarFilter = url.searchParams.get('filter') || 'all';
      const includeRejected = url.searchParams.get('rejected') === '1';
      const walletTier = url.searchParams.get('tier') || 'all';

      const radar = getRadarSignals(radarFilter === 'fav' ? 'all' : radarFilter, includeRejected);
      const wallets = getWalletStatsAndList(walletTier);
      const journal = getJournalSummary();
      if (radarFilter === 'fav') {
        const favSet = new Set(journal.favoriteMints || []);
        radar.signals = radar.signals.filter((s) => favSet.has(s.mint));
      }
      const settings = getSafeSettings();
      const logs = getLogs(50);

      return sendJson(res, 200, {
        radar,
        wallets,
        walletJobRunning,
        journal,
        settings,
        logs,
        serverTime: Date.now()
      });
    }

    if (pathname === '/api/scan' && req.method === 'POST') {
      runMarketScan().catch((e) => addLog('scanner', `Ошибка скана: ${e.message}`, 'error'));
      return sendJson(res, 202, { ok: true, message: 'Сканирование запущено' });
    }

    if (pathname === '/api/check' && req.method === 'POST') {
      const body = await readBody(req);
      try {
        const signal = await checkSingleToken(body.query || body.mint || '');
        embedSnapshotIntoHtml();
        return sendJson(res, 200, { ok: true, signal });
      } catch (err) {
        return sendJson(res, 400, { error: err.message || 'Не удалось проверить токен' });
      }
    }

    if (pathname === '/api/wallets/discover' && req.method === 'POST') {
      if (!walletJobRunning) {
        walletJobRunning = true;
        runWalletDiscovery()
          .catch((e) => addLog('wallets', `Ошибка поиска кошельков: ${e.message}`, 'error'))
          .finally(() => { walletJobRunning = false; });
      }
      return sendJson(res, 202, { ok: true, message: 'Поиск кошельков запущен' });
    }

    if (pathname === '/api/wallets/add' && req.method === 'POST') {
      const body = await readBody(req);
      const wallet = addManualWallet(body);
      return sendJson(res, 200, { ok: true, wallet });
    }

    if (pathname.startsWith('/api/wallets/audit/') && req.method === 'POST') {
      const address = decodeURIComponent(pathname.replace('/api/wallets/audit/', ''));
      const settings = getSettings();
      if (!settings.heliusApiKey) {
        return sendJson(res, 400, { error: 'Сначала укажи бесплатный Helius API Key в Настройках' });
      }
      const resAudit = await auditWalletWithHelius(address, settings.heliusApiKey);
      return sendJson(res, 200, { ok: true, audit: resAudit });
    }

    if (pathname.startsWith('/api/wallets/') && req.method === 'DELETE') {
      const address = decodeURIComponent(pathname.replace('/api/wallets/', ''));
      removeWallet(address);
      return sendJson(res, 200, { ok: true });
    }

    if (pathname === '/api/favorites/toggle' && req.method === 'POST') {
      const body = await readBody(req);
      const resFav = toggleFavorite(body.mint, body.symbol || '');
      embedSnapshotIntoHtml();
      return sendJson(res, 200, { ok: true, ...resFav });
    }

    if (pathname === '/api/journal/refresh' && req.method === 'POST') {
      const updated = await updateJournalOutcomes();
      embedSnapshotIntoHtml();
      return sendJson(res, 200, { ok: true, updated });
    }

    if (pathname === '/api/settings' && req.method === 'POST') {
      const body = await readBody(req);
      // Do not overwrite existing API key with masked placeholder
      if (typeof body.heliusApiKey === 'string' && body.heliusApiKey.includes('••••')) {
        delete body.heliusApiKey;
      }
      const updated = saveSettings(body);
      addLog('system', 'Настройки обновлены');
      return sendJson(res, 200, { ok: true, settings: getSafeSettings(), heliusConfigured: Boolean(updated.heliusApiKey) });
    }

    // --- Static UI ---
    const filePath = pathname === '/' ? path.join(PUBLIC_DIR, 'index.html') : path.join(PUBLIC_DIR, path.normalize(pathname));
    if (filePath.startsWith(PUBLIC_DIR) && fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
      const ext = path.extname(filePath).toLowerCase();
      const mime = ext === '.html' ? 'text/html; charset=utf-8'
        : ext === '.js' ? 'application/javascript; charset=utf-8'
        : ext === '.css' ? 'text/css; charset=utf-8'
        : 'application/octet-stream';
      res.writeHead(200, { 'content-type': mime });
      fs.createReadStream(filePath).pipe(res);
      return;
    }

    res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('Not Found');
  } catch (err) {
    sendJson(res, 500, { error: err.message || 'Internal Server Error' });
  }
});

// --- Background Schedulers ---
function startSchedulers() {
  // Initial scan shortly after boot, then chain initial wallet discovery cleanly
  setTimeout(() => {
    runMarketScan()
      .then(() => embedSnapshotIntoHtml())
      .catch((e) => addLog('scanner', `Init scan error: ${e.message}`, 'error'))
      .finally(() => {
        if (!walletJobRunning) {
          walletJobRunning = true;
          runWalletDiscovery()
            .then(() => embedSnapshotIntoHtml())
            .catch((e) => addLog('wallets', `Wallet discovery error: ${e.message}`, 'warn'))
            .finally(() => { walletJobRunning = false; });
        }
      });
  }, 1500);

  // Periodic market scan
  setInterval(() => {
    const { scanIntervalSec } = getSettings();
    const minMs = Math.max(45, Number(scanIntervalSec || 120)) * 1000;
    const { stats } = getRadarSignals();
    if (!stats.lastRunAt || Date.now() - stats.lastRunAt >= minMs) {
      runMarketScan()
        .then(() => embedSnapshotIntoHtml())
        .catch((e) => addLog('scanner', `Scheduled scan error: ${e.message}`, 'error'));
    }
  }, 20_000);

  // Periodic auto-journal price tracking (every 3 minutes)
  setInterval(() => {
    updateJournalOutcomes()
      .then(() => embedSnapshotIntoHtml())
      .catch((e) => addLog('journal', `Journal update error: ${e.message}`, 'warn'));
  }, 180_000);

  setInterval(() => {
    if (!walletJobRunning) {
      walletJobRunning = true;
      runWalletDiscovery()
        .then(() => embedSnapshotIntoHtml())
        .catch((e) => addLog('wallets', `Wallet discovery error: ${e.message}`, 'warn'))
        .finally(() => { walletJobRunning = false; });
    }
  }, 30 * 60_000);
}

function getLanIp() {
  for (const list of Object.values(os.networkInterfaces())) {
    for (const iface of list || []) {
      if (iface.family === 'IPv4' && !iface.internal) return iface.address;
    }
  }
  return null;
}

server.listen(PORT, '0.0.0.0', () => {
  const lan = getLanIp();
  const lanStr = lan ? ` (Wi-Fi/телефон: http://${lan}:${PORT})` : '';
  addLog('system', `Solana Radar запущен на http://localhost:${PORT}${lanStr}`);
  console.log(`Solana Radar running at http://localhost:${PORT}${lanStr}`);
  startSchedulers();
});
