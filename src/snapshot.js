const fs = require('node:fs');
const path = require('node:path');
const { getSettings, getLogs } = require('./db');
const { getRadarSignals } = require('./scanner');
const { getWalletStatsAndList } = require('./walletEngine');
const { getJournalSummary } = require('./journal');

const INDEX_HTML_PATH = path.join(__dirname, '..', 'public', 'index.html');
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
      heliusApiKey: s.heliusApiKey ? `${s.heliusApiKey.slice(0, 4)}••••${s.heliusApiKey.slice(-4)}` : ''
    },
    logs: getLogs(50),
    snapshotAt: Date.now()
  };
}

/**
 * Injects the latest live SQLite snapshot (Solana + BNB Chain) directly into public/index.html
 * so static GitHub Pages & mobile viewers display real scanned tokens & wallets immediately.
 */
function embedSnapshotIntoHtml() {
  if (!fs.existsSync(INDEX_HTML_PATH)) return false;
  const html = fs.readFileSync(INDEX_HTML_PATH, 'utf8');
  const startIdx = html.indexOf(MARKER_START);
  const endIdx = html.indexOf(MARKER_END);
  if (startIdx === -1 || endIdx === -1) return false;

  const snap = buildFullSnapshot();
  const safeJson = JSON.stringify(snap).replace(/<\//g, '<\\/');
  const block = `${MARKER_START}<script>window.__EMBEDDED_SNAPSHOT__ = ${safeJson};</script>${MARKER_END}`;
  const nextHtml = html.slice(0, startIdx) + block + html.slice(endIdx + MARKER_END.length);
  fs.writeFileSync(INDEX_HTML_PATH, nextHtml, 'utf8');
  return true;
}

module.exports = {
  buildFullSnapshot,
  embedSnapshotIntoHtml
};
