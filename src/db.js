const fs = require('node:fs');
const { DatabaseSync } = require('node:sqlite');
const { DATA_DIR, DB_PATH, DEFAULT_SETTINGS } = require('./config');

fs.mkdirSync(DATA_DIR, { recursive: true });

const db = new DatabaseSync(DB_PATH);
db.exec('PRAGMA journal_mode = WAL;');
db.exec('PRAGMA synchronous = NORMAL;');

db.exec(`
  CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
  );

  CREATE TABLE IF NOT EXISTS signals (
    mint TEXT PRIMARY KEY,
    pool_address TEXT,
    symbol TEXT,
    name TEXT,
    dex_id TEXT,
    stream TEXT,
    stream_label TEXT,
    score INTEGER,
    mcap REAL,
    ath_mcap REAL,
    drawdown_pct REAL,
    liquidity REAL,
    volume_5m REAL,
    volume_1h REAL,
    volume_24h REAL,
    price_usd REAL,
    price_change_1h REAL,
    price_change_6h REAL,
    age_hours REAL,
    cvd_pct REAL,
    unique_buyers INTEGER,
    unique_sellers INTEGER,
    avg_buy_usd REAL,
    wash_filtered INTEGER,
    top10_pct REAL,
    total_holders INTEGER,
    holders_delta INTEGER,
    dev_status TEXT,
    insiders_count INTEGER,
    rug_score REAL,
    base_status TEXT,
    smart_wallets_count INTEGER,
    smart_summary TEXT,
    status TEXT DEFAULT 'ACTIVE',
    reject_reason TEXT,
    payload_json TEXT,
    first_seen_at INTEGER,
    updated_at INTEGER
  );

  CREATE TABLE IF NOT EXISTS token_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mint TEXT NOT NULL,
    mcap REAL,
    price_usd REAL,
    liquidity REAL,
    volume_1h REAL,
    total_holders INTEGER,
    ts INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_snapshots_mint_ts ON token_snapshots(mint, ts);

  CREATE TABLE IF NOT EXISTS wallets (
    address TEXT PRIMARY KEY,
    label TEXT,
    role TEXT DEFAULT 'Dip Buyer',
    tier TEXT DEFAULT 'WATCH',
    source TEXT DEFAULT 'gecko',
    winrate REAL,
    median_x REAL,
    avg_hold_min REAL,
    avg_bet_sol REAL,
    trades_per_day REAL,
    pnl_sol REAL,
    tokens_hit INTEGER DEFAULT 0,
    total_buy_usd REAL DEFAULT 0,
    total_sell_usd REAL DEFAULT 0,
    score REAL DEFAULT 0,
    is_manual INTEGER DEFAULT 0,
    is_banned INTEGER DEFAULT 0,
    ban_reason TEXT,
    last_token_symbol TEXT,
    last_token_mint TEXT,
    last_seen_at INTEGER,
    audited_at INTEGER,
    created_at INTEGER
  );

  CREATE TABLE IF NOT EXISTS wallet_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    wallet TEXT NOT NULL,
    mint TEXT NOT NULL,
    symbol TEXT,
    pool_address TEXT,
    kind TEXT NOT NULL,
    usd_value REAL,
    sol_value REAL,
    price_usd REAL,
    mcap_at_trade REAL,
    block_number INTEGER,
    tx_hash TEXT,
    ts INTEGER NOT NULL,
    UNIQUE(tx_hash, wallet, mint, kind)
  );
  CREATE INDEX IF NOT EXISTS idx_wt_wallet_ts ON wallet_trades(wallet, ts);
  CREATE INDEX IF NOT EXISTS idx_wt_mint_ts ON wallet_trades(mint, ts);

  CREATE TABLE IF NOT EXISTS signal_journal (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mint TEXT NOT NULL,
    symbol TEXT,
    stream TEXT,
    stream_label TEXT,
    score INTEGER,
    entry_mcap REAL,
    entry_price REAL,
    current_mcap REAL,
    peak_mcap REAL,
    min_mcap REAL,
    max_x REAL DEFAULT 1.0,
    max_dd_pct REAL DEFAULT 0,
    smart_count INTEGER DEFAULT 0,
    is_favorite INTEGER DEFAULT 0,
    factors_json TEXT,
    verdict TEXT DEFAULT 'ACTIVE',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    closed_at INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_journal_created ON signal_journal(created_at);

  CREATE TABLE IF NOT EXISTS favorites (
    mint TEXT PRIMARY KEY,
    symbol TEXT,
    created_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS scan_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    level TEXT NOT NULL,
    module TEXT NOT NULL,
    message TEXT NOT NULL,
    ts INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS tg_alerts (
    alert_key TEXT PRIMARY KEY,
    sent_at INTEGER NOT NULL
  );
`);

// Safe migrations for existing DB files
for (const sql of [
  'ALTER TABLE signal_journal ADD COLUMN is_favorite INTEGER DEFAULT 0',
  'ALTER TABLE signal_journal ADD COLUMN factors_json TEXT',
  "ALTER TABLE signals ADD COLUMN chain TEXT DEFAULT 'solana'",
  "ALTER TABLE token_snapshots ADD COLUMN chain TEXT DEFAULT 'solana'",
  "ALTER TABLE wallets ADD COLUMN chain TEXT DEFAULT 'solana'",
  "ALTER TABLE wallet_trades ADD COLUMN chain TEXT DEFAULT 'solana'",
  "ALTER TABLE signal_journal ADD COLUMN chain TEXT DEFAULT 'solana'",
  "ALTER TABLE favorites ADD COLUMN chain TEXT DEFAULT 'solana'",
  // smart-wallet forward record (smartTrack.js) + newest seen signature for cheap Helius polling
  'ALTER TABLE wallets ADD COLUMN fwd_wins INTEGER',
  'ALTER TABLE wallets ADD COLUMN fwd_losses INTEGER',
  'ALTER TABLE wallets ADD COLUMN fwd_flats INTEGER',
  'ALTER TABLE wallets ADD COLUMN fwd_status TEXT',
  'ALTER TABLE wallets ADD COLUMN fwd_block_until INTEGER',
  'ALTER TABLE wallets ADD COLUMN last_sig TEXT',
  'CREATE INDEX IF NOT EXISTS idx_signals_chain ON signals(chain, updated_at)',
  'CREATE INDEX IF NOT EXISTS idx_wallets_chain ON wallets(chain, tier)',
  'CREATE INDEX IF NOT EXISTS idx_wt_chain_ts ON wallet_trades(chain, ts)',
  'CREATE INDEX IF NOT EXISTS idx_journal_chain ON signal_journal(chain, created_at)'
]) {
  try { db.exec(sql); } catch {}
}

function migrateStreamLabels() {
  const { canonStreamLabel } = require('./config');
  let changed = 0;
  try {
    for (const r of db.prepare("SELECT id, stream_label, factors_json FROM signal_journal WHERE stream_label IN ('Staircase','Wallet-First')").all()) {
      let base = '';
      try { base = JSON.parse(r.factors_json || '{}').baseStatus || ''; } catch {}
      const next = canonStreamLabel(r.stream_label, base);
      if (next !== r.stream_label) changed += db.prepare('UPDATE signal_journal SET stream_label = ? WHERE id = ?').run(next, r.id).changes;
    }
    for (const r of db.prepare("SELECT rowid AS rid, stream_label, base_status FROM signals WHERE stream_label IN ('Staircase','Wallet-First')").all()) {
      const next = canonStreamLabel(r.stream_label, r.base_status);
      if (next !== r.stream_label) changed += db.prepare('UPDATE signals SET stream_label = ? WHERE rowid = ?').run(next, r.rid).changes;
    }
  } catch {}
  return changed;
}
migrateStreamLabels();

function getSettings() {
  const rows = db.prepare('SELECT key, value FROM settings').all();
  const out = { ...DEFAULT_SETTINGS };
  for (const row of rows) {
    try {
      out[row.key] = JSON.parse(row.value);
    } catch {
      out[row.key] = row.value;
    }
  }
  if (!out.heliusApiKey && process.env.HELIUS_API_KEY) {
    out.heliusApiKey = String(process.env.HELIUS_API_KEY).trim();
  }
  return out;
}

function saveSettings(partial) {
  const current = getSettings();
  const merged = { ...current, ...partial };
  const stmt = db.prepare('INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value');
  for (const [k, v] of Object.entries(merged)) {
    if (k in DEFAULT_SETTINGS) {
      stmt.run(k, JSON.stringify(v));
    }
  }
  return getSettings();
}

function sanitizeLogMessage(msg) {
  let text = String(msg || '')
    .replace(/([?&](?:api[-_]?key|token|key)=)[^&#\s]+/gi, '$1***')
    .replace(/(\/bot)\d+:[A-Za-z0-9_-]+/g, '$1***');
  for (const envName of ['HELIUS_API_KEY', 'TG_BOT_TOKEN']) {
    const secret = String(process.env[envName] || '').trim();
    if (secret && secret.length >= 12 && text.includes(secret)) {
      text = text.split(secret).join('***');
    }
  }
  return text.slice(0, 500);
}

function addLog(moduleName, message, level = 'info') {
  db.prepare('INSERT INTO scan_logs (level, module, message, ts) VALUES (?, ?, ?, ?)').run(
    level,
    moduleName,
    sanitizeLogMessage(message),
    Date.now()
  );
  // Keep last 200 log entries
  db.exec('DELETE FROM scan_logs WHERE id NOT IN (SELECT id FROM scan_logs ORDER BY id DESC LIMIT 200)');
}

function getLogs(limit = 60) {
  return db
    .prepare('SELECT * FROM scan_logs ORDER BY id DESC LIMIT ?')
    .all(limit)
    .map((r) => ({ ...r, message: sanitizeLogMessage(r.message) }));
}

module.exports = {
  migrateStreamLabels,
  db,
  getSettings,
  saveSettings,
  addLog,
  getLogs
};
