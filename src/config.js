const path = require('node:path');

const DEFAULT_SETTINGS = {
  minMcap: 80000,
  maxMcap: 1200000,
  minLiquidity: 25000,
  minAgeMinutes: 45,
  minVolume1h: 12000,
  reversalMinPeakMcap: 250000,
  reversalMinDrawdown: 50,
  reversalMaxDrawdown: 86,
  maxTop10Pct: 35,
  alertScoreThreshold: 65,
  scanIntervalSec: 120,
  walletDiscoveryIntervalMin: 30,
  heliusApiKey: process.env.HELIUS_API_KEY || '',
  birdeyeApiKey: process.env.BIRDEYE_API_KEY || ''
};

// Known bluechips / stables / infrastructure tokens to ignore (Solana)
const BLACKLIST_MINTS = new Set([
  'So11111111111111111111111111111111111111112',  // WSOL
  'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', // USDC
  'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', // USDT
  '3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh', // WBTC
  '7vfCXTUXx5WJV5JADk17DUJ4ksgau7utNKj4b963voxs', // WETH
  'mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So',  // mSOL
  'J1toso1uCk3RLmjorhTtrVwY9HJ7X8V9yYac6Y7kGCPn', // jitoSOL
  'bSo13r4TkiE4KumL71LsHTPpL2euBYLFx6h9HP3piy1',  // bSOL
  'JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN',  // JUP
  'DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263', // BONK
  'EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm', // WIF
  '2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo', // PYUSD
  'USDSwr9ApdHk5bvJKMjzff41FfuX8bSxdKcR81vTwcA'   // USDS
]);

// Known bluechips / stables / infrastructure tokens to ignore (BSC / BNB Chain, lowercased)
const BSC_BLACKLIST_MINTS = new Set([
  '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c', // WBNB
  '0x55d398326f99059ff775485246999027b3197955', // USDT
  '0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d', // USDC
  '0xe9e7cea3dedca5984780bafc599bd69add087d56', // BUSD
  '0x8d0d000ee44948fc98c9b98a4fa4921476f08b0d', // USD1
  '0x0e09fabb73bd3ade0a17ecc321fd13a19e81ce82', // CAKE
  '0x2170ed0880ac9a755fd29b2688956bd959f933f8', // ETH
  '0x7130d2a12b9bcbfae4f2634d864a1ee1ce3ead9c', // BTCB
  '0x1af3f329e8be154074d8769d1ffa4ee058b1dbc3', // DAI
  '0xc5f0f7b66764f6ec8c8dff7ba683102295e16409', // FDUSD
  '0x000000000000000000000000000000000000dead',
  '0x0000000000000000000000000000000000000000'
]);

const CHAIN_META = {
  solana: {
    id: 'solana',
    label: 'SOL',
    name: 'Solana',
    nativeSymbol: 'SOL',
    approxNativeUsd: 180,
    dexId: 'solana',
    geckoNetwork: 'solana',
    gmgnPath: 'sol',
    bubblePath: 'sol'
  },
  bsc: {
    id: 'bsc',
    label: 'BNB',
    name: 'BNB Chain',
    nativeSymbol: 'BNB',
    approxNativeUsd: 620,
    dexId: 'bsc',
    geckoNetwork: 'bsc',
    gmgnPath: 'bsc',
    bubblePath: 'bsc'
  }
};

// Explicitly purged dangerous / scam contracts (never shown in radar or journal history)
const PURGED_MINTS = new Set([
  '0xc85f17725c6aa68a873339ee07d01d020af27777', // ALM (BSC): hidden_owner + owner_change_balance
  '0x7ce4fa3ea4a79cc88d400f1e0568e79ce1cce900', // SI / Super Inu (BSC): 8.2% tax-farm + $55M wash-bot + -99.97% slow-rug
  'RBLXDGRD64AtRamHMFVcjqne3Ar7NLWtFtYNtsrf1cE' // RBLX (SOL): tokenized RWA stock with Mint+Freeze+PermanentDelegate+Pause
]);

function normalizeChain(chain) {
  const c = String(chain || '').toLowerCase().trim();
  return c === 'bsc' || c === 'bnb' ? 'bsc' : 'solana';
}

function normalizeAddress(addr, chain = 'solana') {
  const s = String(addr || '').trim();
  return normalizeChain(chain) === 'bsc' ? s.toLowerCase() : s;
}

function isBlacklistedMint(addr, chain = 'solana') {
  if (!addr) return true;
  const low = String(addr).toLowerCase();
  if (PURGED_MINTS.has(low) || PURGED_MINTS.has(addr)) return true;
  const c = normalizeChain(chain);
  return c === 'bsc' ? BSC_BLACKLIST_MINTS.has(low) : BLACKLIST_MINTS.has(addr);
}

// Known major CEX hot wallets on Solana for Fresh CEX funding detection
const KNOWN_CEX_WALLETS = {
  '5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9': 'Binance',
  '2ojv9BAiHUrvsm9gxDe7fJSzbNZSJcxZvf8dqmWGHG8S': 'Binance',
  '9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM': 'Binance',
  '5VCwKtCXgCJ6kit5FybXjvriW3xELsFDhYrPSqtJNmcD': 'OKX',
  'AC5RDfQFmDS1deWZos921JfqscXdByf8BKHs5ACWjtW2': 'Bybit',
  'H8sMJSCQxfKiFTCfDR3DUMLPwcRbM61LGFJ8N4dK3WjS': 'Coinbase',
  'GJRs4FwHtemZ5ZE9x3FNvJ8TMwitKTh21yxdRPqn7npE': 'Coinbase',
  '2AQdpHJ2JpcEgPiATUXjQxA8QmafFegfQwSLWSprPicm': 'Coinbase',
  'FWznbcNXWQuHTawe9RxvQ2LdCENssh12dsznf4RiouN5': 'Kraken',
  'u6PJ8DtQuPFnfmwHbGFULQ4u4EgjDiyYKjVEsynXq2w': 'Gate.io',
  'ASTyfSima4LLAdDgoFGkgqoKowG1LZFDr9fAQrg7iaJZ': 'MEXC'
};

// Setup names: Staircase → «Восходящий тренд»; Wallet-First on a staircase base → «Восходящий тренд + смарт»
const UPTREND_LABEL = 'Восходящий тренд';
const UPTREND_SMART_LABEL = 'Восходящий тренд + смарт';
function canonStreamLabel(label, baseStatus = '') {
  const l = String(label || '');
  if (l === 'Staircase') return UPTREND_LABEL;
  if (l === 'Wallet-First' && /Ступеньки/i.test(String(baseStatus || ''))) return UPTREND_SMART_LABEL;
  return l;
}

module.exports = {
  UPTREND_LABEL,
  UPTREND_SMART_LABEL,
  canonStreamLabel,
  PORT: Number(process.env.PORT || 3456),
  DATA_DIR: process.env.DATA_DIR || path.join(__dirname, '..', 'data'),
  DB_PATH: process.env.DB_PATH || path.join(process.env.DATA_DIR || path.join(__dirname, '..', 'data'), 'radar.db'),
  DEFAULT_SETTINGS,
  BLACKLIST_MINTS,
  BSC_BLACKLIST_MINTS,
  PURGED_MINTS,
  CHAIN_META,
  normalizeChain,
  normalizeAddress,
  isBlacklistedMint,
  KNOWN_CEX_WALLETS
};
