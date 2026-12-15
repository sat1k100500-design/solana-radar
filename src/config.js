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

// Known bluechips / stables / infrastructure tokens to ignore (Ethereum, lowercased)
const ETH_BLACKLIST_MINTS = new Set([
  '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', // WETH
  '0xdac17f958d2ee523a2206206994597c13d831ec7', // USDT
  '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', // USDC
  '0x6b175474e89094c44da98b954eedeac495271d0f', // DAI
  '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599', // WBTC
  '0xae7ab96520de3a18e5e111b5eaab095312d7fe84', // stETH
  '0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0', // wstETH
  '0xae78736cd615f374d3085123a210448e74fc6393', // rETH
  '0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf', // cbBTC
  '0x514910771af9ca656af840dff83e8264ecf986ca', // LINK
  '0x1f9840a85d5af5bf1d1762f925bdaddc4201f984', // UNI
  '0x7fc66500c84a76ad7e9c93437bfc5ac33e2ddae9', // AAVE
  '0x6982508145454ce325ddbe47a25d4ec3d2311933', // PEPE
  '0x95ad61b0a150d79219dcf64e1e6cc01f0b64c4ce', // SHIB
  '0xcf0c122c6b73ff809c693db761e7baebe62b6a2e', // FLOKI
  '0x4c9edd5852cd905f086c759e8383e09bff1e68b3', // USDe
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
    bubblePath: 'bsc',
    evmChainId: 56
  },
  eth: {
    id: 'eth',
    label: 'ETH',
    name: 'Ethereum',
    nativeSymbol: 'ETH',
    approxNativeUsd: 3200,
    dexId: 'ethereum',
    geckoNetwork: 'eth',
    gmgnPath: 'eth',
    bubblePath: 'eth',
    evmChainId: 1
  }
};

// Explicitly purged dangerous / scam contracts (never shown in radar or journal history)
const PURGED_MINTS = new Set([
  '0xc85f17725c6aa68a873339ee07d01d020af27777', // ALM (BSC): hidden_owner + owner_change_balance
  '0x7ce4fa3ea4a79cc88d400f1e0568e79ce1cce900', // SI / Super Inu (BSC): 8.2% tax-farm + $55M wash-bot + -99.97% slow-rug
  'RBLXDGRD64AtRamHMFVcjqne3Ar7NLWtFtYNtsrf1cE', // RBLX (SOL): tokenized RWA stock with Mint+Freeze+PermanentDelegate+Pause
  '0xef58ece0f5077714ab3a64162796b2ec532757d4' // GOAT (ETH): Uniswap v4 _keeper allowance-bypass backdoor + 1.2% pool supply bot-farm
]);

function normalizeChain(chain) {
  const c = String(chain || '').toLowerCase().trim();
  if (c === 'bsc' || c === 'bnb') return 'bsc';
  if (c === 'eth' || c === 'ethereum') return 'eth';
  return 'solana';
}

function isEvmChain(chain) {
  const c = normalizeChain(chain);
  return c === 'bsc' || c === 'eth';
}

function normalizeAddress(addr, chain = 'solana') {
  const s = String(addr || '').trim();
  return isEvmChain(chain) ? s.toLowerCase() : s;
}

function isBlacklistedMint(addr, chain = 'solana') {
  if (!addr) return true;
  const low = String(addr).toLowerCase();
  if (PURGED_MINTS.has(low) || PURGED_MINTS.has(addr)) return true;
  const c = normalizeChain(chain);
  if (c === 'bsc') return BSC_BLACKLIST_MINTS.has(low);
  if (c === 'eth') return ETH_BLACKLIST_MINTS.has(low);
  return BLACKLIST_MINTS.has(addr);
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
  ETH_BLACKLIST_MINTS,
  PURGED_MINTS,
  CHAIN_META,
  normalizeChain,
  isEvmChain,
  normalizeAddress,
  isBlacklistedMint,
  KNOWN_CEX_WALLETS
};
