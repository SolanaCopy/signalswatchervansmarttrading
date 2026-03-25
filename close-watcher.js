/**
 * GoldBot Auto-Close Watcher
 *
 * Monitors gTrade events on Arbitrum and automatically closes signals
 * when a trade hits TP, SL, or gets liquidated.
 *
 * Usage: node bot/close-watcher.js
 */

import "dotenv/config";
import { ethers } from "ethers";

// ===== CONFIG =====
const {
  ARBITRUM_RPC_WSS,
  ARBITRUM_RPC_HTTPS,
  ADMIN_PRIVATE_KEY,
  GOLD_COPY_TRADER_ADDRESS,
} = process.env;

const GTRADE_DIAMOND = "0xFF162c694eAA571f685030649814282eA457f169";
const POLL_INTERVAL = 15_000; // 15s polling fallback
const RECONNECT_DELAY = 5_000;

// ===== ABI FRAGMENTS =====
const COPY_TRADER_ABI = [
  "function closeSignal(uint256 _id, int256 _result) external",
  "function activeSignalId() view returns (uint256)",
  "function signalCore(uint256) view returns (bool long, bool active, bool closed, uint64 entryPrice, uint64 tp, uint64 sl, uint24 leverage, int256 resultPct)",
  "function admin() view returns (address)",
];

// gTrade events — we only need the fields we care about
// MarketExecuted: emitted when a market order executes (open or close)
// LimitExecuted: emitted when TP/SL/LIQ triggers
const GTRADE_ABI = [
  `event MarketExecuted(
    uint256 indexed orderId,
    address indexed user,
    uint32 indexed index,
    tuple(address user, uint32 index, uint16 pairIndex, uint24 leverage, bool long, bool isOpen, uint8 collateralIndex, uint8 tradeType, uint120 collateralAmount, uint64 openPrice, uint64 tp, uint64 sl, uint120 positionSizeToken, bool isCounterTrade) t,
    bool open,
    uint64 oraclePrice,
    uint64 marketPrice,
    uint64 liqPrice,
    uint256 priceImpact,
    int256 percentProfit,
    uint256 amountSentToTrader,
    uint256 collateralPriceUsd
  )`,
  `event LimitExecuted(
    uint256 indexed orderId,
    address indexed user,
    uint32 indexed index,
    uint32 indexed limitIndex,
    tuple(address user, uint32 index, uint16 pairIndex, uint24 leverage, bool long, bool isOpen, uint8 collateralIndex, uint8 tradeType, uint120 collateralAmount, uint64 openPrice, uint64 tp, uint64 sl, uint120 positionSizeToken, bool isCounterTrade) t,
    address triggerCaller,
    uint8 orderType,
    uint64 oraclePrice,
    uint64 marketPrice,
    uint64 liqPrice,
    uint256 priceImpact,
    int256 percentProfit,
    uint256 amountSentToTrader,
    uint256 collateralPriceUsd,
    bool exactExecution
  )`,
];

// ===== HELPERS =====
function log(msg) {
  console.log(`[${new Date().toISOString()}] ${msg}`);
}

function logError(msg, err) {
  console.error(`[${new Date().toISOString()}] ERROR: ${msg}`, err?.message || err);
}

/**
 * Convert gTrade's percentProfit to contract's resultPct.
 *
 * gTrade percentProfit: in 1e10 precision, already leveraged
 *   → 1e10 = 100% profit on collateral
 *   → 5e9  = 50% profit on collateral
 *
 * Contract resultPct: in basis points, raw price movement (before leverage)
 *   → 100 = 1% price move
 *   → Contract then multiplies: profit = col * resultPct * leverage / (10000 * 1000)
 *
 * Formula: contractResultPct = gTradePercentProfit / (1000 * leverage)
 *   where leverage is in contract units (50000 = 50x)
 */
function convertPercentProfit(gTradePercent, leverage) {
  const result = gTradePercent / (1000n * BigInt(leverage));

  // Clamp to MAX_RESULT_PCT range (-5000 to 5000)
  if (result > 5000n) return 5000n;
  if (result < -5000n) return -5000n;
  return result;
}

// ===== MAIN BOT =====
class CloseWatcher {
  constructor() {
    this.running = false;
    this.processing = false; // prevent double-close
    this.lastProcessedBlock = 0;
  }

  async start() {
    // Validate env
    if (!ADMIN_PRIVATE_KEY || !GOLD_COPY_TRADER_ADDRESS) {
      throw new Error("Missing ADMIN_PRIVATE_KEY or GOLD_COPY_TRADER_ADDRESS in .env");
    }
    if (!ARBITRUM_RPC_WSS && !ARBITRUM_RPC_HTTPS) {
      throw new Error("Need at least ARBITRUM_RPC_WSS or ARBITRUM_RPC_HTTPS in .env");
    }

    this.running = true;
    log("Starting GoldBot Close Watcher...");
    log(`Contract: ${GOLD_COPY_TRADER_ADDRESS}`);
    log(`gTrade Diamond: ${GTRADE_DIAMOND}`);

    // Set up HTTP provider for transactions (always needed)
    const httpRpc = ARBITRUM_RPC_HTTPS || "https://arb1.arbitrum.io/rpc";
    this.httpProvider = new ethers.JsonRpcProvider(httpRpc);
    this.wallet = new ethers.Wallet(ADMIN_PRIVATE_KEY, this.httpProvider);
    this.copyTrader = new ethers.Contract(GOLD_COPY_TRADER_ADDRESS, COPY_TRADER_ABI, this.wallet);

    // Verify admin
    const adminAddr = await this.copyTrader.admin();
    if (adminAddr.toLowerCase() !== this.wallet.address.toLowerCase()) {
      throw new Error(`Wallet ${this.wallet.address} is not admin (admin is ${adminAddr})`);
    }
    log(`Admin wallet: ${this.wallet.address}`);

    // Try WebSocket for real-time events
    if (ARBITRUM_RPC_WSS) {
      this.connectWebSocket();
    }

    // Always run polling fallback
    this.startPolling();
  }

  // ===== WEBSOCKET (real-time) =====
  connectWebSocket() {
    try {
      log("Connecting WebSocket...");
      this.wsProvider = new ethers.WebSocketProvider(ARBITRUM_RPC_WSS);
      this.gTradeDiamond = new ethers.Contract(GTRADE_DIAMOND, GTRADE_ABI, this.wsProvider);

      // Filter: only events where user == our contract
      const contractAddr = GOLD_COPY_TRADER_ADDRESS;

      // MarketExecuted (trade closed via market order)
      this.gTradeDiamond.on("MarketExecuted", async (...args) => {
        try {
          const event = args[args.length - 1]; // last arg is the event object
          const decoded = event.args;
          const user = decoded.user;
          const open = decoded.open;

          if (user.toLowerCase() !== contractAddr.toLowerCase()) return;
          if (open) return; // only care about closes

          log(`MarketExecuted detected! user=${user}, percentProfit=${decoded.percentProfit}`);
          await this.handleTradeClose(decoded.percentProfit);
        } catch (err) {
          logError("MarketExecuted handler", err);
        }
      });

      // LimitExecuted (TP/SL/LIQ hit)
      this.gTradeDiamond.on("LimitExecuted", async (...args) => {
        try {
          const event = args[args.length - 1];
          const decoded = event.args;
          const user = decoded.user;

          if (user.toLowerCase() !== contractAddr.toLowerCase()) return;

          const orderTypes = ["TP", "SL", "LIQ"];
          const type = orderTypes[decoded.orderType] || `type=${decoded.orderType}`;
          log(`LimitExecuted detected! ${type}, user=${user}, percentProfit=${decoded.percentProfit}`);
          await this.handleTradeClose(decoded.percentProfit);
        } catch (err) {
          logError("LimitExecuted handler", err);
        }
      });

      // Handle disconnect
      this.wsProvider.websocket?.on?.("close", () => {
        log("WebSocket disconnected. Reconnecting...");
        setTimeout(() => this.connectWebSocket(), RECONNECT_DELAY);
      });

      log("WebSocket connected — listening for gTrade events");
    } catch (err) {
      logError("WebSocket connection failed", err);
      log(`Falling back to HTTP polling only. Retrying WebSocket in ${RECONNECT_DELAY / 1000}s...`);
      setTimeout(() => this.connectWebSocket(), RECONNECT_DELAY);
    }
  }

  // ===== POLLING FALLBACK =====
  startPolling() {
    log(`Polling every ${POLL_INTERVAL / 1000}s as fallback...`);

    const poll = async () => {
      if (!this.running) return;

      try {
        // Check if there's an active signal
        const activeId = await this.copyTrader.activeSignalId();
        if (Number(activeId) === 0) {
          // No active signal — nothing to watch
          setTimeout(poll, POLL_INTERVAL);
          return;
        }

        // Check recent blocks for close events
        const currentBlock = await this.httpProvider.getBlockNumber();
        const fromBlock = this.lastProcessedBlock > 0
          ? this.lastProcessedBlock + 1
          : currentBlock - 100; // look back ~100 blocks (~25s on Arbitrum)

        if (fromBlock > currentBlock) {
          setTimeout(poll, POLL_INTERVAL);
          return;
        }

        const gTradeRead = new ethers.Contract(GTRADE_DIAMOND, GTRADE_ABI, this.httpProvider);

        // Query MarketExecuted events
        const marketFilter = gTradeRead.filters.MarketExecuted(null, GOLD_COPY_TRADER_ADDRESS);
        const marketEvents = await gTradeRead.queryFilter(marketFilter, fromBlock, currentBlock);

        for (const event of marketEvents) {
          if (!event.args.open) {
            log(`[POLL] MarketExecuted found in block ${event.blockNumber}`);
            await this.handleTradeClose(event.args.percentProfit);
          }
        }

        // Query LimitExecuted events
        const limitFilter = gTradeRead.filters.LimitExecuted(null, GOLD_COPY_TRADER_ADDRESS);
        const limitEvents = await gTradeRead.queryFilter(limitFilter, fromBlock, currentBlock);

        for (const event of limitEvents) {
          log(`[POLL] LimitExecuted found in block ${event.blockNumber}`);
          await this.handleTradeClose(event.args.percentProfit);
        }

        this.lastProcessedBlock = currentBlock;
      } catch (err) {
        logError("Polling error", err);
      }

      setTimeout(poll, POLL_INTERVAL);
    };

    poll();
  }

  // ===== HANDLE TRADE CLOSE =====
  async handleTradeClose(gTradePercentProfit) {
    if (this.processing) {
      log("Already processing a close — skipping duplicate");
      return;
    }
    this.processing = true;

    try {
      // Get active signal
      const activeId = await this.copyTrader.activeSignalId();
      if (Number(activeId) === 0) {
        log("No active signal to close (already closed?)");
        return;
      }

      // Get signal leverage
      const signal = await this.copyTrader.signalCore(activeId);
      if (!signal.active || signal.closed) {
        log(`Signal #${activeId} already closed`);
        return;
      }

      const leverage = Number(signal.leverage);
      const rawPercent = BigInt(gTradePercentProfit);
      const resultPct = convertPercentProfit(rawPercent, leverage);

      log("═══════════════════════════════════════");
      log(`  Signal #${activeId} — Closing automatically`);
      log(`  Direction: ${signal.long ? "LONG" : "SHORT"}`);
      log(`  Leverage: ${leverage / 1000}x`);
      log(`  gTrade percentProfit (raw): ${rawPercent}`);
      log(`  Contract resultPct (converted): ${resultPct} bps (${Number(resultPct) / 100}%)`);
      log("═══════════════════════════════════════");

      // Send closeSignal transaction
      const tx = await this.copyTrader.closeSignal(activeId, resultPct);
      log(`TX sent: ${tx.hash}`);

      const receipt = await tx.wait();
      log(`TX confirmed in block ${receipt.blockNumber} — Signal #${activeId} closed!`);
    } catch (err) {
      if (err.message?.includes("Not active signal") || err.message?.includes("Invalid")) {
        log("Signal already closed (contract rejected) — no action needed");
      } else {
        logError("handleTradeClose failed", err);
      }
    } finally {
      this.processing = false;
    }
  }

  stop() {
    this.running = false;
    if (this.wsProvider) {
      this.wsProvider.destroy();
    }
    log("Bot stopped.");
  }
}

// ===== RUN =====
const bot = new CloseWatcher();

process.on("SIGINT", () => {
  log("Shutting down...");
  bot.stop();
  process.exit(0);
});

process.on("unhandledRejection", (err) => {
  logError("Unhandled rejection", err);
});

bot.start().catch((err) => {
  logError("Bot failed to start", err);
  process.exit(1);
});
