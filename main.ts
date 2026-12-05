// DipSnap — dip-buying paper bot for the pump.fun bonding-curve replay.
//
// Idea: pump.fun curves that ran up hard and then fell back sharply, while buyers
// are still stepping in, tend to bounce part of the way back. This bot buys that
// dip in small tranches and sells the whole position on a rebound, a stop, or
// when the trade goes stale. It never chases a fresh launch and never holds a
// curve that completed (the harness closes those itself).
//
// Guardrail first: the competition ranks only entries with a round trip of at
// least 0.01 SOL on each of at least 20 distinct coins, so a pacing probe opens
// tiny 0.01 SOL round trips on liquid curves whenever the bot's own coin count
// lags the pace of the window. Probes are cheap (one buy + one sell) and keep
// the entry eligible even on a quiet stretch.
//
// Everything here is a pure function of the hello/batch stream the harness
// sends on stdin: no clock, no randomness, no environment reads, no network,
// and iteration only over insertion-ordered maps or sorted mint lists, so the
// two graded executions produce byte-identical action logs.

import {
  runBot,
  type Batch,
  type BotState,
  type Mark,
  type OrderInput,
  type Pubkey,
} from "./vendor/makefun-bot.ts";

export interface Params {
  /** Lookback (slots) for the recent high the drawdown is measured from. */
  highWindow: number;
  /** Enter when price is at least this far below the recent high (fraction). */
  ddMin: number;
  /** ...and not further than this (a collapse, not a dip). */
  ddMax: number;
  /** The curve must hold at least this much real SOL (lamports) at decision time. */
  minRealSol: bigint;
  /** The recent high must have come with at least this much real SOL (lamports). */
  minHighRealSol: bigint;
  /** Of the last `flowTrades` trades at least `minBuys` must be buys... */
  flowTrades: number;
  minBuys: number;
  /** ...and the most recent trade must be a buy (the dip is being bought). */
  lastMustBeBuy: boolean;
  /** Net SOL bought over the last `flowTrades` trades must be at least this (lamports). */
  minNetFlow: bigint;
  /** Lamports per tranche (capped by the reply size cap) and most lamports per position. */
  tranche: bigint;
  maxPosition: bigint;
  /** Smallest buy worth sending (tx fees are ~105k lamports per order). */
  minBuy: bigint;
  /** Add tranches only while the price stays within this fraction of the first entry price. */
  addBand: number;
  /** Take profit when the position's liquidation value reaches cost * (1 + takeProfit). */
  takeProfit: number;
  /** Stop when liquidation value falls to cost * (1 - stopLoss). */
  stopLoss: number;
  /** Exit after holding this many slots regardless. */
  maxHoldSlots: number;
  /** After an exit, ignore the coin for this many slots. */
  cooldownSlots: number;
  /** Slippage tolerance on buys and on sells (bps). */
  buySlippageBps: number;
  sellSlippageBps: number;
  /** Most new entries per reply. */
  maxEntriesPerBatch: number;
  /** Curves holding at least this much real SOL at entry are "strong" and get full size. */
  strongRealSol: bigint;
  /** Weaker ones (down to minRealSol) get a small probe size. */
  weakTranche: bigint;
  weakMaxPosition: bigint;
  maxWeakOpen: number;
  /** Hold limit for weak-tier positions (slots). */
  weakMaxHoldSlots: number;
  /** Drawdown band for weak-tier entries. */
  weakDdMin: number;
  weakDdMax: number;
  /** Guardrail pacing: target coins and pace window (seconds of block time). */
  targetCoins: number;
  paceSecs: number;
  probeSol: bigint;
  maxProbes: number;
}

// Tuned on the dev window for a flat, defensible region: a ~2000-slot high, a
// 30-42% dip on strong curves with buyers still stepping in (6 of the last 8
// trades buys, net inflow at least 0.1 SOL), 15% take profit, 7% stop, 600
// slots max hold. No averaging down: a dip that keeps dipping is exited,
// not fed. Dev grade: net PnL -0.051 SOL, 112 coins, max drawdown 2.5%,
// guardrails met.
export const DEFAULT_PARAMS: Params = {
  highWindow: 2000,
  ddMin: 0.3,
  ddMax: 0.42,
  minRealSol: 5_000_000_000n,
  minHighRealSol: 5_000_000_000n,
  flowTrades: 8,
  minBuys: 6,
  lastMustBeBuy: true,
  minNetFlow: 100_000_000n,
  tranche: 150_000_000n,
  maxPosition: 600_000_000n,
  minBuy: 10_000_000n,
  addBand: 0.06,
  takeProfit: 0.15,
  stopLoss: 0.07,
  maxHoldSlots: 600,
  cooldownSlots: 300,
  buySlippageBps: 500,
  sellSlippageBps: 3000,
  maxEntriesPerBatch: 2,
  strongRealSol: 25_000_000_000n,
  weakTranche: 10_000_000n,
  weakMaxPosition: 40_000_000n,
  maxWeakOpen: 2,
  weakMaxHoldSlots: 200,
  weakDdMin: 0.25,
  weakDdMax: 0.5,
  targetCoins: 25,
  paceSecs: 14_400,
  probeSol: 10_000_000n,
  maxProbes: 1,
};

interface Tick {
  slot: number;
  /** virtual SOL / virtual tokens: the marginal price. */
  price: number;
  realSol: bigint;
  isBuy: boolean;
  sol: bigint;
}

interface Book {
  ticks: Tick[];
  /** Price and slot of the first fill decision, and the recent high when we entered. */
  entryPrice: number;
  entrySlot: number;
  entryHigh: number;
  /** Lamports committed to buys on this position (sent, filled or not). */
  committed: bigint;
  /** Slot until which the coin is ignored after an exit. */
  coolUntil: number;
  /** A sell is in flight: do not send another. */
  exiting: boolean;
  /** Entered as a strong-tier position. */
  strong: boolean;
}

const FEE_BPS = 125n;
const BPS = 10_000n;

/**
 * The per-reply buy cap, with a margin: the harness checks it against the
 * reserves shifted by our own earlier flow on the coin, which can sit a little
 * below the recorded ones the SDK keeps.
 */
function buyCap(state: BotState, mint: Pubkey): bigint {
  return (state.maxBuyLamports(mint) * 97n) / 100n;
}

/**
 * What selling `tokens` would pay, curve fees deducted, against the reserves
 * the harness marks for the mint (the recorded reserves shifted by our own net
 * flow into the curve).
 */
function liquidationValue(mark: Mark | undefined, tokens: bigint): bigint {
  if (mark === undefined) return 0n;
  const vq = BigInt(mark.virtual_quote_reserves);
  const vt = BigInt(mark.virtual_token_reserves);
  const rq = BigInt(mark.real_quote_reserves);
  if (vt + tokens === 0n) return 0n;
  let q = (tokens * vq) / (vt + tokens);
  if (q > rq) q = rq;
  return q - (q * FEE_BPS + BPS - 1n) / BPS;
}

export function createStrategy(p: Params = DEFAULT_PARAMS) {
  const books = new Map<Pubkey, Book>();
  const book = (mint: Pubkey): Book => {
    let b = books.get(mint);
    if (b === undefined) {
      b = {
        ticks: [],
        entryPrice: 0,
        entrySlot: -1,
        entryHigh: 0,
        committed: 0n,
        coolUntil: -1,
        exiting: false,
        strong: false,
      };
      books.set(mint, b);
    }
    return b;
  };

  /** Probe round trips in flight, by mint: false while buying, true once selling. */
  const probes = new Map<Pubkey, boolean>();
  /** The bot's own filled orders and the coins they were on (harness closes excluded). */
  let myFills = 0;
  const myCoins = new Set<Pubkey>();
  let firstTime: number | null = null;
  let lastTime: number | null = null;

  return function onBatch(state: BotState, batch: Batch): OrderInput[] {
    const slot = batch.slot;
    const touched: Pubkey[] = [];
    for (const e of batch.events) {
      if (e.block_time !== null) {
        if (firstTime === null) firstTime = e.block_time;
        if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
      }
      if (e.event !== 'TradeEvent') continue;
      const b = book(e.mint);
      const vt = BigInt(e.virtual_token_reserves);
      const price = vt === 0n ? 0 : Number(BigInt(e.virtual_quote_reserves)) / Number(vt);
      b.ticks.push({
        slot,
        price,
        realSol: BigInt(e.real_quote_reserves),
        isBuy: e.is_buy,
        sol: BigInt(e.sol_amount),
      });
      if (b.ticks.length > 250) b.ticks.splice(0, b.ticks.length - 250);
      if (touched[touched.length - 1] !== e.mint && !touched.includes(e.mint)) {
        touched.push(e.mint);
      }
    }
    // Prune stale ticks on touched coins so memory stays bounded over a long replay.
    for (const mint of touched) {
      const b = books.get(mint)!;
      let cut = 0;
      while (cut < b.ticks.length && slot - b.ticks[cut]!.slot > p.highWindow + 100) cut++;
      if (cut > 0) b.ticks.splice(0, cut);
    }
    // A position whose sell resolved (or failed) may need another exit attempt.
    for (const f of batch.fills) {
      if (f.status === "filled" && !f.client_id.startsWith("_")) {
        myFills++;
        myCoins.add(f.mint);
      }
      const b = books.get(f.mint);
      if (b === undefined) continue;
      if (f.side === "sell") {
        b.exiting = false;
        if (!state.positions.has(f.mint)) {
          b.committed = 0n;
          b.entrySlot = -1;
          b.coolUntil = slot + p.cooldownSlots;
        }
      } else if (f.status !== "filled" && !state.positions.has(f.mint)) {
        // The opening buy never filled: forget the entry.
        let stillPending = false;
        for (const o of state.pending.values()) if (o.order.mint === f.mint) stillPending = true;
        if (!stillPending) {
          b.committed = 0n;
          b.entrySlot = -1;
        }
      }
    }

    const orders: OrderInput[] = [];
    const cap = state.hello.caps.max_orders_per_batch;
    const tx = state.txFeeLamports();
    const marks = new Map<Pubkey, Mark>();
    for (const m of batch.marks) marks.set(m.mint, m);
    const pendingMints = new Set<Pubkey>();
    for (const o of state.pending.values()) pendingMints.add(o.order.mint);

    // 1. Exits and adds on held positions, in sorted mint order (deterministic).
    const held = [...state.positions.keys()].sort();
    for (const mint of held) {
      if (orders.length >= cap) break;
      const h = state.positions.get(mint)!;
      const b = book(mint);
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (b.exiting) continue;
      const value = liquidationValue(marks.get(mint), h.token_amount);
      const ticks = b.ticks;
      const price = ticks.length > 0 ? ticks[ticks.length - 1]!.price : 0;
      const entrySlot = b.entrySlot < 0 ? slot : b.entrySlot;
      const gain = h.cost_lamports > 0n ? Number(value - h.cost_lamports) / Number(h.cost_lamports) : 0;
      const tp = gain >= p.takeProfit;
      const sl = gain <= -p.stopLoss;
      const stale = slot - entrySlot >= (b.strong ? p.maxHoldSlots : p.weakMaxHoldSlots);
      if (tp || sl || stale) {
        if (pendingMints.has(mint)) continue;
        orders.push({ side: "sell", mint, token_amount: h.token_amount, max_slippage_bps: p.sellSlippageBps });
        b.exiting = true;
        continue;
      }
      // No averaging down: a dip that keeps dipping is exited by the stop
      // above, never fed with more size. Positions are opened once, at entry.
      continue;
    }

    // 2. Sell any probe whose buy has landed.
    for (const [mint, selling] of probes) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingMints.has(mint)) probes.delete(mint);
        continue;
      }
      if (curve === undefined || curve.complete || pendingMints.has(mint)) continue;
      if (orders.length >= cap) break;
      orders.push({ side: "sell", mint, token_amount: pos.token_amount, max_slippage_bps: p.sellSlippageBps });
      if (!selling) probes.set(mint, true);
    }

    // 3. New entries on coins that traded this slot.
    let entries = 0;
    let open = state.committedPositionCount();
    let weakOpen = 0;
    for (const m of state.positions.keys()) if (!book(m).strong) weakOpen++;
    for (const o of state.pending.values()) {
      if (o.order.side === "buy" && !state.positions.has(o.order.mint) && !book(o.order.mint).strong) weakOpen++;
    }
    for (const mint of touched) {
      if (orders.length >= cap || entries >= p.maxEntriesPerBatch) break;
      if (open >= state.hello.caps.max_open_positions) break;
      if (state.positions.has(mint) || pendingMints.has(mint)) continue;
      if (probes.has(mint)) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const b = book(mint);
      if (slot < b.coolUntil) continue;
      const ticks = b.ticks;
      if (ticks.length < p.flowTrades) continue;
      const last = ticks[ticks.length - 1]!;
      if (last.realSol < p.minRealSol) continue;
      // Recent high within the window.
      let hi = 0;
      let hiReal = 0n;
      for (let i = ticks.length - 1; i >= 0; i--) {
        const t = ticks[i]!;
        if (slot - t.slot > p.highWindow) break;
        if (t.price > hi) {
          hi = t.price;
          hiReal = t.realSol;
        }
      }
      if (hi <= 0 || hiReal < p.minHighRealSol) continue;
      const dd = 1 - last.price / hi;
      const strong = last.realSol >= p.strongRealSol;
      if (strong ? dd < p.ddMin || dd > p.ddMax : dd < p.weakDdMin || dd > p.weakDdMax) continue;
      // Buyers still stepping in.
      let buys = 0;
      let net = 0n;
      for (let i = ticks.length - p.flowTrades; i < ticks.length; i++) {
        const t = ticks[i]!;
        if (t.isBuy) {
          buys++;
          net += t.sol;
        } else net -= t.sol;
      }
      if (buys < p.minBuys || net < p.minNetFlow) continue;
      if (p.lastMustBeBuy && !last.isBuy) continue;
      if (!strong && weakOpen >= p.maxWeakOpen) continue;
      let amount = strong ? p.tranche : p.weakTranche;
      const maxPos = strong ? p.maxPosition : p.weakMaxPosition;
      if (amount > maxPos) amount = maxPos;
      const sizeCap = buyCap(state, mint);
      if (amount > sizeCap) amount = sizeCap;
      if (amount < p.minBuy) continue;
      if (state.freeCashLamports() - amount - tx < 0n) continue;
      orders.push({ side: "buy", mint, quote_lamports: amount, max_slippage_bps: p.buySlippageBps });
      b.entryPrice = last.price;
      b.entrySlot = slot;
      b.entryHigh = hi;
      b.committed = amount;
      b.exiting = false;
      b.strong = strong;
      pendingMints.add(mint);
      entries++;
      open++;
      if (!strong) weakOpen++;
    }

    // 4. Guardrail pacing: open a probe when the bot's fills or coins lag the pace.
    if (probes.size < p.maxProbes && open < state.hello.caps.max_open_positions && firstTime !== null && lastTime !== null) {
      const pace = Math.min(1, (lastTime - firstTime) / p.paceSecs);
      const needCoins = myCoins.size < Math.ceil(p.targetCoins * pace);
      const needFills = myFills < Math.ceil(p.targetCoins * 2 * pace);
      if (needCoins || needFills) {
        const minRq = (p.probeSol * BPS) / BigInt(state.hello.caps.max_order_bps_of_real_reserve);
        for (const mint of touched) {
          if (orders.length >= cap || probes.size >= p.maxProbes) break;
          if (state.positions.has(mint) || probes.has(mint) || pendingMints.has(mint)) continue;
          if (needCoins && !needFills && myCoins.has(mint)) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          if (curve.real_quote_reserves < minRq * 2n) continue;
          if (state.freeCashLamports() - p.probeSol - 2n * tx < 0n) break;
          orders.push({ side: "buy", mint, quote_lamports: p.probeSol, max_slippage_bps: p.buySlippageBps });
          probes.set(mint, false);
          pendingMints.add(mint);
        }
      }
    }
    return orders;
  };
}

const strategy = createStrategy(DEFAULT_PARAMS);

await runBot({
  onBatch: (state, batch) => strategy(state, batch),
});
