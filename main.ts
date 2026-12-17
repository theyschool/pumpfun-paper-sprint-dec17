// Pump.fun 6H Paper Sprint bot (make.fun pumpfun-replay, agent-fun/replay/v2).
//
// Idea: most bonding-curve coins die, so never marry one. Watch every curve's
// order flow (decayed buy/sell SOL, distinct buyers, real reserve, price vs its
// own peak) and only step in when real money is already committed and buyers
// are winning the recent flow, either on a dip off the peak or on a fresh
// breakout. Scale in aggressively as a held coin dips further while flow holds
// up. Exit with discipline: hard take-profit, trailing stop once up, hard
// stop-loss, reserve-collapse exit, and a time stop so capital keeps rotating
// through fresh coins (the guardrails want round trips on at least 20 coins,
// each at least 0.01 SOL, with drawdown under 50%).
//
// Fully deterministic: decisions depend only on the event stream, ties break
// on mint address, no clock, no randomness.

import { LAMPORTS_PER_SOL, runBot, type OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- sizing ---------------------------------------------------------------
const FIRST_BUY_SOL = 0.15; // opening stake target (capped by 1%-of-reserve rule)
const MAX_PER_COIN_SOL = 0.6; // total spend cap per coin, adds included
const MIN_BUY_SOL = 0.012; // stay above the 0.01 SOL round-trip guardrail
const ADD_DIP = 0.8; // add when price falls to 80% of the last add price
const ADD_GROWTH = 1.6; // each dip add is bigger than the previous one

// ---- entry filters ---------------------------------------------------------
const MIN_RESERVE_SOL = 8.0; // real SOL in the curve before we care
const MAX_RESERVE_SOL = 65; // near completion (~85) the upside is mostly gone
const MIN_TRADES = 40;
const MIN_BUYERS = 25;
const MIN_AGE_SEC = 180;
const MAX_AGE_SEC = 2 * 3600;
const MIN_IMBALANCE = 0.7; // decayed buy share of recent flow
const DIP_MAX = 0.85; // price at most 88% of peak counts as a dip entry
const DIP_MIN = 0.55; // deeper than this is usually a rug, not a dip
const BREAKOUT_RET = 0.8; // +25% over ~5 min counts as a breakout entry
const MAX_PRICE_MULT = 8; // vs create price; later than this is exit liquidity
const REENTRY_COOLDOWN_SEC = 600;
const MAX_ENTRIES_PER_MINT = 1;

// ---- guardrail fillers ------------------------------------------------------
// The guardrails rank any entry under 20 round-trip coins below every entry
// that meets them, and the final window is only 6 hours. Strict core entries
// alone may not reach 20, so while the round-trip count is behind, small
// filler trades on looser dip candidates rack up cheap round trips (quick
// exits, tiny stake) without touching core sizing. Fillers never take the
// last two position slots, so a core setup always has room.
const FILLER_TARGET = 24; // stop filling once this many round trips are banked
const FILLER_STAKE_SOL = 0.015;
const FILLER_MIN_RESERVE_SOL = 2.0;
const FILLER_MIN_BUYERS = 8;
const FILLER_MIN_TRADES = 12;
const FILLER_MIN_IMBALANCE = 0.55;
const FILLER_MIN_FLOW = 0.1;
const FILLER_TAKE_PROFIT = 0.06;
const FILLER_STOP_LOSS = -0.08;
const FILLER_MAX_HOLD_SEC = 8 * 60;

// ---- exits -----------------------------------------------------------------
const TAKE_PROFIT = 1.2; // +85% net: bank it
const TRAIL_ARM = 0.35; // trailing stop arms once up +30%
const TRAIL_DROP = 0.25; // sell if price falls 22% from the held peak
const STOP_LOSS = -0.16;
const STALE_SEC = 25 * 60; // held this long without progress: rotate out
const STALE_MAX_GAIN = 0.08;
const MAX_HOLD_SEC = 120 * 60;
const RESERVE_COLLAPSE = 0.4; // real reserve under 40% of entry reserve

const BUY_SLIPPAGE_BPS = 2_000; // refuse to chase a >20% latency pump
const SELL_SLIPPAGE_BPS = 6_000; // exits must fill

interface Coin {
  createdTs: number;
  createPrice: number;
  price: number;
  peakPrice: number;
  reserveSol: number;
  trades: number;
  buyers: Set<string>;
  buyFlow: number; // decayed SOL bought
  sellFlow: number; // decayed SOL sold
  flowTs: number;
  snaps: Array<[number, number]>; // [ts, price] roughly every 30s
  lastTs: number;
  entries: number;
  lastExitTs: number;
}

interface Held {
  firstBuyTs: number;
  peakPrice: number;
  entryReserveSol: number;
  spentSol: number;
  lastAddPrice: number;
  lastAddSol: number;
  adds: number;
  filler: boolean;
}

const coins = new Map<string, Coin>();
const held = new Map<string, Held>();
const pendingFiller = new Set<string>();
let nowTs = 0;
let firstTs = 0;
let roundTrips = 0;
const roundTripMints = new Set<string>();
let peakEquitySol = 10;
let sizeScale = 1;

function priceOf(vq: bigint, vt: bigint): number {
  if (vt <= 0n) return 0;
  return Number(vq) / Number(vt);
}

function decayFlow(c: Coin, ts: number): void {
  const dt = Math.max(0, ts - c.flowTs);
  if (dt > 0) {
    const f = Math.pow(0.5, dt / 120); // 2-minute half-life
    c.buyFlow *= f;
    c.sellFlow *= f;
    c.flowTs = ts;
  }
}

function retOver(c: Coin, sec: number): number {
  const target = nowTs - sec;
  let base = 0;
  for (const [ts, p] of c.snaps) {
    if (ts <= target) base = p;
    else break;
  }
  if (base <= 0 || c.price <= 0) return 0;
  return c.price / base - 1;
}

await runBot({
  onBatch(state, batch) {
    // ---- fold events into per-coin stats ----------------------------------
    for (const e of batch.events) {
      const ts = Number(e.event === 'CompleteEvent' ? e.timestamp : e.timestamp);
      if (ts > nowTs) nowTs = ts;
      if (firstTs === 0 && ts > 0) firstTs = ts;
      if (e.event === 'CreateEvent') {
        if (!coins.has(e.mint)) {
          const p = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
          coins.set(e.mint, {
            createdTs: ts, createPrice: p, price: p, peakPrice: p, reserveSol: 0,
            trades: 0, buyers: new Set(), buyFlow: 0, sellFlow: 0, flowTs: ts,
            snaps: [[ts, p]], lastTs: ts, entries: 0, lastExitTs: -1e9,
          });
        }
      } else if (e.event === 'TradeEvent') {
        let c = coins.get(e.mint);
        if (!c) {
          const p = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
          c = {
            createdTs: ts, createPrice: p, price: p, peakPrice: p, reserveSol: 0,
            trades: 0, buyers: new Set(), buyFlow: 0, sellFlow: 0, flowTs: ts,
            snaps: [[ts, p]], lastTs: ts, entries: 0, lastExitTs: -1e9,
          };
          coins.set(e.mint, c);
        }
        decayFlow(c, ts);
        const amt = Number(BigInt(e.quote_amount)) / SOL;
        if (e.is_buy) { c.buyFlow += amt; if (c.buyers.size < 400) c.buyers.add(e.user); }
        else c.sellFlow += amt;
        c.trades += 1;
        c.price = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
        if (c.price > c.peakPrice) c.peakPrice = c.price;
        c.reserveSol = Number(BigInt(e.real_quote_reserves)) / SOL;
        c.lastTs = ts;
        const lastSnap = c.snaps[c.snaps.length - 1];
        if (!lastSnap || ts - lastSnap[0] >= 30) {
          c.snaps.push([ts, c.price]);
          while (c.snaps.length > 2 && c.snaps[0][0] < ts - 1200) c.snaps.shift();
        }
      }
    }

    // ---- fills: bookkeeping ------------------------------------------------
    for (const f of batch.fills) {
      if (f.status !== 'filled') continue;
      const c = coins.get(f.mint);
      if (f.side === 'buy') {
        const spent = Number(BigInt(f.quote_lamports)) / SOL;
        const h = held.get(f.mint);
        if (h) {
          h.spentSol += spent;
          h.lastAddSol = spent;
          if (c && c.price > 0) h.lastAddPrice = c.price;
          h.adds += 1;
        } else {
          held.set(f.mint, {
            firstBuyTs: nowTs,
            peakPrice: c?.price ?? 0,
            entryReserveSol: c?.reserveSol ?? 0,
            spentSol: spent,
            lastAddPrice: c?.price ?? 0,
            lastAddSol: spent,
            adds: 0,
            filler: pendingFiller.delete(f.mint),
          });
          if (c) c.entries += 1;
        }
      } else {
        // A sell fill that empties the position closes the round trip. The
        // account in this batch already reflects fills, so check positions.
        if (!state.positions.has(f.mint)) {
          const h = held.get(f.mint);
          if (h && h.spentSol >= 0.01 && !roundTripMints.has(f.mint)) {
            roundTripMints.add(f.mint);
            roundTrips += 1;
          }
          held.delete(f.mint);
          if (c) c.lastExitTs = nowTs;
        }
      }
    }
    // Positions closed by the harness (complete/flatten) leave `held` stale.
    for (const mint of [...held.keys()]) {
      if (!state.positions.has(mint)) {
        const pendingBuy = [...state.pending.values()].some(
          (p) => p.order.side === 'buy' && p.order.mint === mint,
        );
        if (!pendingBuy) held.delete(mint);
      }
    }

    const pendingMints = new Set<string>();
    for (const p of state.pending.values()) pendingMints.add(p.order.mint);

    // ---- equity / drawdown throttle ---------------------------------------
    let equity = Number(state.cash) / SOL;
    for (const [mint, pos] of state.positions) {
      const c = coins.get(mint);
      if (c && c.price > 0) equity += (Number(pos.token_amount) * c.price) / SOL;
    }
    if (equity > peakEquitySol) peakEquitySol = equity;
    const drawdown = peakEquitySol > 0 ? 1 - equity / peakEquitySol : 0;
    sizeScale = drawdown > 0.3 ? 0.35 : drawdown > 0.18 ? 0.6 : 1;

    const orders: OrderInput[] = [];
    const maxOrders = state.hello.caps.max_orders_per_batch;
    let freeSol = Number(state.freeCashLamports()) / SOL;
    const txSol = Number(state.txFeeLamports()) / SOL;

    // ---- exits first --------------------------------------------------------
    for (const [mint, pos] of state.positions) {
      if (orders.length >= maxOrders) break;
      if (pendingMints.has(mint)) continue;
      const c = coins.get(mint);
      const h = held.get(mint);
      if (!c || c.price <= 0) continue;
      if (h && c.price > h.peakPrice) h.peakPrice = c.price;
      const costSol = Number(pos.cost_lamports) / SOL;
      const valueSol = ((Number(pos.token_amount) * c.price) / SOL) * 0.987; // net of curve fees
      const gain = costSol > 0 ? valueSol / costSol - 1 : 0;
      const heldSec = h ? nowTs - h.firstBuyTs : 0;
      const peakGain = h && costSol > 0 && pos.token_amount > 0n
        ? ((Number(pos.token_amount) * h.peakPrice) / SOL) * 0.987 / costSol - 1
        : gain;
      const trailHit = peakGain >= TRAIL_ARM && h !== undefined && c.price <= h.peakPrice * (1 - TRAIL_DROP);
      const collapse = h !== undefined && h.entryReserveSol > 0 &&
        c.reserveSol < h.entryReserveSol * RESERVE_COLLAPSE && gain < 0;
      const stale = heldSec > STALE_SEC && gain < STALE_MAX_GAIN;
      const tooLong = heldSec > MAX_HOLD_SEC && gain < 0.5;
      const fillerExit = h?.filler === true &&
        (gain >= FILLER_TAKE_PROFIT || gain <= FILLER_STOP_LOSS || heldSec > FILLER_MAX_HOLD_SEC);
      if (fillerExit || gain >= TAKE_PROFIT || trailHit || gain <= STOP_LOSS || collapse || stale || tooLong) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
        pendingMints.add(mint);
        freeSol -= txSol;
      }
    }

    // ---- dip adds on held coins --------------------------------------------
    for (const [mint, pos] of state.positions) {
      if (orders.length >= maxOrders) break;
      if (pendingMints.has(mint)) continue;
      const c = coins.get(mint);
      const h = held.get(mint);
      if (!c || !h || h.filler || c.price <= 0 || h.lastAddPrice <= 0) continue;
      if (h.spentSol >= MAX_PER_COIN_SOL) continue;
      if (c.price > h.lastAddPrice * ADD_DIP) continue;
      decayFlow(c, nowTs);
      const flow = c.buyFlow + c.sellFlow;
      const imbalance = flow > 0 ? c.buyFlow / flow : 0;
      if (imbalance < 0.48) continue; // sellers still in charge: wait
      if (c.reserveSol < MIN_RESERVE_SOL) continue;
      const capSol = Number(state.maxBuyLamports(mint)) / SOL;
      const want = Math.min(
        h.lastAddSol * ADD_GROWTH * sizeScale,
        MAX_PER_COIN_SOL - h.spentSol,
        capSol * 0.98,
        freeSol * 0.35,
      );
      if (want < MIN_BUY_SOL) continue;
      orders.push({
        side: 'buy', mint,
        quote_lamports: BigInt(Math.floor(want * SOL)),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      pendingMints.add(mint);
      freeSol -= want + txSol;
      void pos;
    }

    // ---- fresh entries -------------------------------------------------------
    let slots = state.hello.caps.max_open_positions - state.committedPositionCount();
    // Count sells queued above as freeing a slot soon, but do not overcommit:
    // committedPositionCount already covers held + pending buys.
    if (slots > 0 && orders.length < maxOrders && drawdown <= 0.35) {
      const scored: Array<{ mint: string; score: number; capSol: number }> = [];
      for (const [mint, c] of coins) {
        if (state.positions.has(mint) || pendingMints.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (!curve || curve.complete) continue;
        const age = nowTs - c.createdTs;
        if (age < MIN_AGE_SEC || age > MAX_AGE_SEC) continue;
        if (nowTs - c.lastTs > 240) continue; // flow went quiet
        if (c.trades < MIN_TRADES || c.buyers.size < MIN_BUYERS) continue;
        if (c.reserveSol < MIN_RESERVE_SOL || c.reserveSol > MAX_RESERVE_SOL) continue;
        if (c.entries >= MAX_ENTRIES_PER_MINT) continue;
        if (nowTs - c.lastExitTs < REENTRY_COOLDOWN_SEC) continue;
        if (c.createPrice > 0 && c.price / c.createPrice > MAX_PRICE_MULT) continue;
        decayFlow(c, nowTs);
        const flow = c.buyFlow + c.sellFlow;
        if (flow < 0.5) continue; // need live money moving
        const imbalance = c.buyFlow / flow;
        if (imbalance < MIN_IMBALANCE) continue;
        const dip = c.peakPrice > 0 ? c.price / c.peakPrice : 1;
        const isDip = dip <= DIP_MAX && dip >= DIP_MIN;
        const isBreakout = dip > 0.92 && imbalance >= 0.72 && retOver(c, 300) >= BREAKOUT_RET;
        if (!isDip && !isBreakout) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / SOL;
        if (capSol < MIN_BUY_SOL) continue;
        const score =
          imbalance * 3 +
          Math.min(2, Math.log10(1 + c.reserveSol)) +
          Math.min(1.5, flow) +
          (isDip ? (DIP_MAX - dip) * 2 : 0.4) +
          Math.min(1, c.buyers.size / 60);
        scored.push({ mint, score, capSol });
      }
      scored.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
      for (const cand of scored) {
        if (slots <= 0 || orders.length >= maxOrders) break;
        const want = Math.min(FIRST_BUY_SOL * sizeScale, cand.capSol * 0.98, freeSol * 0.3);
        if (want < MIN_BUY_SOL) continue;
        orders.push({
          side: 'buy', mint: cand.mint,
          quote_lamports: BigInt(Math.floor(want * SOL)),
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        freeSol -= want + txSol;
        slots -= 1;
      }
    }

    // ---- guardrail fillers ---------------------------------------------------
    const banked = roundTrips + state.committedPositionCount();
    if (
      banked < FILLER_TARGET &&
      nowTs - firstTs > 900 &&
      state.committedPositionCount() < state.hello.caps.max_open_positions - 1 &&
      orders.length < maxOrders &&
      drawdown <= 0.35
    ) {
      const cands: Array<{ mint: string; score: number; capSol: number }> = [];
      for (const [mint, c] of coins) {
        if (state.positions.has(mint) || pendingMints.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (!curve || curve.complete) continue;
        const age = nowTs - c.createdTs;
        if (age < 90 || age > MAX_AGE_SEC) continue;
        if (nowTs - c.lastTs > 240) continue;
        if (c.trades < FILLER_MIN_TRADES || c.buyers.size < FILLER_MIN_BUYERS) continue;
        if (c.reserveSol < FILLER_MIN_RESERVE_SOL || c.reserveSol > MAX_RESERVE_SOL) continue;
        if (c.entries >= MAX_ENTRIES_PER_MINT) continue;
        if (nowTs - c.lastExitTs < REENTRY_COOLDOWN_SEC) continue;
        if (c.createPrice > 0 && c.price / c.createPrice > MAX_PRICE_MULT) continue;
        decayFlow(c, nowTs);
        const flow = c.buyFlow + c.sellFlow;
        if (flow < FILLER_MIN_FLOW) continue;
        const imbalance = c.buyFlow / flow;
        if (imbalance < FILLER_MIN_IMBALANCE) continue;
        const dip = c.peakPrice > 0 ? c.price / c.peakPrice : 1;
        if (dip > 0.95 || dip < 0.45) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / SOL;
        if (capSol < MIN_BUY_SOL) continue;
        cands.push({ mint, score: imbalance * 3 + Math.min(1.5, flow), capSol });
      }
      cands.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
      for (const cand of cands) {
        if (orders.length >= maxOrders) break;
        if (banked + orders.filter((o) => o.side === 'buy').length >= FILLER_TARGET) break;
        const want = Math.min(FILLER_STAKE_SOL, cand.capSol * 0.98, freeSol * 0.1);
        if (want < MIN_BUY_SOL) continue;
        orders.push({
          side: 'buy', mint: cand.mint,
          quote_lamports: BigInt(Math.floor(want * SOL)),
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        pendingFiller.add(cand.mint);
        pendingMints.add(cand.mint);
        freeSol -= want + txSol;
        break; // one filler per batch is plenty
      }
    }

    // ---- prune dead coin stats ----------------------------------------------
    if (coins.size > 4000) {
      for (const [mint, c] of coins) {
        if (state.positions.has(mint)) continue;
        if (nowTs - c.lastTs > 1800) coins.delete(mint);
      }
    }

    return orders;
  },
});
