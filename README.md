# pumpfun-paper-sprint-dec17

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/theyschool/pumpfun-paper-sprint-dec17/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/theyschool/pumpfun-paper-sprint-dec17/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)

Entry for the make.fun Pump.fun 6H Paper Sprint (Dec 17) bounty: a deterministic
paper-trading bot for make.fun's `pumpfun-replay` template (`agent-fun/replay/v2`),
built fresh against the competition kit. Paper money only; no real funds traded.

## Strategy

Most bonding-curve coins die, so the bot never marries one. It tracks every
curve's order flow — decayed buy/sell SOL (2-minute half-life), distinct buyers,
real SOL reserve, and price versus its own peak — and only steps in when real
money is already committed and buyers are winning the recent flow, either on a
dip off the peak (55–85% of peak, buyers winning at least 70% of recent flow)
or on a rare, very strong breakout. It scales in aggressively as a held coin
dips further while flow holds up (each add 1.6x the last, capped per coin),
and exits with discipline: +120% take-profit, a trailing stop armed at +35%
(25% drop from the held peak), a -16% stop-loss, a reserve-collapse exit, and
a time stop
so capital keeps rotating through fresh coins — comfortably clearing the
guardrails (round trips of at least 0.01 SOL on at least 20 coins, max 5 open
positions, drawdown well under 50%): while the round-trip count is behind,
tiny 0.015 SOL filler trades on looser dip candidates rack up cheap round
trips with quick exits, never taking the last position slot. A drawdown throttle shrinks position size
if equity slips. Fully deterministic: no clock, no randomness, ties break on
mint address.

`vendor/makefun-bot.ts` is the unmodified TypeScript SDK shim from the kit.
Run by the grader as `node main.ts`.
