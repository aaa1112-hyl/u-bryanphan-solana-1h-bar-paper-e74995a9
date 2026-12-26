# Solana 1H Bar Paper Sprint bot

![competition](https://make.fun/badge/u-bryanphan-solana-1h-bar-paper-e74995a9.svg)
![rank](https://make.fun/badge/u-bryanphan-solana-1h-bar-paper-e74995a9/aaa1112-hyl/u-bryanphan-solana-1h-bar-paper-e74995a9/rank.svg)
![reward](https://make.fun/badge/u-bryanphan-solana-1h-bar-paper-e74995a9/aaa1112-hyl/u-bryanphan-solana-1h-bar-paper-e74995a9/reward.svg)

Entry for the [make.fun](https://make.fun) competition
`u-bryanphan-solana-1h-bar-paper-e74995a9` — "Solana 1H Bar Paper Sprint
(Dec 25 Wave 2)": deterministic paper trading on 1-hour bars of FARTCOIN,
JITOSOL, POPCAT, RAY, SOL, WETH and WIF, ranked by net PnL over a future
72-hour window, with prizes only for entries that beat buy-and-hold.

## Strategy

Long-only, no leverage, single file (`main.ts`), no dependencies beyond
Node builtins. The bot speaks the `agent-fun/bars-replay/v1` protocol:
it reads a `hello` message, then one `batch` per hourly bar, and replies
to each batch with its orders (which fill at the next bar's open).

- **Regime-scaled exposure.** The median symbol's 24h trend, smoothed
  across rebalances (leaning up faster than it retreats) and confirmed by
  breadth (how many symbols trend up), sets gross exposure: mostly cash
  in a broad downtrend (which alone beats buy-and-hold there), nearly
  fully invested in a broad uptrend, and roughly 70% invested when flat
  so a fresh rally is not missed. The starter basket before any signal
  exists is 75% diversified.
- **Gentle cross-sectional momentum tilt.** Weights tilt toward symbols
  with stronger 6h/12h/24h trend blends and lower hourly volatility,
  diversified across the whole universe with a 20% per-symbol cap (the
  harness cap is 25%), renormalized so weights sum to the target gross.
  Local testing showed stronger tilts mostly bought noise; the regime
  exposure does the heavy lifting.
- **Low turnover.** Rebalancing every 8 bars with a 2.5%-of-equity
  dead-band, plus a top-up bar after each rebalance that retries rejected
  rotation sells and completes rotation buys (sell proceeds cannot fund
  same-reply buys), keeps fees small. Sells carry no slippage cap so
  exits always fill; buys cap slippage at 600 bps.
- **Risk exits.** A hard stop-loss (-10% from cost) and trailing stop
  (-12% from the peak close while held) are checked on every bar, with an
  8-bar cooldown before a stopped symbol can be re-bought. Positions
  drifting above 23.5% weight are trimmed back toward the cap. Symbols
  with no recent bar are never bought.
- **Minimum-trade guarantee.** The starter basket and rebalances normally
  clear the 8-trade guardrail easily; small scheduled probe trades from
  bar 18 onward cover the dead-flat case, counting only filled trades
  (rejections never inflate the projection) and falling back to a sell
  if probe buys keep rejecting.
- **Deterministic.** No clock, randomness, network or environment reads:
  the same bar stream always produces byte-identical replies.

## Run

```sh
node main.ts
```

The bot reads line-delimited JSON (`hello`, then `batch` messages) on
stdin and writes one `reply` line per batch on stdout. Node 22+ runs the
TypeScript directly via type stripping; only erasable type syntax is used.

## License

MIT — see [LICENSE](LICENSE).

---

Built for [make.fun](https://make.fun/?ref=fhvxzr4c) · ref=fhvxzr4c
