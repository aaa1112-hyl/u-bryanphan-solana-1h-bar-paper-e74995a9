// Solana 1H Bar Paper Sprint bot.
//
// Protocol: agent-fun/bars-replay/v1, one JSON object per line on stdin/stdout.
// The harness sends a `hello` message describing the universe, capital, caps
// and fees, then one `batch` per hourly bar carrying that bar for every
// symbol, the fills of orders decided on the previous bar, and the account.
// We answer each batch with exactly one reply line holding our orders.
// Orders decided on a bar fill at the next bar's open (1 bar latency), pay a
// fee plus modelled slippage/impact, and positions are marked to market (and
// flattened by the harness) at the end. Everything here is deterministic:
// no clock, no randomness, no network, no environment reads, so two runs of
// the same bar stream produce byte-identical replies.
//
// Strategy sketch (long-only, no leverage):
//   * Cross-sectional momentum: tilt weights toward symbols with the
//     strongest blend of 6h, 12h and 24h returns (tempered by volatility),
//     while staying diversified across the whole universe, so an uptrend
//     is captured broadly and no single name can sink the account.
//   * Regime-scaled gross exposure: the median symbol's 12h trend and the
//     breadth of positive trends set how much of the account is invested at
//     all. In a broad downtrend the bot sits mostly in cash (which alone
//     beats buy-and-hold there); in a broad uptrend it is mostly invested.
//   * Volatility-aware sizing with a per-symbol cap well under the 25%
//     weight limit, a permanent cash buffer, and rebalancing only every few
//     bars with a dead-band so fees do not eat the edge.
//   * A hard stop-loss and a trailing stop checked on every bar, plus a
//     cooldown before a stopped-out symbol can be bought again.
//   * A minimum-trade guarantee: small scheduled probe trades late in the
//     window if the filled/sent trade count is somehow still low.

import { createInterface } from 'node:readline';

// ---------------------------------------------------------------- wire types

interface HelloSymbol {
  symbol: string;
  mint: string;
  price_scale: number;
  qty_scale: number;
}

interface Hello {
  type: 'hello';
  protocol: string;
  seed: string;
  symbols: HelloSymbol[];
  capital: { quote: string; quote_scale: number; quote_units: string };
  bar_interval: string;
  first_close_ms: number;
  caps: {
    max_open_positions: number;
    max_orders_per_bar: number;
    max_weight_bps: number;
    shorts: boolean;
    leverage: boolean;
  };
  fees: { fee_bps: number; slippage_bps: number; min_notional_quote_units: string };
  latency_bars: number;
  warmup_bars?: number;
}

interface Bar {
  symbol: string;
  t: number;
  o: string;
  h: string;
  l: string;
  c: string;
  v: string | null;
  o_depth: string[];
  c_depth: string[];
}

interface Fill {
  client_id: string;
  symbol: string;
  side: string;
  status: string;
  reason: string | null;
  decided_bar: number;
  fill_bar: number;
  price: string;
  qty: string;
  notional_quote_units: string;
  fee_quote_units: string;
}

interface Position {
  symbol: string;
  qty: string;
  cost_quote_units: string;
}

interface Batch {
  type: 'batch';
  seq: number;
  t: number;
  bars: Bar[];
  fills: Fill[];
  account: {
    cash_quote_units: string;
    positions: Position[];
    equity_quote_units: string;
  };
}

type Order =
  | {
      side: 'buy';
      client_id: string;
      symbol: string;
      notional_quote_units: string;
      max_slippage_bps: number;
    }
  | {
      side: 'sell';
      client_id: string;
      symbol: string;
      qty: string;
      max_slippage_bps: number;
    };

// ------------------------------------------------------------- tuning knobs
// Round, deliberately un-optimised numbers: the final window is unseen, so
// the shape of the rules matters more than any fitted constant.

const REBALANCE_EVERY = 8; // bars between full target-weight rebalances
const MAX_WEIGHT = 0.2; // per-symbol target cap (harness cap is 0.25)
const MAX_GROSS = 0.97; // invest at most this share; keep a cash buffer
const MIN_GROSS = 0.03; // keep a toe in even in a downtrend
const DEAD_BAND = 0.025; // ignore target drift smaller than 2.5% of equity
const MIN_TRADE_USDC = 60; // ignore orders smaller than this
const HARD_STOP = -0.1; // exit a position down this much from cost
const TRAIL_STOP = -0.12; // exit a position this far below its peak close
const COOLDOWN_BARS = 8; // bars before a stopped symbol can be re-bought
const STARTER_GROSS = 0.75; // exposure before any trend signal exists
const BUY_MAX_SLIPPAGE_BPS = 600; // buys: slip/impact plus a modest gap
const SELL_MAX_SLIPPAGE_BPS = 10000; // sells/stops must get out: no cap
const PROBE_USDC = 80; // size of minimum-trade guarantee probes

// ------------------------------------------------------------------- state

interface SymbolState {
  info: HelloSymbol;
  closes: number[]; // raw close prices (scale cancels in every ratio)
  peakClose: number; // highest close seen while a position is open
  lastSeenSeq: number; // seq of the latest batch carrying a bar, -1 if none
}

let hello: Hello | null = null;
const symbols = new Map<string, SymbolState>();
const cooldownUntil = new Map<string, number>();
let lastTarget = new Map<string, number>(); // symbol -> target weight
let pendingOrders = 0; // orders decided on the previous bar, not yet filled
let lastBatchFillCount = 0; // fills reported in the current batch
let fillsSeen = 0; // filled trades so far (rejections do not count)
let probeClientIds = new Set<string>(); // to spot rejected probe buys
let probeBuyFailures = 0; // consecutive rejected probe buys
let orderCounter = 0;
let regimeEma: number | null = null; // smoothed median 24h trend

// ----------------------------------------------------------------- helpers

function clamp(x: number, lo: number, hi: number): number {
  return x < lo ? lo : x > hi ? hi : x;
}

function median(xs: number[]): number {
  if (xs.length === 0) return 0;
  const sorted = [...xs].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1
    ? sorted[mid]
    : (sorted[mid - 1] + sorted[mid]) / 2;
}

/** Return over the last `hours` bars, or since the first bar if shorter. */
function retOver(closes: number[], hours: number): number {
  const n = closes.length;
  if (n < 2) return 0;
  const back = Math.min(hours, n - 1);
  const start = closes[n - 1 - back];
  if (start <= 0) return 0;
  return closes[n - 1] / start - 1;
}

/** Stdev of hourly log-ish returns over the last `hours` bars. */
function hourlyVol(closes: number[], hours: number): number {
  const n = closes.length;
  const count = Math.min(hours, n - 1);
  if (count < 3) return 0.01;
  const rets: number[] = [];
  for (let i = n - count; i < n; i++) {
    if (closes[i - 1] > 0) rets.push(closes[i] / closes[i - 1] - 1);
  }
  if (rets.length < 3) return 0.01;
  const mean = rets.reduce((a, b) => a + b, 0) / rets.length;
  const variance =
    rets.reduce((a, b) => a + (b - mean) * (b - mean), 0) / rets.length;
  return clamp(Math.sqrt(variance), 0.0015, 0.06);
}

/** Market value of a position in USDC at the latest close. */
function positionValueUsdc(pos: Position): number {
  const st = symbols.get(pos.symbol);
  if (!st || st.closes.length === 0 || hello === null) return 0;
  const qty = Number(BigInt(pos.qty));
  const price = st.closes[st.closes.length - 1];
  const exponent =
    st.info.qty_scale + st.info.price_scale - hello.capital.quote_scale;
  const quoteUnits = (qty * price) / Math.pow(10, exponent);
  return quoteUnits / Math.pow(10, hello.capital.quote_scale);
}

function nextClientId(seq: number): string {
  orderCounter += 1;
  return `o${seq}-${orderCounter}`;
}

// --------------------------------------------------------------- strategy

interface Ranked {
  symbol: string;
  score: number;
  trend: number;
  trend24: number;
  vol: number;
  lastSeenSeq: number;
}

function rankSymbols(seq: number): Ranked[] {
  const ranked: Ranked[] = [];
  for (const [symbol, st] of symbols) {
    // A symbol with no bar yet has no price to trade at and no trend to
    // rank: keep it out of targets, probes and the regime median alike.
    if (st.closes.length === 0) continue;
    const trend =
      0.2 * retOver(st.closes, 6) +
      0.35 * retOver(st.closes, 12) +
      0.45 * retOver(st.closes, 24);
    const vol = hourlyVol(st.closes, 24);
    // Risk-adjusted momentum: a calm +2% beats a wild +2%.
    const score = trend - 0.2 * vol * Math.sqrt(12);
    ranked.push({
      symbol,
      score,
      trend,
      trend24: retOver(st.closes, 24),
      vol,
      lastSeenSeq: st.lastSeenSeq,
    });
  }
  // Deterministic order: score descending, symbol name as tie-break.
  ranked.sort((a, b) =>
    b.score !== a.score
      ? b.score - a.score
      : a.symbol < b.symbol
        ? -1
        : 1,
  );
  void seq;
  return ranked;
}

/**
 * How much of the account to have invested, from the broad market trend.
 * The median symbol's 24h return, smoothed across rebalances so a single
 * noisy block cannot flip exposure, maps onto gross: a median trend near
 * -4% (with weak breadth) means mostly cash, near +2% means nearly fully
 * invested, and a flat market still carries roughly 70% exposure so a
 * rally that starts from nowhere is not missed. Breadth confirms/dampens.
 * Exposure leans up faster than it retreats (asymmetric smoothing), since
 * under-investment in a rally costs more, relative to buy-and-hold, than
 * a slower exit from a dip.
 * Beating buy-and-hold needs both halves: sidestepping broad drawdowns and
 * being present for broad rallies, without whipsawing in between.
 */
function grossExposure(ranked: Ranked[], barsSeen: number): number {
  if (barsSeen < 4) return STARTER_GROSS; // no signal yet: diversified
  const trends = ranked.map((r) => r.trend24);
  const med = median(trends);
  // Asymmetric smoothing: lean into a strengthening trend quickly, but
  // require persistence before abandoning exposure on a dip, since sharp
  // one-block drops inside an uptrend are common in these markets.
  const alpha =
    regimeEma === null ? 1 : med > regimeEma ? 0.6 : 0.35;
  regimeEma =
    regimeEma === null ? med : (1 - alpha) * regimeEma + alpha * med;
  const breadth =
    trends.filter((t) => t > 0).length / Math.max(1, trends.length);
  let gross = clamp(0.72 + regimeEma * 12, MIN_GROSS, MAX_GROSS);
  if (breadth < 0.3) gross *= 0.7;
  else if (breadth > 0.7) gross = Math.min(MAX_GROSS, gross * 1.05);
  // Early on the 24h trend is really a shorter trend; trust it less and
  // stay near the starter exposure until a day of bars exists.
  if (barsSeen < 24) {
    gross = STARTER_GROSS + (gross - STARTER_GROSS) * (barsSeen / 24);
  }
  return clamp(gross, MIN_GROSS, MAX_GROSS);
}

/** Target weight per symbol for this rebalance. */
function computeTarget(seq: number, barsSeen: number): Map<string, number> {
  const target = new Map<string, number>();
  const ranked = rankSymbols(seq);
  const gross = grossExposure(ranked, barsSeen);

  if (barsSeen < 4) {
    // No history to rank on: spread the starter exposure over everything.
    const each = gross / Math.max(1, ranked.length);
    for (const r of ranked) target.set(r.symbol, each);
    return target;
  }

  const eligible = ranked.filter(
    (r) =>
      (cooldownUntil.get(r.symbol) ?? -1) <= seq &&
      r.lastSeenSeq >= seq - 1, // bar in the latest batch (or the one before)
  );
  if (eligible.length === 0) return target;

  // Momentum tilt across the whole universe: a symbol trending +3% gets
  // roughly 40% more weight than one trending -3%, calmer names get a bit
  // more than wild ones, and the per-symbol cap binds the top end. Weights
  // move gradually as trends evolve, which keeps turnover (and fees) low.
  // Local testing showed stronger tilts mostly bought noise, so this one
  // is deliberately gentle; the regime exposure does the heavy lifting.
  const raw = eligible.map(
    (r) =>
      Math.exp(clamp(r.trend, -0.05, 0.05) * 6) / Math.sqrt(0.006 + r.vol),
  );
  // Water-filling: weights sum to the target gross even after the
  // per-symbol cap binds -- capped names hand their excess to the rest
  // instead of silently shrinking total exposure below the regime call.
  const weights = new Array<number>(eligible.length).fill(0);
  let remaining = gross;
  let active = eligible.map((_, i) => i);
  while (active.length > 0 && remaining > 0) {
    const activeRaw = active.reduce((a, i) => a + raw[i], 0);
    const capped = active.filter(
      (i) => (remaining * raw[i]) / activeRaw > MAX_WEIGHT,
    );
    if (capped.length === 0) {
      for (const i of active) weights[i] = (remaining * raw[i]) / activeRaw;
      break;
    }
    for (const i of capped) {
      weights[i] = MAX_WEIGHT;
      remaining -= MAX_WEIGHT;
    }
    active = active.filter((i) => !capped.includes(i));
  }
  // Drop dust weights and hand their share to the survivors, cap-aware.
  let dust = 0;
  eligible.forEach((r, i) => {
    if (weights[i] >= 0.015) target.set(r.symbol, weights[i]);
    else dust += weights[i];
  });
  if (dust > 0 && target.size > 0) {
    const room = [...target.entries()].reduce(
      (a, [, w]) => a + Math.max(0, MAX_WEIGHT - w),
      0,
    );
    const give = Math.min(dust, room);
    if (give > 0 && room > 0) {
      for (const [symbol, w] of target) {
        target.set(symbol, w + (give * Math.max(0, MAX_WEIGHT - w)) / room);
      }
    }
  }
  if (target.size === 0 && gross > 0) {
    // Exposure is tiny but non-zero: park it in the single strongest name
    // rather than churning dust positions across the universe.
    target.set(eligible[0].symbol, Math.min(MAX_WEIGHT, gross));
  }
  return target;
}

// ------------------------------------------------------------ order making

function decideOrders(batch: Batch): Order[] {
  if (hello === null) return [];
  const seq = batch.seq;
  const warmup = hello.warmup_bars ?? 0;
  if (seq < warmup) {
    pendingOrders = 0;
    return []; // trading closed; just build bar history
  }
  const tradeSeq = seq - warmup;

  const quoteScale = Math.pow(10, hello.capital.quote_scale);
  const cashUsdc = Number(BigInt(batch.account.cash_quote_units)) / quoteScale;
  const equityUsdc =
    Number(BigInt(batch.account.equity_quote_units)) / quoteScale;
  if (equityUsdc <= 0) return [];

  const positions = new Map<string, Position>();
  for (const pos of batch.account.positions) {
    if (BigInt(pos.qty) > 0n) positions.set(pos.symbol, pos);
  }
  const currentWeight = new Map<string, number>();
  for (const [symbol, pos] of positions) {
    currentWeight.set(symbol, positionValueUsdc(pos) / equityUsdc);
  }

  const orders: Order[] = [];
  const maxOrders = hello.caps.max_orders_per_bar;
  const soldThisBar = new Set<string>();

  const pushSell = (symbol: string, fraction: number): void => {
    const pos = positions.get(symbol);
    if (!pos || orders.length >= maxOrders) return;
    const qty = BigInt(pos.qty);
    if (qty <= 0n) return;
    let sellQty: bigint;
    if (fraction >= 0.999) {
      sellQty = qty;
    } else {
      sellQty = (qty * BigInt(Math.round(fraction * 10000))) / 10000n;
    }
    if (sellQty <= 0n) return;
    orders.push({
      side: 'sell',
      client_id: nextClientId(seq),
      symbol,
      qty: sellQty.toString(),
      max_slippage_bps: SELL_MAX_SLIPPAGE_BPS,
    });
    soldThisBar.add(symbol);
  };

  // 1) Risk exits, checked on every bar regardless of the rebalance clock.
  for (const [symbol, pos] of positions) {
    const st = symbols.get(symbol);
    if (!st || st.closes.length === 0) continue;
    const value = positionValueUsdc(pos);
    const cost = Number(BigInt(pos.cost_quote_units)) / quoteScale;
    const unrealised = cost > 0 ? value / cost - 1 : 0;
    const lastClose = st.closes[st.closes.length - 1];
    const offPeak =
      st.peakClose > 0 ? lastClose / st.peakClose - 1 : 0;
    const overweight = (currentWeight.get(symbol) ?? 0) > 0.235;
    if (unrealised <= HARD_STOP || offPeak <= TRAIL_STOP) {
      pushSell(symbol, 1);
      cooldownUntil.set(symbol, seq + COOLDOWN_BARS);
      lastTarget.delete(symbol);
    } else if (overweight) {
      // Trim back toward the per-symbol cap even between rebalances.
      const excess =
        ((currentWeight.get(symbol) ?? 0) - MAX_WEIGHT) * equityUsdc;
      if (value > 0) pushSell(symbol, clamp(excess / value, 0, 1));
    }
  }

  // 2) Scheduled rebalance toward fresh target weights, plus a buy-only
  //    top-up on the following bar (sell proceeds cannot fund buys in the
  //    same reply, so rotation buys land one bar after rotation sells).
  const barsSeen =
    symbols.size > 0
      ? Math.max(...[...symbols.values()].map((s) => s.closes.length))
      : 0;
  const isRebalance = tradeSeq % REBALANCE_EVERY === 0;
  const isTopUp = tradeSeq % REBALANCE_EVERY === 1 && lastTarget.size > 0;

  if (isRebalance) {
    lastTarget = computeTarget(seq, barsSeen);
  }

  if (isRebalance || isTopUp) {
    const deadBand = DEAD_BAND;
    // Sells first: anything held above its target (or no longer targeted).
    // The top-up bar sells too, so a rotation sell rejected at the
    // rebalance (its fill report arrives on the top-up bar) is retried
    // immediately instead of waiting a whole rebalance cycle.
    for (const [symbol, pos] of positions) {
      if (soldThisBar.has(symbol)) continue;
      const targetW = lastTarget.get(symbol) ?? 0;
      const currentW = currentWeight.get(symbol) ?? 0;
      const driftUsdc = (currentW - targetW) * equityUsdc;
      if (driftUsdc > Math.max(MIN_TRADE_USDC, deadBand * equityUsdc)) {
        const value = positionValueUsdc(pos);
        if (value > 0) pushSell(symbol, clamp(driftUsdc / value, 0, 1));
      }
    }
    // Buys: spend only cash already on hand, scaled down if it falls short.
    const wants: { symbol: string; usdc: number }[] = [];
    for (const [symbol, targetW] of lastTarget) {
      if (soldThisBar.has(symbol)) continue;
      if ((cooldownUntil.get(symbol) ?? -1) > seq) continue;
      const st = symbols.get(symbol);
      if (!st || st.closes.length === 0 || st.lastSeenSeq < seq - 1) {
        continue; // no recent bar: the order could only reject
      }
      const currentW = currentWeight.get(symbol) ?? 0;
      const needUsdc = (targetW - currentW) * equityUsdc;
      if (needUsdc > Math.max(MIN_TRADE_USDC, deadBand * equityUsdc)) {
        wants.push({ symbol, usdc: needUsdc });
      }
    }
    const totalWant = wants.reduce((a, w) => a + w.usdc, 0);
    const spendable = Math.max(0, cashUsdc * 0.995);
    const scale = totalWant > spendable && totalWant > 0 ? spendable / totalWant : 1;
    // Second pass: cash freed by dropping sub-minimum scaled buys is
    // redistributed to the surviving wants (never above their need), so
    // a cash-short rotation still deploys what it can.
    const allocated = wants.map((w) => w.usdc * scale);
    let leftover = spendable - allocated.reduce((a, b) => a + b, 0);
    wants.forEach((w, i) => {
      if (allocated[i] < MIN_TRADE_USDC) {
        leftover += allocated[i];
        allocated[i] = 0;
      }
    });
    if (leftover > 0) {
      const headroom = wants.map((w, i) =>
        allocated[i] > 0 ? Math.max(0, w.usdc - allocated[i]) : 0,
      );
      const headroomSum = headroom.reduce((a, b) => a + b, 0);
      if (headroomSum > 0) {
        const give = Math.min(leftover, headroomSum);
        wants.forEach((w, i) => {
          allocated[i] += (give * headroom[i]) / headroomSum;
        });
      }
    }
    for (let i = 0; i < wants.length; i++) {
      if (orders.length >= maxOrders) break;
      const want = wants[i];
      const usdc = allocated[i];
      if (usdc < MIN_TRADE_USDC) continue;
      const units = BigInt(Math.floor(usdc * quoteScale));
      if (units < BigInt(hello.fees.min_notional_quote_units)) continue;
      orders.push({
        side: 'buy',
        client_id: nextClientId(seq),
        symbol: want.symbol,
        notional_quote_units: units.toString(),
        max_slippage_bps: BUY_MAX_SLIPPAGE_BPS,
      });
    }
  }

  // 3) Minimum-trade guarantee. The guardrail needs at least 8 trades; the
  //    starter basket plus rebalances normally clear that easily, but in a
  //    dead-flat window targets may barely move, so place small probe
  //    trades on a fixed schedule if the count is still short. Only filled
  //    trades count toward the guardrail, so the projection is fills so
  //    far plus at most the previous bar's still-unreported orders --
  //    never every order ever sent, which would let rejections inflate
  //    the count and suppress the probes exactly when they are needed.
  const unresolved = Math.max(0, pendingOrders - lastBatchFillCount);
  const projectedTrades = fillsSeen + unresolved;
  if (
    orders.length === 0 &&
    tradeSeq >= 18 &&
    tradeSeq % 4 === 2 &&
    projectedTrades < 12
  ) {
    const ranked = rankSymbols(seq);
    // Walk the ranking for a symbol that can actually fill: recent bar,
    // not cooling down, and weight room under the cap for the probe size.
    const candidate = ranked.find(
      (r) =>
        (cooldownUntil.get(r.symbol) ?? -1) <= seq &&
        r.lastSeenSeq >= seq - 1 &&
        (currentWeight.get(r.symbol) ?? 0) + PROBE_USDC / equityUsdc <=
          0.235,
    );
    const probeSell = (): void => {
      const held = [...positions.keys()]
        .filter((s) => (symbols.get(s)?.lastSeenSeq ?? -1) >= seq - 1)
        .sort(
          (a, b) =>
            (currentWeight.get(b) ?? 0) - (currentWeight.get(a) ?? 0),
        );
      for (const symbol of held) {
        const pos = positions.get(symbol);
        const value = pos ? positionValueUsdc(pos) : 0;
        if (value > PROBE_USDC * 2) {
          pushSell(symbol, PROBE_USDC / value);
          return;
        }
      }
    };
    if (probeBuyFailures >= 2) {
      probeSell(); // buys keep rejecting: make the trade count via a sell
    } else if (candidate && cashUsdc > PROBE_USDC * 2) {
      const clientId = nextClientId(seq);
      probeClientIds.add(clientId);
      orders.push({
        side: 'buy',
        client_id: clientId,
        symbol: candidate.symbol,
        notional_quote_units: BigInt(
          Math.floor(PROBE_USDC * quoteScale),
        ).toString(),
        max_slippage_bps: BUY_MAX_SLIPPAGE_BPS,
      });
    } else {
      probeSell();
    }
  }

  const reply = orders.slice(0, maxOrders);
  pendingOrders = reply.length;
  return reply;
}

// -------------------------------------------------------------------- main

function handleLine(line: string): void {
  const trimmed = line.trim();
  if (trimmed.length === 0) return;
  const msg = JSON.parse(trimmed) as Hello | Batch | { type: string };

  if (msg.type === 'hello') {
    hello = msg as Hello;
    symbols.clear();
    for (const info of hello.symbols) {
      symbols.set(info.symbol, {
        info,
        closes: [],
        peakClose: 0,
        lastSeenSeq: -1,
      });
    }
    return;
  }

  if (msg.type === 'batch') {
    const batch = msg as Batch;
    for (const bar of batch.bars) {
      const st = symbols.get(bar.symbol);
      if (!st) continue;
      st.closes.push(Number(BigInt(bar.c)));
      st.lastSeenSeq = batch.seq;
    }
    // Track the peak close of each held symbol for the trailing stop.
    const held = new Set(
      batch.account.positions
        .filter((p) => BigInt(p.qty) > 0n)
        .map((p) => p.symbol),
    );
    for (const [symbol, st] of symbols) {
      const last = st.closes[st.closes.length - 1] ?? 0;
      if (held.has(symbol)) {
        st.peakClose = Math.max(st.peakClose, last);
      } else {
        st.peakClose = last;
      }
    }
    lastBatchFillCount = batch.fills.length;
    for (const fill of batch.fills) {
      if (fill.status === 'filled') fillsSeen += 1;
      if (probeClientIds.has(fill.client_id)) {
        probeClientIds.delete(fill.client_id);
        probeBuyFailures =
          fill.status === 'filled' ? 0 : probeBuyFailures + 1;
      }
    }
    const orders = decideOrders(batch);
    process.stdout.write(
      JSON.stringify({ type: 'reply', seq: batch.seq, orders }) + '\n',
    );
    return;
  }

  if (msg.type === 'done') {
    // No reply on done. Close stdin explicitly so the process exits even
    // if the harness keeps its end of the pipe open; a bare process.exit
    // right after a stdout write could truncate the last reply, and no
    // write is pending here because done never gets a reply.
    rl.close();
    process.stdin.destroy();
    return;
  }
  // Anything else: nothing to reply.
}

const rl = createInterface({ input: process.stdin, terminal: false });
rl.on('line', handleLine);
