"""Bitget Spot backtest: AlgoAlpha Smart Money Breakout Channels, buy-only.
No live orders, no leverage, no short selling, no API keys required.
"""
import json, math, os, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from concurrent.futures import ThreadPoolExecutor

COINS = ("BTC",)

DAYS, WARMUP = 90, 2
FEE, SLIP = 0.001, 0.0005             # each side: 0.10% fee + 0.05% slippage
MAX_OPEN, RISK = 3, 0.01
NORMALIZATION_LENGTH = 100
BOX_DETECTION_LENGTH = 14
STRONG_CLOSES_ONLY = True
ALLOW_NESTED_CHANNELS = False

NOW = int(time.time() // 300 * 300)
START = NOW - DAYS * 86400
TRAIN_DAYS = DAYS * 7 // 10
SPLIT = START + TRAIN_DAYS * 86400
_lock, _next = threading.Lock(), [0.0]


def get(url):
    err = None
    for attempt in range(6):
        with _lock:
            wait = _next[0] - time.time()
            if wait > 0:
                time.sleep(wait)
            _next[0] = time.time() + 0.11
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "spot-smart-money-breakout-backtest"})
            with urllib.request.urlopen(req, timeout=25) as response:
                payload = json.load(response)
            if payload.get("code") != "00000":
                raise RuntimeError(str(payload))
            return payload.get("data") or []
        except Exception as exc:
            err = exc
            time.sleep(2 ** attempt)
    raise RuntimeError(err)


def fetch(coin):
    """Download 5m Bitget Spot candles, oldest first."""
    rows = {}
    end = NOW * 1000
    first = (START - WARMUP * 86400) * 1000
    try:
        while end > first:
            data = get("https://api.bitget.com/api/v2/spot/market/history-candles"
                       f"?symbol={coin}USDT&granularity=5min&endTime={end}&limit=200")
            if not data:
                break
            for d in data:
                ts = int(d[0]) // 1000
                if first // 1000 <= ts and ts + 300 <= NOW:
                    rows[ts] = [ts] + [float(x) for x in d[1:6]]
            oldest = min(int(d[0]) for d in data)
            if oldest >= end:
                break
            end = oldest
    except Exception as exc:
        print(f"{coin}: download failed ({exc}), skipped", flush=True)
        return coin, []
    bars = [rows[k] for k in sorted(rows)]
    if bars:
        days = (bars[-1][0] - bars[0][0]) / 86400
        print(f"{coin}: {len(bars)} candles, {days:.1f} days downloaded", flush=True)
    else:
        print(f"{coin}: no Bitget Spot data, skipped", flush=True)
    return coin, bars


def resample(bars, minutes):
    """Aggregate only complete, gap-free candles into the requested timeframe."""
    seconds = minutes * 60
    base_seconds = 300
    expected = seconds // base_seconds
    buckets = {}
    for bar in bars:
        ts = bar[0]
        key = ts - ts % seconds
        buckets.setdefault(key, {})[ts] = bar

    out = []
    for key in sorted(buckets):
        # Do not include a still-forming higher-timeframe candle.
        if key + seconds > NOW:
            continue
        group = buckets[key]
        expected_times = [key + i * base_seconds for i in range(expected)]
        if any(ts not in group for ts in expected_times):
            continue
        rows = [group[ts] for ts in expected_times]
        out.append([
            key,
            rows[0][1],
            max(row[2] for row in rows),
            min(row[3] for row in rows),
            rows[-1][4],
            sum(row[5] for row in rows),
        ])
    return out


def _rolling_stdev(values, length):
    out = [None] * len(values)
    for i in range(length - 1, len(values)):
        window = values[i-length+1:i+1]
        if any(x is None for x in window):
            continue
        mean = sum(window) / length
        out[i] = math.sqrt(sum((x-mean)**2 for x in window) / length)
    return out


def _cross_over(a_prev, a_now, b_prev, b_now):
    return (a_prev is not None and a_now is not None and
            b_prev is not None and b_now is not None and
            a_now > b_now and a_prev <= b_prev)


def _cross_under(a_prev, a_now, b_prev, b_now):
    return (a_prev is not None and a_now is not None and
            b_prev is not None and b_now is not None and
            a_now < b_now and a_prev >= b_prev)


def smart_money_breakouts(bars):
    """
    Port of AlgoAlpha Smart Money Breakout Channels signal logic.
    Visual-only volume delta/gauge is intentionally omitted: it does not
    participate in channel creation or bullish/bearish breakout conditions.
    Signals are evaluated on completed candles only.
    """
    n = len(bars)
    if n == 0:
        return [], [], []

    # Pine: lowest(low, 100), highest(high, 100), normalized close.
    normalized = [None] * n
    for i, b in enumerate(bars):
        lo_i = max(0, i - NORMALIZATION_LENGTH + 1)
        lows = [x[3] for x in bars[lo_i:i+1]]
        highs = [x[2] for x in bars[lo_i:i+1]]
        lo, hi = min(lows), max(highs)
        if hi > lo:
            normalized[i] = (b[4] - lo) / (hi - lo)

    vol = _rolling_stdev(normalized, 14)
    upper, lower = [None] * n, [None] * n
    lookback = BOX_DETECTION_LENGTH + 1

    # Pine highestbars/lowestbars return a negative bars-ago offset.
    for i in range(n):
        lo_i = max(0, i - lookback + 1)
        window = vol[lo_i:i+1]
        valid = [(j, x) for j, x in enumerate(window) if x is not None]
        if not valid:
            continue
        max_j, max_v = max(valid, key=lambda z: (z[1], z[0]))
        min_j, min_v = min(valid, key=lambda z: (z[1], -z[0]))
        max_offset = max_j - (len(window) - 1)
        min_offset = min_j - (len(window) - 1)
        upper[i] = (max_offset + BOX_DETECTION_LENGTH) / BOX_DETECTION_LENGTH
        lower[i] = (min_offset + BOX_DETECTION_LENGTH) / BOX_DETECTION_LENGTH

    bullish = [False] * n
    bearish = [False] * n
    bull_width = [0.0] * n

    since_reset = None
    channels = []

    for i, b in enumerate(bars):
        cross_reset = i > 0 and _cross_over(
            lower[i-1], lower[i], upper[i-1], upper[i]
        )
        if cross_reset:
            since_reset = 0
        elif since_reset is not None:
            since_reset += 1

        # Pine: duration=max(nz(barssince(crossover(lower, upper))), 1)
        duration = max((since_reset if since_reset is not None else 0), 1)
        # Pine: h=ta.highest(high, duration), l=ta.lowest(low, duration)
        window_start = max(0, i - duration + 1)
        range_high = max(x[2] for x in bars[window_start:i+1])
        range_low = min(x[3] for x in bars[window_start:i+1])

        channel_cross = i > 0 and _cross_over(
            upper[i-1], upper[i], lower[i-1], lower[i]
        )
        if channel_cross and duration > 10:
            top, bottom = range_high, range_low
            # Nested Channels=false: reject a channel that overlaps an
            # already-active channel, matching f_can_create().
            can_create = True
            if not ALLOW_NESTED_CHANNELS:
                for ch in channels:
                    if top > ch["bottom"] and bottom < ch["top"]:
                        can_create = False
                        break
            if can_create and top > bottom:
                channels.append({"top": top, "bottom": bottom})

        if channels:
            remaining = []
            body_price = (b[4] + b[1]) / 2.0 if STRONG_CLOSES_ONLY else b[4]
            for ch in channels:
                if body_price > ch["top"]:
                    bullish[i] = True
                    bull_width[i] = max(bull_width[i], ch["top"] - ch["bottom"])
                elif body_price < ch["bottom"]:
                    bearish[i] = True
                else:
                    remaining.append(ch)
            channels = remaining

    return bullish, bearish, bull_width


def make_trades(coin, bars, tf):
    bullish, bearish, bull_width = smart_money_breakouts(bars)
    trades = []
    i = 0
    while i < len(bars) - 2:
        if not bullish[i]:
            i += 1
            continue

        entry_i = i + 1
        if bars[entry_i][0] < START:
            i += 1
            continue
        entry = bars[entry_i][1]
        if entry <= 0:
            i += 1
            continue

        exit_i = None
        for j in range(entry_i, len(bars) - 1):
            if bearish[j]:
                exit_i = j + 1
                break
        if exit_i is None:
            i += 1
            continue

        exit_price = bars[exit_i][1]
        if exit_price <= 0:
            i += 1
            continue

        buy_at, sell_at = entry * (1 + SLIP), exit_price * (1 - SLIP)
        net = sell_at / buy_at * (1 - FEE)**2 - 1
        channel_risk = bull_width[i] / entry if bull_width[i] > 0 else 0.01
        trades.append({
            "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
            "gross": exit_price / entry - 1, "net": net,
            "risk": max(channel_risk + 2*(FEE+SLIP), 0.003),
            "rr": 0, "reason": "BEARISH_CHANNEL_BREAKOUT", "rsi": 0
        })
        i = exit_i

    return trades

def portfolio(candidates):
    selected, active = [], []
    for trade in sorted(candidates, key=lambda x: x["in"]):
        active = [x for x in active if x["out"] > trade["in"]]
        if len(active) >= MAX_OPEN or any(x["coin"] == trade["coin"] for x in active):
            continue
        trade["size"] = min(RISK/max(trade["risk"], 1e-9), 1/MAX_OPEN)
        active.append(trade)
        selected.append(trade)
    return selected


def report(label, trades):
    if not trades:
        print(f"{label}: no closed trades", flush=True)
        return
    wins = sum(t["net"] for t in trades if t["net"] > 0)
    losses = -sum(t["net"] for t in trades if t["net"] <= 0)
    equity = peak = 1.0
    max_dd = 0.0
    for t in sorted(trades, key=lambda x: x["out"]):
        equity *= 1 + t["size"]*t["net"]
        peak = max(peak, equity)
        max_dd = max(max_dd, 1-equity/peak)
    count = len(trades)
    win_rate = 100*sum(t["net"] > 0 for t in trades)/count
    avg_net = 100*sum(t["net"] for t in trades)/count
    pf = wins/losses if losses else float("inf")
    targets = sum(t["reason"] == "TARGET" for t in trades)
    stops = sum(t["reason"] == "STOP" for t in trades)
    timed = sum(t["reason"] == "TIME" for t in trades)
    print(f"{label}: trades={count} win={win_rate:.1f}% avg_net={avg_net:+.3f}% "
          f"PF={pf:.2f} account={100*(equity-1):+.2f}% maxDD={100*max_dd:.2f}% "
          f"targets={targets} stops={stops} time_exits={timed}", flush=True)



# ───────────── Scalp Pro: EMA/RSI/ATR pullback scalping ─────────────
# Expert backtest settings: 100% Spot allocation, one position at a time.
SCALP_EXPERT_CAPITAL = 10000.0
SCALP_EXPERT_FEE = 0.0005       # 0.05% per side
SCALP_EXPERT_SLIP = SLIP        # retain 0.05% slippage per side

SCALP = {
    "fast": 9, "slow": 21, "trend": 50, "rsi": 7,
    "rsi_buy": 52.0, "rsi_sell": 48.0, "pull_bars": 6,
    "atr": 14, "sl_mult": 1.2, "tp_mult": 2.0,
    "min_atr_pct": 0.01, "cool_bars": 5,
    "use_vol": False, "vol_mult": 1.2,
    "use_time": True, "from_hhmm": 700, "to_hhmm": 2100, "tz_h": 2,
}

def _ema(values, length):
    # Pine ta.ema: seed with the first source value, then recurse.
    out = [None] * len(values)
    if not values:
        return out
    out[0] = values[0]
    alpha = 2.0 / (length + 1)
    for i in range(1, len(values)):
        out[i] = alpha * values[i] + (1-alpha) * out[i-1]
    return out


def _wilder(values, length):
    out = [None] * len(values)
    if len(values) < length:
        return out
    out[length-1] = sum(values[:length]) / length
    for i in range(length, len(values)):
        out[i] = (out[i-1] * (length-1) + values[i]) / length
    return out


def _rsi_series(closes, length):
    # Pine ta.rsi uses RMA of the length actual close-to-close changes;
    # the first bar has no change and is excluded from the seed.
    n = len(closes)
    out = [None] * n
    if n <= length:
        return out
    gains = [max(closes[i]-closes[i-1], 0.0) for i in range(1, n)]
    losses = [max(closes[i-1]-closes[i], 0.0) for i in range(1, n)]
    avg_gain = [None] * n
    avg_loss = [None] * n
    avg_gain[length] = sum(gains[:length]) / length
    avg_loss[length] = sum(losses[:length]) / length
    for i in range(length+1, n):
        avg_gain[i] = (avg_gain[i-1]*(length-1) + gains[i-1]) / length
        avg_loss[i] = (avg_loss[i-1]*(length-1) + losses[i-1]) / length
    for i in range(length, n):
        if avg_loss[i] == 0:
            out[i] = 100.0 if avg_gain[i] > 0 else 50.0
        else:
            rs = avg_gain[i] / avg_loss[i]
            out[i] = 100.0 - 100.0 / (1.0 + rs)
    return out


def _atr_series(bars, length):
    tr = []
    for i, b in enumerate(bars):
        if i == 0:
            tr.append(b[2] - b[3])
        else:
            prev_close = bars[i-1][4]
            tr.append(max(b[2]-b[3], abs(b[2]-prev_close), abs(b[3]-prev_close)))
    return _wilder(tr, length)


def _session_ok(ts):
    if not SCALP["use_time"]:
        return True
    shifted = time.gmtime(ts + SCALP["tz_h"] * 3600)
    hhmm = shifted.tm_hour * 100 + shifted.tm_min
    start, end = SCALP["from_hhmm"], SCALP["to_hhmm"]
    return start <= hhmm <= end if start <= end else (hhmm >= start or hhmm <= end)


def scalp_pro_signals(bars):
    """Completed-bar signals; all indicator calculations use current/past bars only."""
    n = len(bars)
    closes = [b[4] for b in bars]
    fast = _ema(closes, SCALP["fast"])
    slow = _ema(closes, SCALP["slow"])
    trend = _ema(closes, SCALP["trend"])
    rsi = _rsi_series(closes, SCALP["rsi"])
    atr = _atr_series(bars, SCALP["atr"])
    vol_avg = [None] * n
    for i in range(19, n):
        vol_avg[i] = sum(bars[j][5] for j in range(i-19, i+1)) / 20.0

    buys, sells = [False]*n, [False]*n
    buy_sl, buy_tp, sell_sl, sell_tp = [None]*n, [None]*n, [None]*n, [None]*n
    last_buy = last_sell = -10000
    for i in range(1, n):
        if any(x is None for x in (fast[i], fast[i-1], slow[i], trend[i], trend[i-1], rsi[i], rsi[i-1], atr[i])):
            continue
        b = bars[i]
        atr_pct = atr[i] / closes[i] * 100 if closes[i] else 0
        in_window = _session_ok(b[0])
        vol_ok = (not SCALP["use_vol"] or
                  (vol_avg[i] is not None and b[5] > vol_avg[i] * SCALP["vol_mult"]))
        calm = atr_pct >= SCALP["min_atr_pct"]
        up = closes[i] > trend[i] and fast[i] > slow[i] and trend[i] > trend[i-1-2] if i >= 3 and trend[i-3] is not None else False
        down = closes[i] < trend[i] and fast[i] < slow[i] and trend[i] < trend[i-3] if i >= 3 and trend[i-3] is not None else False
        lo = max(0, i-SCALP["pull_bars"]+1)
        dip = min(x[3] for x in bars[lo:i+1]) < fast[i]
        rally = max(x[2] for x in bars[lo:i+1]) > fast[i]
        cross_up = closes[i] > fast[i] and closes[i-1] <= fast[i-1]
        cross_down = closes[i] < fast[i] and closes[i-1] >= fast[i-1]
        raw_buy = up and dip and cross_up and rsi[i] > SCALP["rsi_buy"] and rsi[i] > rsi[i-1] and calm and in_window and vol_ok
        raw_sell = down and rally and cross_down and rsi[i] < SCALP["rsi_sell"] and rsi[i] < rsi[i-1] and calm and in_window and vol_ok
        gap_buy = i-last_buy > SCALP["cool_bars"] and i-last_sell > SCALP["cool_bars"]
        gap_sell = i-last_sell > SCALP["cool_bars"] and i-last_buy > SCALP["cool_bars"]
        if raw_buy and gap_buy:
            buys[i] = True
            buy_sl[i] = closes[i] - atr[i] * SCALP["sl_mult"]
            buy_tp[i] = closes[i] + atr[i] * SCALP["tp_mult"]
            last_buy = i
        elif raw_sell and gap_sell:
            sells[i] = True
            sell_sl[i] = closes[i] + atr[i] * SCALP["sl_mult"]
            sell_tp[i] = closes[i] - atr[i] * SCALP["tp_mult"]
            last_sell = i
    return buys, sells, buy_sl, buy_tp, rsi, atr


def make_scalp_trades(coin, bars, tf):
    buys, sells, stops, targets, rsis, atrs = scalp_pro_signals(bars)
    trades = []
    i = 0
    while i < len(bars)-2:
        if not buys[i]:
            i += 1
            continue
        entry_i = i+1
        entry = bars[entry_i][1]
        if bars[entry_i][0] < START or entry <= 0:
            i += 1
            continue
        sl, tp = stops[i], targets[i]
        exit_i, reason, exit_price = None, None, None
        for j in range(entry_i, len(bars)-1):
            low, high = bars[j][3], bars[j][2]
            # Conservative OHLC handling: if SL and TP touch in one candle, count SL first.
            if low <= sl:
                exit_i, reason, exit_price = j, "STOP", min(bars[j][1], sl)
                break
            if high >= tp:
                exit_i, reason, exit_price = j, "TARGET", max(bars[j][1], tp)
                break
            if sells[j]:
                exit_i, reason, exit_price = j+1, "SELL_SIGNAL", bars[j+1][1]
                break
        if exit_i is None or exit_price is None or exit_price <= 0:
            i += 1
            continue
        buy_at, sell_at = entry*(1+SCALP_EXPERT_SLIP), exit_price*(1-SCALP_EXPERT_SLIP)
        net = sell_at/buy_at*(1-SCALP_EXPERT_FEE)**2-1
        risk_pct = max((entry-sl)/entry, 0.003)
        trades.append({
            "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
            "gross": exit_price/entry-1, "net": net, "risk": risk_pct,
            "rr": SCALP["tp_mult"]/SCALP["sl_mult"], "reason": reason,
            "rsi": rsis[i] or 0,
        })
        i = exit_i
    return trades


def expert_spot_portfolio(candidates):
    """One 100%-equity Spot position at a time; never opens shorts."""
    selected = []
    available_at = -1
    for trade in sorted(candidates, key=lambda x: x["in"]):
        if trade["in"] < available_at:
            continue
        trade["size"] = 1.0
        selected.append(trade)
        available_at = trade["out"]
    return selected


def report_expert(label, trades):
    report(label, trades)
    ending = SCALP_EXPERT_CAPITAL
    for t in sorted(trades, key=lambda x: x["out"]):
        ending *= 1.0 + t["net"]
    print(f"{label} CAPITAL: initial=${SCALP_EXPERT_CAPITAL:,.2f} ending=${ending:,.2f} net=${ending-SCALP_EXPERT_CAPITAL:+,.2f}", flush=True)


def run_scalp_pro(raw, tf):
    print(f"\\n========== SCALP PRO EXPERT SPOT: {tf}m ==========", flush=True)
    print(f"EXPERT SETTINGS: capital=${SCALP_EXPERT_CAPITAL:.2f}, position=100%, fee={SCALP_EXPERT_FEE*100:.2f}% per side, slippage={SCALP_EXPERT_SLIP*100:.2f}% per side, long-only, one position at a time; no live orders", flush=True)
    candidates = []
    for coin, pair in raw.items():
        bars = pair[0] if tf == 5 else pair[1]
        if len(bars) < 220:
            continue
        trades = make_scalp_trades(coin, bars, tf)
        candidates.extend(trades)
        print(f"{coin} {tf}m Scalp Pro Expert: {len(trades)} closed trades", flush=True)
    all_trades = expert_spot_portfolio([dict(t) for t in candidates])
    train = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
    test = [t for t in candidates if t["in"] >= SPLIT]
    train_trades = expert_spot_portfolio([dict(t) for t in train])
    test_trades = expert_spot_portfolio([dict(t) for t in test])
    report_expert(f"SCALP PRO EXPERT ALL ({DAYS}d)", all_trades)
    report_expert(f"SCALP PRO EXPERT TRAIN ({TRAIN_DAYS}d)", train_trades)
    report_expert(f"SCALP PRO EXPERT TEST ({DAYS-TRAIN_DAYS}d)", test_trades)
    counts = {}
    for t in test_trades:
        counts[t["reason"]] = counts.get(t["reason"], 0)+1
    print("SCALP PRO EXPERT TEST exits: " + (", ".join(f"{k}={v}" for k,v in sorted(counts.items())) if counts else "none"), flush=True)



# ───────────── Divergence Hunter: confirmed RSI divergences ─────────────
DIVERGENCE = {
    "rsi_len": 14, "left": 3, "right": 3,
    "entry_ema": 9, "trend_ema": 200, "atr": 14,
    "stop_atr": 1.5, "target_r": 2.5,
    "risk_fraction": 0.005, "max_open": 3,
}

def divergence_signals(bars):
    """Return confirmed regular/hidden bullish and bearish RSI divergence events.
    A pivot at p is only emitted at p+right, so no future bars are used early.
    """
    n = len(bars)
    closes = [b[4] for b in bars]
    rsi = _rsi_series(closes, DIVERGENCE["rsi_len"])
    ema = _ema(closes, DIVERGENCE["entry_ema"])
    atr = _atr_series(bars, DIVERGENCE["atr"])
    events = {"regular": [False]*n, "hidden": [False]*n,
              "bearish": [False]*n}
    lows, highs = [], []
    left, right = DIVERGENCE["left"], DIVERGENCE["right"]

    for i in range(left + right, n):
        p = i - right
        if rsi[p] is None or atr[i] is None or ema[i] is None:
            continue
        low_window = [bars[k][3] for k in range(p-left, p+right+1)]
        high_window = [bars[k][2] for k in range(p-left, p+right+1)]
        is_low = bars[p][3] == min(low_window) and low_window.count(min(low_window)) == 1
        is_high = bars[p][2] == max(high_window) and high_window.count(max(high_window)) == 1

        if is_low:
            if lows:
                prev_p, prev_price, prev_rsi = lows[-1]
                price, oscillator = bars[p][3], rsi[p]
                if price < prev_price and oscillator > prev_rsi:
                    events["regular"][i] = True
                elif price > prev_price and oscillator < prev_rsi:
                    events["hidden"][i] = True
            lows.append((p, bars[p][3], rsi[p]))

        if is_high:
            if highs:
                prev_p, prev_price, prev_rsi = highs[-1]
                if bars[p][2] > prev_price and rsi[p] < prev_rsi:
                    events["bearish"][i] = True
            highs.append((p, bars[p][2], rsi[p]))

    return events, ema, atr, rsi


def _hourly_trend_map(bars, hourly_bars):
    """Map each lower-timeframe bar to the latest fully closed 1h EMA value."""
    hclose = [b[4] for b in hourly_bars]
    hema = _ema(hclose, DIVERGENCE["trend_ema"])
    out, j, latest = [], 0, None
    for b in bars:
        close_time = b[0] + (bars[1][0]-bars[0][0] if len(bars) > 1 else 300)
        while j < len(hourly_bars) and hourly_bars[j][0] + 3600 <= close_time:
            latest = hema[j]
            j += 1
        out.append(latest)
    return out


def make_divergence_trades(coin, bars, hourly_bars, variant, use_trend):
    events, ema, atr, rsi = divergence_signals(bars)
    trend = _hourly_trend_map(bars, hourly_bars)
    trades = []
    i = 0
    while i < len(bars)-2:
        signal = events["regular"][i] if variant == "regular" else (
            events["hidden"][i] if variant == "hidden" else
            (events["regular"][i] or events["hidden"][i]))
        if not signal or ema[i] is None or atr[i] is None:
            i += 1
            continue
        # Confirmation must occur on the divergence-confirmation candle itself.
        if bars[i][4] <= ema[i] or (use_trend and
                (trend[i] is None or bars[i][4] <= trend[i])):
            i += 1
            continue
        entry_i = i + 1
        if bars[entry_i][0] < START or bars[entry_i][1] <= 0:
            i += 1
            continue
        entry = bars[entry_i][1]
        stop_distance = atr[i] * DIVERGENCE["stop_atr"]
        stop = entry - stop_distance
        target = entry + stop_distance * DIVERGENCE["target_r"]
        exit_i = exit_price = None
        reason = None
        for j in range(entry_i, len(bars)-1):
            low, high = bars[j][3], bars[j][2]
            # Conservative collision rule: stop wins if stop and target touch together.
            if low <= stop:
                exit_i, exit_price, reason = j, min(bars[j][1], stop), "STOP"
                break
            if high >= target:
                exit_i, exit_price, reason = j, max(bars[j][1], target), "TARGET"
                break
            if events["bearish"][j] and bars[j][4] < ema[j]:
                exit_i, exit_price, reason = j+1, bars[j+1][1], "BEARISH_DIVERGENCE"
                break
        if exit_i is None or exit_price is None or exit_price <= 0:
            i += 1
            continue
        buy_at = entry * (1 + SLIP)
        sell_at = exit_price * (1 - SLIP)
        net = sell_at / buy_at * (1 - FEE)**2 - 1
        trades.append({
            "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
            "gross": exit_price/entry-1, "net": net,
            "risk": max(stop_distance/entry + 2*(FEE+SLIP), 0.003),
            "size": 0.0, "reason": reason, "rsi": rsi[i] or 0,
        })
        i = exit_i
    return trades


def divergence_portfolio(candidates):
    """Deterministic, non-overlapping portfolio with capped concurrent risk."""
    selected, active = [], []
    # Stable alphabetical tie-break avoids dependence on COINS declaration order.
    for trade in sorted(candidates, key=lambda x: (x["in"], x["coin"], x["out"])):
        active = [x for x in active if x["out"] > trade["in"]]
        if len(active) >= DIVERGENCE["max_open"] or any(
                x["coin"] == trade["coin"] for x in active):
            continue
        trade["size"] = min(DIVERGENCE["risk_fraction"] /
                            max(trade["risk"], 1e-9), 1.0/DIVERGENCE["max_open"])
        selected.append(trade)
        active.append(trade)
    return selected


def run_divergence_hunter(raw, tf):
    print(f"\n========== DIVERGENCE HUNTER SPOT: {tf}m ==========", flush=True)
    print("SETTINGS: RSI=14, pivots=3/3 confirmed, EMA9 entry confirmation, "
          "1h EMA200 trend filter variants, ATR14 stop=1.5x, target=2.5R; "
          "Spot long-only; next-candle open; fees/slippage included; no live orders",
          flush=True)
    hourly = {coin: resample(pair[0], 60) for coin, pair in raw.items() if pair[0]}
    variants = (("regular", False), ("hidden", False), ("combined", False),
                ("regular", True), ("hidden", True), ("combined", True))
    for variant, use_trend in variants:
        candidates = []
        for coin, pair in raw.items():
            bars = pair[0] if tf == 5 else pair[1]
            if len(bars) < 260 or len(hourly.get(coin, [])) < 220:
                continue
            candidates.extend(make_divergence_trades(
                coin, bars, hourly[coin], variant, use_trend))
        all_trades = divergence_portfolio([dict(t) for t in candidates])
        train = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
        test = [t for t in candidates if t["in"] >= SPLIT]
        train_trades = divergence_portfolio([dict(t) for t in train])
        test_trades = divergence_portfolio([dict(t) for t in test])
        suffix = f"{variant.upper()} trend1h={'ON' if use_trend else 'OFF'}"
        report(f"DIVERGENCE {suffix} ALL {tf}m", all_trades)
        report(f"DIVERGENCE {suffix} TRAIN {tf}m", train_trades)
        report(f"DIVERGENCE {suffix} TEST {tf}m", test_trades)
        reasons = {}
        for t in test_trades:
            reasons[t["reason"]] = reasons.get(t["reason"], 0) + 1
        print("DIVERGENCE TEST exits " + suffix + ": " +
              (", ".join(f"{k}={v}" for k, v in sorted(reasons.items())) if reasons else "none"),
              flush=True)



# ───────────── Ichimoku Cloud: BTC Spot long-only backtest ─────────────
ICHIMOKU = {
    "tenkan": 9, "kijun": 26, "senkou_b": 52, "displacement": 26,
    "atr": 14, "stop_atr": 1.5, "risk_fraction": 0.005, "max_open": 1,
}

def _midpoint_hl(bars, length):
    out = [None] * len(bars)
    for i in range(length-1, len(bars)):
        window = bars[i-length+1:i+1]
        out[i] = (max(x[2] for x in window) + min(x[3] for x in window)) / 2.0
    return out


def ichimoku_series(bars):
    """Ichimoku values aligned without lookahead: visible cloud at i is spans from i-displacement."""
    n = len(bars)
    tenkan = _midpoint_hl(bars, ICHIMOKU["tenkan"])
    kijun = _midpoint_hl(bars, ICHIMOKU["kijun"])
    span_a_raw = [None] * n
    for i in range(n):
        if tenkan[i] is not None and kijun[i] is not None:
            span_a_raw[i] = (tenkan[i] + kijun[i]) / 2.0
    span_b_raw = _midpoint_hl(bars, ICHIMOKU["senkou_b"])
    displacement = ICHIMOKU["displacement"]
    cloud_a, cloud_b = [None]*n, [None]*n
    for i in range(displacement, n):
        cloud_a[i] = span_a_raw[i-displacement]
        cloud_b[i] = span_b_raw[i-displacement]
    atr = _atr_series(bars, ICHIMOKU["atr"])
    return tenkan, kijun, cloud_a, cloud_b, atr


def make_ichimoku_trades(coin, bars, tf, target_r, use_chikou):
    tenkan, kijun, cloud_a, cloud_b, atr = ichimoku_series(bars)
    closes = [b[4] for b in bars]
    trades, i = [], 1
    while i < len(bars)-2:
        vals = (tenkan[i], tenkan[i-1], kijun[i], kijun[i-1],
                cloud_a[i], cloud_b[i], atr[i], kijun[i-1])
        if any(x is None for x in vals):
            i += 1
            continue
        cloud_top = max(cloud_a[i], cloud_b[i])
        chikou_ok = (not use_chikou or
                     (i >= ICHIMOKU["displacement"] and
                      closes[i] > closes[i-ICHIMOKU["displacement"]]))
        bullish_cross = _cross_over(tenkan[i-1], tenkan[i],
                                    kijun[i-1], kijun[i])
        above_cloud = closes[i] > cloud_top
        kijun_rising = kijun[i] > kijun[i-1]
        if not (bullish_cross and above_cloud and kijun_rising and chikou_ok):
            i += 1
            continue

        entry_i = i+1
        if bars[entry_i][0] < START or bars[entry_i][1] <= 0:
            i += 1
            continue
        entry = bars[entry_i][1]
        stop_distance = atr[i] * ICHIMOKU["stop_atr"]
        stop = entry - stop_distance
        target = entry + target_r * stop_distance
        exit_i = exit_price = None
        reason = None
        for j in range(entry_i, len(bars)-1):
            low, high = bars[j][3], bars[j][2]
            if low <= stop:
                exit_i, exit_price, reason = j, min(bars[j][1], stop), "STOP"
                break
            if high >= target:
                exit_i, exit_price, reason = j, max(bars[j][1], target), "TARGET"
                break
            # Confirmed-bar trend failure; execute at next candle open.
            if closes[j] < kijun[j]:
                exit_i, exit_price, reason = j+1, bars[j+1][1], "KIJUN_LOSS"
                break
        if exit_i is None or exit_price is None or exit_price <= 0:
            i += 1
            continue
        buy_at = entry * (1+SLIP)
        sell_at = exit_price * (1-SLIP)
        net = sell_at/buy_at*(1-FEE)**2 - 1
        risk = max(stop_distance/entry + 2*(FEE+SLIP), 0.003)
        trades.append({
            "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
            "gross": exit_price/entry-1, "net": net, "risk": risk,
            "size": 0.0, "reason": reason, "rsi": 0,
        })
        i = exit_i
    return trades


def ichimoku_portfolio(candidates):
    selected, active = [], []
    for trade in sorted(candidates, key=lambda x: (x["in"], x["coin"], x["out"])):
        active = [x for x in active if x["out"] > trade["in"]]
        if len(active) >= ICHIMOKU["max_open"] or any(x["coin"] == trade["coin"] for x in active):
            continue
        trade["size"] = min(ICHIMOKU["risk_fraction"]/max(trade["risk"], 1e-9),
                            1.0/ICHIMOKU["max_open"])
        selected.append(trade)
        active.append(trade)
    return selected


def report_ichimoku(label, trades):
    if not trades:
        print(f"{label}: no closed trades", flush=True)
        return
    weighted = [t["size"]*t["net"] for t in trades]
    gains = sum(x for x in weighted if x > 0)
    losses = -sum(x for x in weighted if x <= 0)
    equity = peak = 1.0
    max_dd = 0.0
    for t in sorted(trades, key=lambda x: x["out"]):
        equity *= 1.0 + t["size"]*t["net"]
        peak = max(peak, equity)
        max_dd = max(max_dd, 1.0-equity/peak)
    count = len(trades)
    win_rate = 100*sum(t["net"] > 0 for t in trades)/count
    avg_weighted = 100*sum(weighted)/count
    pf = gains/losses if losses else float("inf")
    reasons = {}
    for t in trades:
        reasons[t["reason"]] = reasons.get(t["reason"], 0)+1
    print(f"{label}: trades={count} win={win_rate:.1f}% avg_contribution={avg_weighted:+.3f}% "
          f"PF_weighted={pf:.2f} account={100*(equity-1):+.2f}% maxDD={100*max_dd:.2f}% "
          + " ".join(f"{k}={v}" for k,v in sorted(reasons.items())), flush=True)


def run_ichimoku(raw, tf):
    print(f"\\n========== ICHIMOKU CLOUD BTC SPOT: {tf}m ==========", flush=True)
    print("SETTINGS: Tenkan=9, Kijun=26, Senkou B=52, displacement=26; "
          "visible cloud shifted correctly to avoid lookahead; buy on confirmed Tenkan/Kijun bullish cross "
          "above cloud with rising Kijun; next-bar-open entry; ATR14 stop=1.5x; "
          "targets=2R/2.5R; optional Chikou momentum filter; long-only, no live orders", flush=True)
    coin = "BTC"
    pair = raw.get(coin)
    if not pair:
        print("ICHIMOKU: BTC data unavailable", flush=True)
        return
    bars = pair[0] if tf == 5 else pair[1]
    for target_r in (2.0, 2.5):
        for use_chikou in (False, True):
            candidates = make_ichimoku_trades(coin, bars, tf, target_r, use_chikou)
            all_trades = ichimoku_portfolio([dict(t) for t in candidates])
            train = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
            test = [t for t in candidates if t["in"] >= SPLIT]
            train_trades = ichimoku_portfolio([dict(t) for t in train])
            test_trades = ichimoku_portfolio([dict(t) for t in test])
            tag = f"Ichimoku target={target_r:.1f}R Chikou={'ON' if use_chikou else 'OFF'} {tf}m"
            report_ichimoku(tag+" ALL", all_trades)
            report_ichimoku(tag+" TRAIN", train_trades)
            report_ichimoku(tag+" TEST", test_trades)



# ───────────── Supertrend + Daily VWAP: BTC Spot long-only backtest ─────────────
STVWAP = {
    "atr_len": 10, "factor": 3.0, "risk_fraction": 0.005,
    "max_open": 1,
}

def supertrend_vwap_series(bars):
    n = len(bars)
    atr = _atr_series(bars, STVWAP["atr_len"])
    st_line = [None] * n
    direction = [0] * n  # +1 bullish, -1 bearish
    upper, lower = [None] * n, [None] * n
    vwap = [None] * n
    day = None
    cum_pv = cum_vol = 0.0
    factor = STVWAP["factor"]

    for i, b in enumerate(bars):
        ts, high, low, close, volume = b[0], b[2], b[3], b[4], b[5]
        utc_day = ts // 86400
        if utc_day != day:
            day, cum_pv, cum_vol = utc_day, 0.0, 0.0
        typical = (high + low + close) / 3.0
        cum_pv += typical * volume
        cum_vol += volume
        if cum_vol > 0:
            vwap[i] = cum_pv / cum_vol

        if atr[i] is None:
            continue
        mid = (high + low) / 2.0
        basic_upper = mid + factor * atr[i]
        basic_lower = mid - factor * atr[i]
        if i == 0 or upper[i-1] is None or lower[i-1] is None:
            upper[i], lower[i] = basic_upper, basic_lower
            direction[i] = -1
            st_line[i] = upper[i]
            continue

        prev_close = bars[i-1][4]
        upper[i] = (basic_upper if basic_upper < upper[i-1] or prev_close > upper[i-1]
                    else upper[i-1])
        lower[i] = (basic_lower if basic_lower > lower[i-1] or prev_close < lower[i-1]
                    else lower[i-1])
        if direction[i-1] < 0:
            direction[i] = 1 if close > upper[i] else -1
        else:
            direction[i] = -1 if close < lower[i] else 1
        st_line[i] = lower[i] if direction[i] > 0 else upper[i]
    return atr, st_line, direction, vwap


def make_supertrend_vwap_trades(coin, bars, target_r, entry_mode):
    atr, st_line, direction, vwap = supertrend_vwap_series(bars)
    trades, i = [], 1
    while i < len(bars)-2:
        if any(x is None for x in (atr[i], st_line[i], st_line[i-1], vwap[i], vwap[i-1])):
            i += 1
            continue
        close, prev_close = bars[i][4], bars[i-1][4]
        if entry_mode == "FLIP":
            trigger = direction[i] > 0 and direction[i-1] < 0
        else:
            trigger = (direction[i] > 0 and close > vwap[i] and
                       prev_close <= vwap[i-1])
        if not (trigger and close > vwap[i]):
            i += 1
            continue

        entry_i = i+1
        entry = bars[entry_i][1]
        if entry <= 0 or bars[entry_i][0] < START:
            i += 1
            continue
        initial_stop = st_line[i]
        risk_distance = entry - initial_stop
        # Skip entries where Supertrend is not a valid protective stop below entry.
        if risk_distance <= 0 or risk_distance / entry > 0.04:
            i += 1
            continue
        target = entry + target_r * risk_distance
        exit_i = exit_price = None
        reason = None
        for j in range(entry_i, len(bars)-1):
            # Dynamic Supertrend stop uses only the line known at this completed bar.
            stop_j = st_line[j]
            if direction[j] > 0 and stop_j is not None and bars[j][3] <= stop_j:
                exit_i, exit_price, reason = j, min(bars[j][1], stop_j), "SUPERtrend_STOP"
                break
            if bars[j][3] <= initial_stop:
                exit_i, exit_price, reason = j, min(bars[j][1], initial_stop), "INITIAL_STOP"
                break
            if bars[j][2] >= target:
                exit_i, exit_price, reason = j, max(bars[j][1], target), "TARGET"
                break
            if direction[j] < 0:
                exit_i, exit_price, reason = j+1, bars[j+1][1], "ST_FLIP"
                break
        if exit_i is None or exit_price is None or exit_price <= 0:
            i += 1
            continue
        buy_at, sell_at = entry * (1+SLIP), exit_price * (1-SLIP)
        net = sell_at/buy_at*(1-FEE)**2 - 1
        risk = max(risk_distance/entry + 2*(FEE+SLIP), 0.003)
        trades.append({
            "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
            "gross": exit_price/entry-1, "net": net, "risk": risk,
            "size": 0.0, "reason": reason, "rsi": 0,
        })
        i = exit_i
    return trades


def supertrend_vwap_portfolio(candidates):
    selected, active = [], []
    for trade in sorted(candidates, key=lambda x: (x["in"], x["coin"], x["out"])):
        active = [x for x in active if x["out"] > trade["in"]]
        if len(active) >= STVWAP["max_open"] or any(x["coin"] == trade["coin"] for x in active):
            continue
        trade["size"] = min(STVWAP["risk_fraction"]/max(trade["risk"], 1e-9),
                            1.0/STVWAP["max_open"])
        selected.append(trade)
        active.append(trade)
    return selected


def report_supertrend_vwap(label, trades):
    if not trades:
        print(f"{label}: no closed trades", flush=True)
        return
    weighted = [t["size"]*t["net"] for t in trades]
    gains = sum(x for x in weighted if x > 0)
    losses = -sum(x for x in weighted if x < 0)
    equity = peak = 1.0
    max_dd = 0.0
    for t in sorted(trades, key=lambda x: x["out"]):
        equity *= 1.0 + t["size"]*t["net"]
        peak = max(peak, equity)
        max_dd = max(max_dd, 1.0-equity/peak)
    pf = gains/losses if losses else float("inf")
    win_rate = 100*sum(t["net"] > 0 for t in trades)/len(trades)
    avg = 100*sum(weighted)/len(trades)
    reasons = {}
    for t in trades:
        reasons[t["reason"]] = reasons.get(t["reason"], 0)+1
    print(f"{label}: trades={len(trades)} win={win_rate:.1f}% avg_contribution={avg:+.3f}% "
          f"PF_weighted={pf:.2f} account={100*(equity-1):+.2f}% maxDD={100*max_dd:.2f}% "
          + " ".join(f"{k}={v}" for k,v in sorted(reasons.items())), flush=True)


def run_supertrend_vwap(raw, tf):
    print(f"\\n========== SUPERtrend + DAILY VWAP BTC SPOT: {tf}m ==========", flush=True)
    print("SETTINGS: Supertrend ATR=10 factor=3; VWAP resets at UTC day; "
          "entries: bullish Supertrend flip or VWAP reclaim while Supertrend bullish; "
          "next-bar-open; targets=2R/2.5R; long-only; no live orders", flush=True)
    pair = raw.get("BTC")
    if not pair:
        print("ST+VWAP: BTC data unavailable", flush=True)
        return
    bars = pair[0] if tf == 5 else pair[1]
    for target_r in (2.0, 2.5):
        for mode in ("FLIP", "VWAP_RECLAIM"):
            candidates = make_supertrend_vwap_trades("BTC", bars, target_r, mode)
            train = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
            test = [t for t in candidates if t["in"] >= SPLIT]
            all_selected = supertrend_vwap_portfolio([dict(t) for t in candidates])
            train_selected = supertrend_vwap_portfolio([dict(t) for t in train])
            test_selected = supertrend_vwap_portfolio([dict(t) for t in test])
            tag = f"Supertrend+VWAP {mode} target={target_r:.1f}R {tf}m"
            report_supertrend_vwap(tag+" ALL", all_selected)
            report_supertrend_vwap(tag+" TRAIN", train_selected)
            report_supertrend_vwap(tag+" TEST", test_selected)


# ───────────── EMA 9/21 + Daily VWAP: BTC Spot long-only backtest ─────────────
EMA_VWAP = {
    "fast": 9, "slow": 21, "atr_len": 14, "stop_atr": 1.5,
    "risk_fraction": 0.005, "max_open": 1,
}

def ema_vwap_series(bars):
    closes = [b[4] for b in bars]
    fast = _ema(closes, EMA_VWAP["fast"])
    slow = _ema(closes, EMA_VWAP["slow"])
    atr = _atr_series(bars, EMA_VWAP["atr_len"])
    vwap = [None] * len(bars)
    day = None
    cum_pv = cum_vol = 0.0
    for i, b in enumerate(bars):
        utc_day = b[0] // 86400
        if utc_day != day:
            day, cum_pv, cum_vol = utc_day, 0.0, 0.0
        typical = (b[2] + b[3] + b[4]) / 3.0
        cum_pv += typical * b[5]
        cum_vol += b[5]
        if cum_vol > 0:
            vwap[i] = cum_pv / cum_vol
    return fast, slow, atr, vwap


def make_ema_vwap_trades(coin, bars, target_r):
    fast, slow, atr, vwap = ema_vwap_series(bars)
    trades, i = [], 1
    while i < len(bars)-2:
        if any(x is None for x in (fast[i], fast[i-1], slow[i], slow[i-1], atr[i], vwap[i])):
            i += 1
            continue
        # Confirmed bullish EMA9/EMA21 crossover, with the close above same-bar daily VWAP.
        cross_up = fast[i] > slow[i] and fast[i-1] <= slow[i-1]
        if not (cross_up and bars[i][4] > vwap[i]):
            i += 1
            continue

        entry_i = i + 1
        entry = bars[entry_i][1]
        if entry <= 0 or bars[entry_i][0] < START:
            i += 1
            continue
        stop_distance = atr[i] * EMA_VWAP["stop_atr"]
        stop = entry - stop_distance
        target = entry + target_r * stop_distance
        exit_i = exit_price = None
        reason = None
        for j in range(entry_i, len(bars)-1):
            # Conservative intrabar ordering: stop is evaluated before target.
            if bars[j][3] <= stop:
                exit_i, exit_price, reason = j, min(bars[j][1], stop), "ATR_STOP"
                break
            if bars[j][2] >= target:
                exit_i, exit_price, reason = j, max(bars[j][1], target), "TARGET"
                break
            if (fast[j] is not None and fast[j-1] is not None and
                    slow[j] is not None and slow[j-1] is not None and
                    fast[j] < slow[j] and fast[j-1] >= slow[j-1]):
                exit_i, exit_price, reason = j+1, bars[j+1][1], "EMA_BEAR_CROSS"
                break
        if exit_i is None or exit_price is None or exit_price <= 0:
            i += 1
            continue

        buy_at = entry * (1 + SLIP)
        sell_at = exit_price * (1 - SLIP)
        net = sell_at / buy_at * (1 - FEE)**2 - 1
        risk = max(stop_distance / entry + 2*(FEE+SLIP), 0.003)
        trades.append({
            "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
            "gross": exit_price/entry-1, "net": net, "risk": risk,
            "size": 0.0, "reason": reason, "rsi": 0,
        })
        i = exit_i
    return trades


def ema_vwap_portfolio(candidates):
    selected, active = [], []
    for trade in sorted(candidates, key=lambda x: (x["in"], x["coin"], x["out"])):
        active = [x for x in active if x["out"] > trade["in"]]
        if len(active) >= EMA_VWAP["max_open"] or any(x["coin"] == trade["coin"] for x in active):
            continue
        trade["size"] = min(EMA_VWAP["risk_fraction"] / max(trade["risk"], 1e-9),
                            1.0 / EMA_VWAP["max_open"])
        selected.append(trade)
        active.append(trade)
    return selected


def report_ema_vwap(label, trades):
    if not trades:
        print(f"{label}: no closed trades", flush=True)
        return
    weighted = [t["size"] * t["net"] for t in trades]
    gains = sum(x for x in weighted if x > 0)
    losses = -sum(x for x in weighted if x < 0)
    equity = peak = 1.0
    max_dd = 0.0
    for t in sorted(trades, key=lambda x: x["out"]):
        equity *= 1.0 + t["size"] * t["net"]
        peak = max(peak, equity)
        max_dd = max(max_dd, 1.0 - equity/peak)
    pf = gains/losses if losses else float("inf")
    win_rate = 100 * sum(t["net"] > 0 for t in trades) / len(trades)
    avg = 100 * sum(weighted) / len(trades)
    reasons = {}
    for t in trades:
        reasons[t["reason"]] = reasons.get(t["reason"], 0) + 1
    print(f"{label}: trades={len(trades)} win={win_rate:.1f}% avg_contribution={avg:+.3f}% "
          f"PF_weighted={pf:.2f} account={100*(equity-1):+.2f}% maxDD={100*max_dd:.2f}% "
          + " ".join(f"{k}={v}" for k,v in sorted(reasons.items())), flush=True)


def run_ema_vwap(raw, tf):
    print(f"\\n========== EMA 9/21 + DAILY VWAP BTC SPOT: {tf}m ==========", flush=True)
    print("SETTINGS: EMA9 bullish cross above EMA21 on completed candle; close must be above UTC daily VWAP; "
          "entry next candle open; ATR14 stop=1.5x; targets=2R/2.5R; exit on bearish EMA cross; "
          "fees=0.10% and slippage=0.05% per side; Spot long-only; no live orders", flush=True)
    pair = raw.get("BTC")
    if not pair:
        print("EMA9/21+VWAP: BTC data unavailable", flush=True)
        return
    bars = pair[0] if tf == 5 else pair[1]
    for target_r in (2.0, 2.5):
        candidates = make_ema_vwap_trades("BTC", bars, target_r)
        train = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
        test = [t for t in candidates if t["in"] >= SPLIT]
        all_selected = ema_vwap_portfolio([dict(t) for t in candidates])
        train_selected = ema_vwap_portfolio([dict(t) for t in train])
        test_selected = ema_vwap_portfolio([dict(t) for t in test])
        tag = f"EMA9/21+VWAP target={target_r:.1f}R {tf}m"
        report_ema_vwap(tag+" ALL", all_selected)
        report_ema_vwap(tag+" TRAIN", train_selected)
        report_ema_vwap(tag+" TEST", test_selected)


# ───────────── EMA 9/21 + VWAP V2: filtered BTC Spot backtest ─────────────
EMA_VWAP_V2 = {
    "trend": 50, "slope_bars": 3, "atr_len": 14, "stop_atr": 1.5,
    "volume_len": 20, "volume_mult": 1.1, "max_vwap_atr": 1.0,
    "risk_fraction": 0.005, "max_open": 1,
}

def make_ema_vwap_v2_trades(coin, bars, target_r, use_volume, use_no_chase):
    fast, slow, atr, vwap = ema_vwap_series(bars)
    closes = [b[4] for b in bars]
    trend = _ema(closes, EMA_VWAP_V2["trend"])
    vol_avg = [None] * len(bars)
    length = EMA_VWAP_V2["volume_len"]
    for i in range(length, len(bars)):
        vol_avg[i] = sum(bars[k][5] for k in range(i-length, i)) / length

    trades, i = [], EMA_VWAP_V2["slope_bars"]
    while i < len(bars)-2:
        vals = (fast[i], fast[i-1], slow[i], slow[i-1], atr[i],
                vwap[i], trend[i], trend[i-EMA_VWAP_V2["slope_bars"]])
        if any(x is None for x in vals):
            i += 1
            continue
        cross_up = fast[i] > slow[i] and fast[i-1] <= slow[i-1]
        base_ok = cross_up and closes[i] > vwap[i]
        trend_ok = closes[i] > trend[i] and slow[i] > slow[i-EMA_VWAP_V2["slope_bars"]]
        volume_ok = (not use_volume or
                     (vol_avg[i] is not None and
                      bars[i][5] >= vol_avg[i] * EMA_VWAP_V2["volume_mult"]))
        distance_ok = (not use_no_chase or
                       closes[i] - vwap[i] <= atr[i] * EMA_VWAP_V2["max_vwap_atr"])
        if not (base_ok and trend_ok and volume_ok and distance_ok):
            i += 1
            continue

        entry_i = i+1
        entry = bars[entry_i][1]
        if entry <= 0 or bars[entry_i][0] < START:
            i += 1
            continue
        stop_distance = atr[i] * EMA_VWAP_V2["stop_atr"]
        stop = entry - stop_distance
        target = entry + target_r * stop_distance
        exit_i = exit_price = None
        reason = None
        for j in range(entry_i, len(bars)-1):
            if bars[j][3] <= stop:
                exit_i, exit_price, reason = j, min(bars[j][1], stop), "ATR_STOP"
                break
            if bars[j][2] >= target:
                exit_i, exit_price, reason = j, max(bars[j][1], target), "TARGET"
                break
            if (fast[j] is not None and fast[j-1] is not None and
                    slow[j] is not None and slow[j-1] is not None and
                    fast[j] < slow[j] and fast[j-1] >= slow[j-1]):
                exit_i, exit_price, reason = j+1, bars[j+1][1], "EMA_BEAR_CROSS"
                break
        if exit_i is None or exit_price is None or exit_price <= 0:
            i += 1
            continue
        buy_at = entry * (1+SLIP)
        sell_at = exit_price * (1-SLIP)
        net = sell_at/buy_at*(1-FEE)**2 - 1
        risk = max(stop_distance/entry + 2*(FEE+SLIP), 0.003)
        trades.append({
            "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
            "gross": exit_price/entry-1, "net": net, "risk": risk,
            "size": 0.0, "reason": reason, "rsi": 0,
        })
        i = exit_i
    return trades


def ema_vwap_v2_portfolio(candidates):
    selected, active = [], []
    for trade in sorted(candidates, key=lambda x: (x["in"], x["coin"], x["out"])):
        active = [x for x in active if x["out"] > trade["in"]]
        if len(active) >= EMA_VWAP_V2["max_open"] or any(x["coin"] == trade["coin"] for x in active):
            continue
        trade["size"] = min(EMA_VWAP_V2["risk_fraction"]/max(trade["risk"], 1e-9),
                            1.0/EMA_VWAP_V2["max_open"])
        selected.append(trade)
        active.append(trade)
    return selected


def run_ema_vwap_v2(raw, tf):
    print(f"\\n========== EMA 9/21 + VWAP V2 FILTERED BTC SPOT: {tf}m ==========", flush=True)
    print("V2 filters: close>EMA50, EMA21 rising over 3 bars; variants add volume>=SMA20*1.1 "
          "and/or limit close-VWAP distance to 1 ATR; next-bar-open; ATR14 stop=1.5x; "
          "targets=2R/2.5R; costs included; Spot long-only; no live orders", flush=True)
    pair = raw.get("BTC")
    if not pair:
        print("EMA9/21+VWAP V2: BTC data unavailable", flush=True)
        return
    bars = pair[0] if tf == 5 else pair[1]
    variants = (
        ("TREND", False, False),
        ("TREND_VOLUME", True, False),
        ("TREND_NO_CHASE", False, True),
        ("TREND_VOLUME_NO_CHASE", True, True),
    )
    for target_r in (2.0, 2.5):
        for name, use_volume, use_no_chase in variants:
            candidates = make_ema_vwap_v2_trades("BTC", bars, target_r, use_volume, use_no_chase)
            train = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
            test = [t for t in candidates if t["in"] >= SPLIT]
            all_selected = ema_vwap_v2_portfolio([dict(t) for t in candidates])
            train_selected = ema_vwap_v2_portfolio([dict(t) for t in train])
            test_selected = ema_vwap_v2_portfolio([dict(t) for t in test])
            tag = f"EMA9/21+VWAP V2 {name} target={target_r:.1f}R {tf}m"
            report_ema_vwap(tag+" ALL", all_selected)
            report_ema_vwap(tag+" TRAIN", train_selected)
            report_ema_vwap(tag+" TEST", test_selected)




# ───────────── Descending-channel breakout / ascending-channel breakdown ─────────────
CHANNEL_CFG = {
    "left": 3, "right": 3, "atr_len": 14, "emergency_stop_atr": 2.5,
    "risk_fraction": 0.005, "max_open": 1,
}

def _channel_line(points, x):
    if len(points) < 2:
        return None
    (x1, y1), (x2, y2) = points[-2], points[-1]
    if x2 <= x1:
        return None
    slope = (y2-y1)/(x2-x1)
    return y2 + slope*(x-x2), slope

def _parallel_enough(s1, s2):
    # Both boundaries must move in the same direction and have comparable slopes.
    scale = max(abs(s1), abs(s2), 1e-12)
    return s1*s2 > 0 and abs(s1-s2)/scale <= 1.25

def make_channel_breakout_trades(coin, bars, pivot_width):
    left = right = pivot_width
    atr = _atr_series(bars, CHANNEL_CFG["atr_len"])
    highs, lows, trades = [], [], []
    i = max(2*pivot_width+1, CHANNEL_CFG["atr_len"]+1)
    while i < len(bars)-2:
        center = i-right
        if center >= left and center+right < len(bars):
            h = bars[center][2]
            l = bars[center][3]
            if (not any(p[0] == center for p in highs) and
                    all(h > bars[k][2] for k in range(center-left, center+right+1) if k != center)):
                highs.append((center, h))
            if (not any(p[0] == center for p in lows) and
                    all(l < bars[k][3] for k in range(center-left, center+right+1) if k != center)):
                lows.append((center, l))

        upper = _channel_line(highs, i)
        lower = _channel_line(lows, i)
        prev_upper = _channel_line(highs, i-1)
        close = bars[i][4]
        prev_close = bars[i-1][4]
        entry_signal = False
        if upper and lower and prev_upper:
            u, us = upper
            d, ds = lower
            pu, _ = prev_upper
            descending = us < 0 and ds < 0 and _parallel_enough(us, ds) and u > d
            # Breakout must close beyond the upper regression boundary with a small ATR buffer.
            entry_signal = (descending and prev_close <= pu and
                            close > u + 0.05*(atr[i] or 0.0))

        if not trades or trades[-1].get("closed", True):
            if entry_signal and atr[i] and atr[i] > 0:
                entry_i = i+1
                entry = bars[entry_i][1]
                if entry > 0 and bars[entry_i][0] >= START:
                    stop_distance = CHANNEL_CFG["emergency_stop_atr"]*atr[i]
                    stop = entry-stop_distance
                    exit_i = exit_price = None
                    reason = None
                    # Build only from pivots confirmed by each current candle; no future pivots.
                    for j in range(entry_i, len(bars)-1):
                        c = j-right
                        if c >= left and c+right < len(bars):
                            ph, pl = bars[c][2], bars[c][3]
                            if (not any(p[0] == c for p in highs) and
                                    all(ph > bars[k][2] for k in range(c-left,c+right+1) if k != c)):
                                highs.append((c,ph))
                            if (not any(p[0] == c for p in lows) and
                                    all(pl < bars[k][3] for k in range(c-left,c+right+1) if k != c)):
                                lows.append((c,pl))
                        # Emergency capital-protection stop is evaluated before channel exit.
                        if bars[j][3] <= stop:
                            exit_i, exit_price, reason = j, min(bars[j][1], stop), "EMERGENCY_ATR_STOP"
                            break
                        low_line = _channel_line(lows, j)
                        prev_low_line = _channel_line(lows, j-1)
                        if low_line and prev_low_line:
                            lv, ls = low_line
                            plv, _ = prev_low_line
                            high_line = _channel_line(highs, j)
                            if high_line:
                                hv, hs = high_line
                                rising = ls > 0 and hs > 0 and _parallel_enough(ls,hs) and hv > lv
                                if rising and bars[j-1][4] >= plv and bars[j][4] < lv:
                                    exit_i, exit_price, reason = j+1, bars[j+1][1], "ASCENDING_CHANNEL_BREAK"
                                    break
                    if exit_i is not None and exit_price and exit_price > 0:
                        buy_at = entry*(1+SLIP)
                        sell_at = exit_price*(1-SLIP)
                        net = sell_at/buy_at*(1-FEE)**2-1
                        risk = max(stop_distance/entry+2*(FEE+SLIP),0.003)
                        trades.append({
                            "coin":coin,"in":bars[entry_i][0],"out":bars[exit_i][0],
                            "gross":exit_price/entry-1,"net":net,"risk":risk,
                            "size":0.0,"reason":reason,"rsi":0,
                        })
                        i = exit_i
                        continue
        i += 1
    return trades

def run_channel_breakout(raw, tf):
    print(f"\n========== DESCENDING CHANNEL BREAKOUT / ASCENDING CHANNEL EXIT BTC SPOT: {tf}m ==========",flush=True)
    print("Pivot-confirmed parallel channel boundaries; buy after close above descending resistance; exit after close below rising support; next-bar-open execution; emergency ATR stop=2.5x; costs included; long-only; no live orders",flush=True)
    pair = raw.get("BTC")
    if not pair:
        print("CHANNEL BREAKOUT: BTC data unavailable",flush=True)
        return
    bars = pair[0] if tf == 5 else pair[1]
    for width in (3,5):
        candidates = make_channel_breakout_trades("BTC",bars,width)
        train = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
        test = [t for t in candidates if t["in"] >= SPLIT]
        all_selected = ema_vwap_v2_portfolio([dict(t) for t in candidates])
        train_selected = ema_vwap_v2_portfolio([dict(t) for t in train])
        test_selected = ema_vwap_v2_portfolio([dict(t) for t in test])
        tag = f"ChannelBreakout pivot={width} {tf}m"
        report_ema_vwap(tag+" ALL",all_selected)
        report_ema_vwap(tag+" TRAIN",train_selected)
        report_ema_vwap(tag+" TEST",test_selected)


def run_backtest():
    print(f"STRATEGIES=AlgoAlpha Smart Money Breakout Channels + Scalp Pro (both Spot buy-only) | coins={len(COINS)} | evaluation={DAYS}d | warmup={WARMUP}d", flush=True)
    print(f"SETTINGS: Normalization Length={NORMALIZATION_LENGTH}, Box Detection Length={BOX_DETECTION_LENGTH}, Strong Closes Only={STRONG_CLOSES_ONLY}, Nested Channels={ALLOW_NESTED_CHANNELS}; buy on confirmed bullish channel breakout, exit on confirmed bearish channel breakout; next-candle open execution; fees={FEE*100:.2f}% and slippage={SLIP*100:.2f}% per side", flush=True)
    print(f"Downloading Bitget Spot candles for {len(COINS)} coins...", flush=True)
    with ThreadPoolExecutor(6) as pool:
        raw = dict(pool.map(fetch, COINS))
    if not raw.get("BTC"):
        raise SystemExit("No BTC data downloaded.")
    for coin, five in list(raw.items()):
        if five:
            raw[coin] = (five, resample(five, 15))
    for tf in (5, 15):
        print(f"\\n========== TEST MODE: {tf}m ==========", flush=True)
        candidates = []
        for coin, pair in raw.items():
            bars = pair[0] if tf == 5 else pair[1]
            if len(bars) < NORMALIZATION_LENGTH + BOX_DETECTION_LENGTH + 20:
                continue
            coin_trades = make_trades(coin, bars, tf)
            candidates.extend(coin_trades)
            print(f"{coin} {tf}m: {len(coin_trades)} completed buy/sell cycles", flush=True)
        # Keep portfolio selection independent in each evaluation segment.
        # Exclude training trades that remain open across the TRAIN/TEST boundary.
        selected_all = portfolio([dict(t) for t in candidates])
        train_candidates = [t for t in candidates if t["in"] < SPLIT and t["out"] < SPLIT]
        test_candidates = [t for t in candidates if t["in"] >= SPLIT]
        selected_train = portfolio([dict(t) for t in train_candidates])
        selected_test = portfolio([dict(t) for t in test_candidates])

        report(f"ALL ({DAYS}d)", selected_all)
        report(f"TRAIN ({TRAIN_DAYS}d, closed before split)", selected_train)
        report(f"TEST ({DAYS-TRAIN_DAYS}d, independent portfolio)", selected_test)
        run_scalp_pro(raw, tf)
        run_divergence_hunter(raw, tf)
        run_ichimoku(raw, tf)
        run_supertrend_vwap(raw, tf)
        run_ema_vwap(raw, tf)
        run_ema_vwap_v2(raw, tf)
        run_channel_breakout(raw, tf)
        by_coin = {}
        for t in selected_test:
            by_coin[t["coin"]] = by_coin.get(t["coin"], 0) + t["size"]*t["net"]
        if by_coin:
            print("TEST by coin: " + " ".join(
                f"{c}={100*v:+.2f}%" for c, v in sorted(by_coin.items(), key=lambda x: -x[1])), flush=True)
    print("\\n========== BACKTEST COMPLETE ==========", flush=True)
    print("All results are simulated; no live orders were sent.", flush=True)


_STATUS = {"state": "starting", "message": "Starting Smart Money Breakout Channels backtest", "error": None}
_STATUS_LOCK = threading.Lock()


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        with _STATUS_LOCK:
            payload = dict(_STATUS)
        body = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        return


def _run_background():
    with _STATUS_LOCK:
        _STATUS.update(state="running", message="Downloading data and running Smart Money Breakout Channels tests", error=None)
    try:
        run_backtest()
        with _STATUS_LOCK:
            _STATUS.update(state="completed", message="Backtest finished; see Runtime Logs", error=None)
    except BaseException as exc:
        with _STATUS_LOCK:
            _STATUS.update(state="failed", message="Backtest failed", error=str(exc))
        print(f"BACKTEST FAILED: {exc!r}", flush=True)
        raise


def main():
    port = int(os.environ.get("PORT", "8080"))
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    server.daemon_threads = True
    print(f"Health server listening on 0.0.0.0:{port}", flush=True)
    worker = threading.Thread(target=_run_background, name="backtest-worker", daemon=False)
    worker.start()
    server.serve_forever()


if __name__ == "__main__":
    main()
