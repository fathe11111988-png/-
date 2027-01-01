"""Bitget Spot backtest: AlgoAlpha Smart Money Breakout Channels, buy-only.
No live orders, no leverage, no short selling, no API keys required.
"""
import json, math, os, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from concurrent.futures import ThreadPoolExecutor

COINS = ("BTC ETH SOL XRP ADA TIA WLD NEAR STX ENA ICP APT FET HYPE LINK AVAX "
         "SUI HBAR ARB QNT TAO INJ ZRO ALGO LIT").split()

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


def run_backtest():
    print(f"STRATEGY=AlgoAlpha Smart Money Breakout Channels Buy-Only | coins={len(COINS)} | evaluation={DAYS}d | warmup={WARMUP}d", flush=True)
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
