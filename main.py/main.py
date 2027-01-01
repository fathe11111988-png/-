"""Bitget Spot backtest: Trend Pullback strategy.
No live orders, no leverage, no short selling, no API keys required.
Tests 5m entries with a confirmed 15m trend, plus standalone 15m entries.
"""
import json, math, os, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from concurrent.futures import ThreadPoolExecutor

COINS = ("BTC ETH SOL XRP ADA TIA WLD NEAR STX ENA ICP APT FET HYPE LINK AVAX "
         "SUI HBAR ARB QNT TAO INJ ZRO ALGO LIT").split()

DAYS, WARMUP = 10, 2
FEE, SLIP = 0.001, 0.0005             # each side: 0.10% fee + 0.05% slippage
REWARD_RISKS = (1.0, 1.2, 1.5)
MAX_HOLD, MAX_OPEN, RISK = 24, 3, 0.01
PULLBACK_ATR, STOP_BUFFER_ATR = 0.15, 0.10
MIN_RSI, RSI_RISING = 45.0, True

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
            req = urllib.request.Request(url, headers={"User-Agent": "spot-trend-pullback-backtest"})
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
    seconds, out = minutes * 60, []
    for ts, o, h, l, c, v in bars:
        key = ts - ts % seconds
        if out and out[-1][0] == key:
            b = out[-1]
            b[2], b[3], b[4], b[5] = max(b[2], h), min(b[3], l), c, b[5] + v
        else:
            out.append([key, o, h, l, c, v])
    # Drop a potentially incomplete final aggregate candle.
    if out and out[-1][0] + seconds > NOW:
        out.pop()
    return out


def true_ranges(bars):
    out = []
    for i, b in enumerate(bars):
        prev = bars[i-1][4] if i else b[4]
        out.append(max(b[2]-b[3], abs(b[2]-prev), abs(b[3]-prev)))
    return out


def supertrend(bars, period=10, multiplier=3.0, change_atr=True):
    """Pine Script v4 Supertrend port; default ATR is Wilder's RMA."""
    n = len(bars)
    tr = true_ranges(bars)
    atr = [None] * n
    if change_atr:
        if n >= period:
            atr[period-1] = sum(tr[:period]) / period
            for i in range(period, n):
                atr[i] = (atr[i-1] * (period-1) + tr[i]) / period
    else:
        for i in range(period-1, n):
            atr[i] = sum(tr[i-period+1:i+1]) / period
    upper, lower, direction = [None]*n, [None]*n, [1]*n
    for i, b in enumerate(bars):
        if atr[i] is None:
            continue
        src = (b[2] + b[3]) / 2.0
        raw_up, raw_dn = src-multiplier*atr[i], src+multiplier*atr[i]
        prev_up = upper[i-1] if i and upper[i-1] is not None else raw_up
        prev_dn = lower[i-1] if i and lower[i-1] is not None else raw_dn
        upper[i] = max(raw_up, prev_up) if i and bars[i-1][4] > prev_up else raw_up
        lower[i] = min(raw_dn, prev_dn) if i and bars[i-1][4] < prev_dn else raw_dn
        prev_dir = direction[i-1] if i else 1
        if prev_dir == -1 and b[4] > prev_dn:
            direction[i] = 1
        elif prev_dir == 1 and b[4] < prev_up:
            direction[i] = -1
        else:
            direction[i] = prev_dir
    return direction, upper, lower


def make_trades(coin, bars, tf, period=10, multiplier=3.0):
    direction, upper, lower = supertrend(bars, period, multiplier, True)
    trades = []
    i = max(period, 1)
    while i < len(bars)-2:
        if direction[i] == 1 and direction[i-1] == -1:
            entry_i = i + 1
            if bars[entry_i][0] < START:
                i += 1
                continue
            entry = bars[entry_i][1]
            stop_line = upper[i]
            if stop_line is None or stop_line >= entry:
                i += 1
                continue
            exit_i = None
            for j in range(entry_i, len(bars)-1):
                if direction[j] == -1 and direction[j-1] == 1:
                    exit_i = j + 1
                    break
            if exit_i is None:
                i += 1
                continue
            exit_price = bars[exit_i][1]
            if exit_price <= 0:
                i += 1
                continue
            buy_at, sell_at = entry*(1+SLIP), exit_price*(1-SLIP)
            net = sell_at/buy_at*(1-FEE)**2 - 1
            trades.append({
                "coin": coin, "in": bars[entry_i][0], "out": bars[exit_i][0],
                "gross": exit_price/entry-1, "net": net,
                "risk": (entry-stop_line)/entry + 2*(FEE+SLIP),
                "rr": 0, "reason": "SUPERTREND_EXIT", "rsi": 0
            })
            i = exit_i
        else:
            i += 1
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
    print(f"STRATEGY=Supertrend Buy-Only | coins={len(COINS)} | evaluation={DAYS}d | warmup={WARMUP}d", flush=True)
    print(f"SETTINGS: Pine v4 ATR Period={SUPERTREND_PERIOD}, Multiplier={SUPERTREND_MULTIPLIER}, Change ATR=true (Wilder RMA); buy on confirmed flip up, exit on confirmed flip down; next-candle open execution; fees={FEE*100:.2f}% and slippage={SLIP*100:.2f}% per side", flush=True)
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
            if len(bars) < SUPERTREND_PERIOD + 5:
                continue
            coin_trades = make_trades(coin, bars, tf, SUPERTREND_PERIOD, SUPERTREND_MULTIPLIER)
            candidates.extend(coin_trades)
            print(f"{coin} {tf}m: {len(coin_trades)} completed buy/sell cycles", flush=True)
        selected = portfolio(candidates)
        report(f"ALL ({DAYS}d)", selected)
        report(f"TRAIN ({TRAIN_DAYS}d)", [t for t in selected if t["in"] < SPLIT])
        report(f"TEST ({DAYS-TRAIN_DAYS}d)", [t for t in selected if t["in"] >= SPLIT])
        by_coin = {}
        for t in selected:
            if t["in"] >= SPLIT:
                by_coin[t["coin"]] = by_coin.get(t["coin"], 0) + t["size"]*t["net"]
        if by_coin:
            print("TEST by coin: " + " ".join(
                f"{c}={100*v:+.2f}%" for c, v in sorted(by_coin.items(), key=lambda x: -x[1])), flush=True)
    print("\\n========== BACKTEST COMPLETE ==========", flush=True)
    print("All results are simulated; no live orders were sent.", flush=True)


_STATUS = {"state": "starting", "message": "Starting Supertrend backtest", "error": None}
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
        _STATUS.update(state="running", message="Downloading data and running Supertrend tests", error=None)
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
