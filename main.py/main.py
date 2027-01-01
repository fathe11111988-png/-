"""Bitget Spot backtest: Trend Pullback strategy.
No live orders, no leverage, no short selling, no API keys required.
Tests 5m entries with a confirmed 15m trend, plus standalone 15m entries.
"""
import json, math, os, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from concurrent.futures import ThreadPoolExecutor

COINS = ("BTC ETH SOL XRP ADA TIA WLD NEAR STX ENA ICP APT FET HYPE LINK AVAX "
         "SUI HBAR ARB QNT TAO INJ ZRO ALGO LIT").split()

DAYS, WARMUP = 90, 30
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


def ema(values, period):
    out, alpha, value = [None] * len(values), 2.0 / (period + 1), None
    for i, x in enumerate(values):
        value = x if value is None else value + alpha * (x - value)
        out[i] = value
    return out


def indicators(bars):
    n = len(bars)
    closes = [b[4] for b in bars]
    e20, e50 = ema(closes, 20), ema(closes, 50)
    atr, rsi = [None] * n, [None] * n
    gains, losses, tr_values = [], [], []
    avg_gain = avg_loss = None
    for i, b in enumerate(bars):
        _, o, h, l, c, v = b
        prev = bars[i-1][4] if i else c
        tr_values.append(max(h-l, abs(h-prev), abs(l-prev)))
        if i == 0:
            atr[i] = tr_values[i]
        elif i < 14:
            atr[i] = sum(tr_values) / len(tr_values)
        else:
            atr[i] = (atr[i-1] * 13 + tr_values[i]) / 14
        change = c - prev
        gains.append(max(change, 0.0))
        losses.append(max(-change, 0.0))
        if i == 14:
            avg_gain, avg_loss = sum(gains[1:15])/14, sum(losses[1:15])/14
        elif i > 14:
            avg_gain = (avg_gain * 13 + gains[i]) / 14
            avg_loss = (avg_loss * 13 + losses[i]) / 14
        if i >= 14:
            rsi[i] = 100.0 if avg_loss == 0 else 100 - 100/(1 + avg_gain/avg_loss)
    return {"ema20": e20, "ema50": e50, "atr": atr, "rsi": rsi}


def trend_is_up(bars, ind, i):
    return (i >= 50 and bars[i][4] > ind["ema50"][i]
            and ind["ema20"][i] > ind["ema50"][i])


def entry_signal(bars, ind, i, trend_ok):
    """Signal is evaluated only after candle i has closed."""
    if not trend_ok or i < 50:
        return None
    b = bars[i]
    prev = bars[i-1]
    atr = ind["atr"][i]
    rsi, prev_rsi = ind["rsi"][i], ind["rsi"][i-1]
    e20, prev_e20 = ind["ema20"][i], ind["ema20"][i-1]
    if not atr or not rsi or prev_rsi is None:
        return None
    # Pullback near EMA20, then a bullish close back above it.
    near_ema = b[3] <= e20 + PULLBACK_ATR * atr
    reclaim = b[4] > e20 and b[4] > b[1]
    recent_pullback = prev[4] <= prev_e20 + 0.35 * ind["atr"][i-1]
    momentum = rsi > MIN_RSI and (not RSI_RISING or rsi > prev_rsi)
    if not (near_ema and reclaim and recent_pullback and momentum):
        return None
    # Stop below the lowest low in the preceding six closed bars, including signal bar.
    swing_low = min(x[3] for x in bars[i-5:i+1])
    stop = swing_low - STOP_BUFFER_ATR * atr
    entry = b[4]
    if stop <= 0 or stop >= entry:
        return None
    return {"entry": entry, "stop": stop, "rsi": rsi, "atr": atr}


def make_trades(coin, bars, tf, trend_bars, trend_ind, rr):
    ind = indicators(bars)
    trades = []
    trend_index = {b[0]: i for i, b in enumerate(trend_bars)}
    for i in range(51, len(bars)-1):
        close_time = bars[i][0] + tf*60
        if close_time < START:
            continue
        if tf == 5:
            # Use only the latest 15m candle that had fully closed at signal time.
            trend_start = ((close_time - 900) // 900) * 900
            ti = trend_index.get(trend_start)
            trend_ok = ti is not None and trend_is_up(trend_bars, trend_ind, ti)
        else:
            trend_ok = trend_is_up(bars, ind, i)
        sig = entry_signal(bars, ind, i, trend_ok)
        if not sig:
            continue
        entry, stop = sig["entry"], sig["stop"]
        unit_risk = entry - stop
        target = entry + unit_risk * rr
        exit_price, exit_index, reason = None, None, None
        last_j = min(i + MAX_HOLD, len(bars)-1)
        for j in range(i+1, last_j+1):
            # Conservative ordering: if stop and target touch in one candle, count stop.
            if bars[j][3] <= stop:
                exit_price, exit_index, reason = min(bars[j][1], stop), j, "STOP"
                break
            if bars[j][2] >= target:
                exit_price, exit_index, reason = target, j, "TARGET"
                break
            if j == i + MAX_HOLD:
                exit_price, exit_index, reason = bars[j][4], j, "TIME"
                break
        if exit_price is None:
            continue
        buy_at, sell_at = entry*(1+SLIP), exit_price*(1-SLIP)
        net = sell_at/buy_at*(1-FEE)**2 - 1
        trades.append({
            "coin": coin, "in": close_time, "out": bars[exit_index][0]+tf*60,
            "gross": exit_price/entry-1, "net": net,
            "risk": unit_risk/entry + 2*(FEE+SLIP),
            "rr": rr, "reason": reason, "rsi": sig["rsi"]
        })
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
    print(f"STRATEGY=Trend Pullback | coins={len(COINS)} | evaluation={DAYS}d | warmup={WARMUP}d")
    print(f"SETTINGS: EMA20/EMA50 trend; pullback to EMA20 within {PULLBACK_ATR} ATR; "
          f"RSI14>{MIN_RSI} rising; stop=6-bar low - {STOP_BUFFER_ATR} ATR; "
          f"fees={FEE*100:.2f}% and slippage={SLIP*100:.2f}% per side")
    print(f"Downloading Bitget Spot candles for {len(COINS)} coins...", flush=True)
    with ThreadPoolExecutor(6) as pool:
        raw = dict(pool.map(fetch, COINS))
    if not raw.get("BTC"):
        raise SystemExit("No BTC data downloaded.")
    results = {}
    for coin, five in raw.items():
        if not five:
            continue
        fifteen = resample(five, 15)
        raw[coin] = (five, fifteen)
    for tf in (5, 15):
        print(f"\n========== TEST MODE: {tf}m ==========", flush=True)
        for rr in REWARD_RISKS:
            candidates = []
            for coin, pair in raw.items():
                five, fifteen = pair
                bars = five if tf == 5 else fifteen
                if len(bars) < 100:
                    continue
                trend_bars = fifteen
                trend_ind = indicators(trend_bars)
                candidates.extend(make_trades(coin, bars, tf, trend_bars, trend_ind, rr))
            selected = portfolio(candidates)
            results[(tf, rr)] = selected
            print(f"\n--- {tf}m | target={rr:.1f}R ---", flush=True)
            report(f"ALL ({DAYS}d)", selected)
            report(f"TRAIN ({TRAIN_DAYS}d)", [t for t in selected if t["in"] < SPLIT])
            report(f"TEST ({DAYS-TRAIN_DAYS}d)", [t for t in selected if t["in"] >= SPLIT])
            by_coin = {}
            for t in selected:
                if t["in"] >= SPLIT:
                    by_coin[t["coin"]] = by_coin.get(t["coin"], 0) + t["size"]*t["net"]
            if by_coin:
                print("TEST by coin: " + " ".join(
                    f"{c}={100*v:+.2f}%" for c, v in sorted(by_coin.items(), key=lambda x: -x[1])))
    print("\n========== BACKTEST COMPLETE ==========", flush=True)
    print("All results are simulated; no live orders were sent.", flush=True)


_STATUS = {"state": "starting", "message": "Starting Trend Pullback backtest", "error": None}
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
        _STATUS.update(state="running", message="Downloading data and running Trend Pullback tests", error=None)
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
