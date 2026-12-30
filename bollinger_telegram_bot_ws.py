#!/usr/bin/env python3
"""
BB + EMA touch alert bot (v3) - supports several strategies at once

Every strategy has: a Bollinger band on its own timeframe + one or more EMAs
(each EMA can be on its own timeframe).
  BUY : price is above ALL of the strategy's EMAs and touches the lower Bollinger band
  SELL: price is below ALL of the strategy's EMAs and touches the upper Bollinger band

Fast:  live trade ticks over WebSocket, indicators are updated on every tick.
Alive: every network call is wrapped, history is retried, and if Binance blocks this
       server (HTTP 418/451) the bot switches to OKX data automatically.
"""
import os
import json
import math
import time
import logging
import threading
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests
import websocket  # pip package: websocket-client

# =====================================================================
# SETTINGS - change only this block
# Allowed timeframes: "5m", "15m", "30m", "1h"
# =====================================================================
STRATEGIES = [
    {
        "name": "5m",
        "symbols": ["BTCUSDT", "SOLUSDT", "LTCUSDT"],   # remove "SOLUSDT" here if you do not want 5m SOL alerts
        "tf": "5m",                                     # timeframe of the Bollinger band
        "bb_len": 29,
        "bb_std": 2.0,
        "emas": [("5m", 153), ("15m", 135)],            # (timeframe, length) - price must be on the right side of ALL
    },
    {
        "name": "30m",
        "symbols": ["SOLUSDT"],
        "tf": "30m",
        "bb_len": 16,
        "bb_std": 2.0,
        "emas": [("30m", 50)],
    },
]
SOURCES = ["binance", "okx"]    # tried in this order, switches automatically on problems
LOCAL_UTC_OFFSET_HOURS = 5.5    # only for the time shown inside alert messages
# =====================================================================

STALE_FEED_SECONDS = 30          # no ticks for this long -> reconnect
TF_MS = {"5m": 5 * 60000, "15m": 15 * 60000, "30m": 30 * 60000, "1h": 60 * 60000}
OKX_BAR = {"5m": "5m", "15m": "15m", "30m": "30m", "1h": "1H"}
DEFAULT_HISTORY = {"5m": 1000, "15m": 600, "30m": 400, "1h": 300}


def env(*names):
    for n in names:
        v = os.environ.get(n)
        if v:
            return v.strip()
    return ""


TELEGRAM_BOT_TOKEN = env("TELEGRAM_BOT_TOKEN", "TELEGRAM_TOKEN", "BOT_TOKEN")
TELEGRAM_CHAT_ID = env("TELEGRAM_CHAT_ID", "CHAT_ID")
NTFY_TOPIC = env("NTFY_TOPIC", "NTFY_CHANNEL")
PORT = int(os.environ.get("PORT", "10000"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bbbot")

lock = threading.RLock()
STATE = {"start": time.time(), "last_tick": 0.0, "src": None}

# ---------------------------------------------------------------------
# work out what data every symbol needs, from the STRATEGIES settings
# ---------------------------------------------------------------------
SYMBOLS = []
REQ = {}                       # symbol -> timeframe -> {"emas": set of lengths, "tail": closes needed for BB}
HIST = dict(DEFAULT_HISTORY)   # candles to load per timeframe


def _derive():
    for strat in STRATEGIES:
        for tf in [strat["tf"]] + [t for t, _ in strat["emas"]]:
            if tf not in TF_MS:
                raise ValueError("Unsupported timeframe %r (use: %s)" % (tf, ", ".join(TF_MS)))
        for sym in strat["symbols"]:
            if sym not in SYMBOLS:
                SYMBOLS.append(sym)
            r = REQ.setdefault(sym, {})
            t = r.setdefault(strat["tf"], {"emas": set(), "tail": 0})
            t["tail"] = max(t["tail"], strat["bb_len"] - 1)
            for tf, length in strat["emas"]:
                if 3 * length > 1000:
                    raise ValueError("EMA %d is too long for the 1000-candle history limit (max 333)" % length)
                r.setdefault(tf, {"emas": set(), "tail": 0})["emas"].add(length)
                HIST[tf] = min(1000, max(HIST[tf], 4 * length))


_derive()


# ---------------------------------------------------------------------
# per-symbol state
# ---------------------------------------------------------------------
class TFState:
    def __init__(self):
        self.closed = {}     # bucket id -> close (closed candles)
        self.b = None        # bucket id of the candle currently forming
        self.last_k = None   # bucket id of the last closed candle we hold
        self.emas = {}       # length -> EMA value after the last CLOSED candle
        self.tail = []       # last closed closes (for the Bollinger band)


class SymState:
    def __init__(self, sym):
        self.tf = {tf: TFState() for tf in REQ[sym]}
        self.ready = False
        self.last_price = None
        self.last_tick = 0.0
        self.alerted = {}        # (strategy name, side) -> bucket where we already alerted
        self.dirty = set()       # timeframes that need a REST refresh of recent candles
        self.next_refresh = 0.0
        self.refresh_fails = 0


states = {s: SymState(s) for s in SYMBOLS}


def ema_last(values, length):
    a = 2.0 / (length + 1)
    e = values[0]
    for v in values[1:]:
        e = a * v + (1 - a) * e
    return e


def recompute(sym, tfk):
    t = states[sym].tf[tfk]
    need = REQ[sym][tfk]
    keep = HIST[tfk]
    if len(t.closed) > keep + 50:
        for k in sorted(t.closed)[:-keep]:
            del t.closed[k]
    keys = sorted(t.closed)
    vals = [t.closed[k] for k in keys]
    t.emas = {length: ema_last(vals, length) for length in need["emas"]}
    t.tail = vals[-need["tail"]:] if need["tail"] > 0 else []
    t.last_k = keys[-1]


# ---------------------------------------------------------------------
# REST history (only used at start and to correct candle closes)
# ---------------------------------------------------------------------
BINANCE_REST = ["https://api.binance.com", "https://data-api.binance.vision"]


def http_get(url, params, timeout=10):
    r = requests.get(url, params=params, timeout=timeout,
                     headers={"User-Agent": "bb-alert-bot/3.0"})
    r.raise_for_status()
    return r.json()


def okx_inst(sym):
    return sym[:-4] + "-" + sym[-4:]      # BTCUSDT -> BTC-USDT


def fetch_closed(src, sym, tf, limit):
    """Return {bucket_id: close} for CLOSED candles only."""
    tf_ms = TF_MS[tf]
    now_ms = int(time.time() * 1000)
    out = {}
    if src == "binance":
        last_err = None
        for base in BINANCE_REST:
            try:
                rows = http_get(base + "/api/v3/klines",
                                {"symbol": sym, "interval": tf, "limit": min(limit, 1000)})
                for r in rows:
                    if int(r[6]) < now_ms:                 # close time already passed
                        out[int(r[0]) // tf_ms] = float(r[4])
                return out
            except Exception as e:
                last_err = e
        raise last_err
    if src == "okx":
        after = None
        got = 0
        while got < limit + 1:
            n = min(300, limit + 1 - got)
            params = {"instId": okx_inst(sym), "bar": OKX_BAR[tf], "limit": n}
            if after:
                params["after"] = after
            js = http_get("https://www.okx.com/api/v5/market/candles", params)
            if js.get("code") != "0":
                raise RuntimeError("OKX error %s" % js.get("code"))
            data = js["data"]
            for r in data:
                if r[8] == "1":                            # confirmed candle
                    out[int(r[0]) // tf_ms] = float(r[4])
            got += len(data)
            if len(data) < n:
                break
            after = data[-1][0]
            time.sleep(0.15)
        return out
    raise ValueError("unknown source " + src)


def load_history(src):
    new = {}
    for sym in SYMBOLS:
        new[sym] = {}
        for tfk, need in REQ[sym].items():
            c = fetch_closed(src, sym, tfk, HIST[tfk])
            min_needed = max([3 * length for length in need["emas"]] + [need["tail"] + 1])
            if len(c) < min_needed:
                raise RuntimeError("not enough history for %s %s (%d candles, need %d)"
                                   % (sym, tfk, len(c), min_needed))
            new[sym][tfk] = c
    with lock:
        for sym, per_tf in new.items():
            st = states[sym]
            for tfk, c in per_tf.items():
                t = st.tf[tfk]
                t.closed = c
                t.b = None
                recompute(sym, tfk)
            st.last_price = None
            st.alerted = {}
            st.dirty = set()
            st.refresh_fails = 0
            st.ready = True
    log.info("History loaded from %s for %s", src, ", ".join(SYMBOLS))


def refresher():
    """Corrects recent candle closes from REST shortly after each candle closes."""
    while True:
        time.sleep(1)
        src = STATE["src"]
        if not src:
            continue
        for sym in SYMBOLS:
            st = states[sym]
            with lock:
                due = st.ready and st.dirty and time.time() >= st.next_refresh
                tfs = list(st.dirty) if due else []
            if not tfs:
                continue
            try:
                got = {tfk: fetch_closed(src, sym, tfk, 6) for tfk in tfs}
                with lock:
                    for tfk, n in got.items():
                        st.tf[tfk].closed.update(n)
                        recompute(sym, tfk)
                        st.dirty.discard(tfk)
                    st.refresh_fails = 0
            except Exception as e:
                with lock:
                    st.refresh_fails += 1
                    st.next_refresh = time.time() + min(120, 5 * 2 ** min(st.refresh_fails, 5))
                log.warning("Candle refresh failed for %s (%s)", sym, type(e).__name__)


# ---------------------------------------------------------------------
# notifications
# ---------------------------------------------------------------------
def send_telegram(text):
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return
    for attempt in range(3):
        try:
            r = requests.post(
                "https://api.telegram.org/bot%s/sendMessage" % TELEGRAM_BOT_TOKEN,
                json={"chat_id": TELEGRAM_CHAT_ID, "text": text}, timeout=8)
            if r.ok:
                return
            log.warning("Telegram HTTP %s: %s", r.status_code, r.text[:150])
        except Exception as e:
            log.warning("Telegram send error: %s", type(e).__name__)   # no URL: it holds the token
        time.sleep(1 + attempt)


def send_ntfy(title, text, tags="bell", priority="high"):
    if not NTFY_TOPIC:
        return
    for attempt in range(3):
        try:
            r = requests.post("https://ntfy.sh/" + NTFY_TOPIC, data=text.encode("utf-8"),
                              headers={"Title": title, "Priority": priority, "Tags": tags}, timeout=8)
            if r.ok:
                return
            log.warning("ntfy HTTP %s", r.status_code)
        except Exception as e:
            log.warning("ntfy send error: %s", type(e).__name__)
        time.sleep(1 + attempt)


def notify_system(text):
    threading.Thread(target=send_telegram, args=(text,), daemon=True).start()
    threading.Thread(target=send_ntfy, args=("Alert bot", text, "gear", "default"), daemon=True).start()


def fmt(p):
    return "{:,.2f}".format(p) if p >= 1000 else "{:,.3f}".format(p)


def send_alert(a):
    now = datetime.now(timezone(timedelta(hours=LOCAL_UTC_OFFSET_HOURS))).strftime("%d %b %H:%M:%S")
    buy = a["side"] == "BUY"
    ema_txt = " and ".join("EMA%d %s (%s)" % (length, tf, fmt(v)) for tf, length, v in a["emas"])
    text = "%s %s %s (%s)\nPrice %s touched %s BB (%s)\n%s %s\n%s" % (
        "\U0001F7E2" if buy else "\U0001F534", a["side"], a["sym"], a["tf"],
        fmt(a["price"]), "lower" if buy else "upper", fmt(a["band"]),
        "Above" if buy else "Below", ema_txt, now)
    log.info("ALERT %s %s %s @ %s", a["side"], a["sym"], a["tf"], fmt(a["price"]))
    threading.Thread(target=send_telegram, args=(text,), daemon=True).start()
    threading.Thread(target=send_ntfy,
                     args=("%s %s %s" % (a["side"], a["sym"], a["tf"]), text,
                           "green_circle" if buy else "red_circle", "urgent"),
                     daemon=True).start()


# ---------------------------------------------------------------------
# signal logic - runs on every live tick
# ---------------------------------------------------------------------
def evaluate(sym, st, price, strat):
    tfk = strat["tf"]
    used = {tfk} | {tf for tf, _ in strat["emas"]}

    # safety: only signal when our closed-candle data is current for every timeframe used
    ok = True
    for x in used:
        t = st.tf[x]
        if t.b is None or t.last_k != t.b - 1:
            ok = False
            if x not in st.dirty:
                if not st.dirty:
                    st.next_refresh = time.time() + 5
                st.dirty.add(x)
    if not ok:
        return None

    n = strat["bb_len"]
    tail = st.tf[tfk].tail[-(n - 1):] if n > 1 else []
    if len(tail) != n - 1:
        return None

    live = []
    for etf, length in strat["emas"]:
        a = 2.0 / (length + 1)
        live.append((etf, length, a * price + (1 - a) * st.tf[etf].emas[length]))   # EMA incl. live price

    w = tail + [price]                               # BB including the live price (same as the chart)
    mean = sum(w) / len(w)
    sd = math.sqrt(sum((x - mean) ** 2 for x in w) / len(w))
    upper = mean + strat["bb_std"] * sd
    lower = mean - strat["bb_std"] * sd

    side = None
    if price <= lower and all(price > v for _, _, v in live):
        side = "BUY"
    elif price >= upper and all(price < v for _, _, v in live):
        side = "SELL"
    if side is None:
        return None

    key = (strat["name"], side)
    bucket = st.tf[tfk].b
    if st.alerted.get(key) == bucket:                # one alert per side per candle
        return None
    st.alerted[key] = bucket
    return {"side": side, "sym": sym, "tf": tfk, "price": price,
            "band": lower if side == "BUY" else upper, "emas": live}


def on_tick(sym, price, ts_ms):
    st = states.get(sym)
    if st is None:
        return
    alerts = []
    with lock:
        now = time.time()
        st.last_tick = now
        STATE["last_tick"] = now
        if not st.ready:
            return
        changed = []
        for tfk, t in st.tf.items():
            b = ts_ms // TF_MS[tfk]
            if t.b is None:
                t.b = b
                continue
            if b < t.b:
                return                                # late tick from an old candle
            if b > t.b:
                if t.b not in t.closed and st.last_price is not None:
                    t.closed[t.b] = st.last_price      # stopgap close, REST corrects it
                t.b = b
                changed.append(tfk)
        for tfk in changed:
            recompute(sym, tfk)
            st.dirty.add(tfk)
        if changed:
            st.next_refresh = now + 3
        st.last_price = price
        for strat in STRATEGIES:
            if sym in strat["symbols"]:
                a = evaluate(sym, st, price, strat)
                if a:
                    alerts.append(a)
    for a in alerts:
        send_alert(a)


# ---------------------------------------------------------------------
# live feed
# ---------------------------------------------------------------------
def parse_ticks(src, msg):
    if msg == "pong":
        return []
    d = json.loads(msg)
    out = []
    if src == "binance":
        x = d.get("data", d)
        if x.get("e") == "aggTrade":
            out.append((x["s"], float(x["p"]), int(x["T"])))
    else:
        if d.get("arg", {}).get("channel") == "tickers":
            for row in d.get("data", []):
                out.append((row["instId"].replace("-", ""), float(row["last"]), int(row["ts"])))
    return out


def run_feed(src):
    if src == "binance":
        streams = "/".join("%s@aggTrade" % s.lower() for s in SYMBOLS)
        urls = ["wss://stream.binance.com:9443/stream?streams=" + streams,
                "wss://stream.binance.com:443/stream?streams=" + streams,
                "wss://data-stream.binance.vision/stream?streams=" + streams]
    else:
        urls = ["wss://ws.okx.com:8443/ws/v5/public"]

    for url in urls:
        flag = {"stop": False, "last": time.time(), "ticks": 0}
        connected_at = time.time()

        def on_open(ws):
            log.info("WebSocket connected (%s)", src)
            if src == "okx":
                ws.send(json.dumps({"op": "subscribe", "args": [
                    {"channel": "tickers", "instId": okx_inst(s)} for s in SYMBOLS]}))

                def pinger():
                    while not flag["stop"]:
                        time.sleep(20)
                        try:
                            ws.send("ping")
                        except Exception:
                            break
                threading.Thread(target=pinger, daemon=True).start()

        def on_message(ws, msg):
            try:
                for sym, price, ts in parse_ticks(src, msg):
                    flag["last"] = time.time()
                    flag["ticks"] += 1
                    on_tick(sym, price, ts)
            except Exception as e:
                log.warning("Tick handling error: %s", type(e).__name__)

        def on_error(ws, err):
            log.warning("WebSocket error: %s", type(err).__name__)

        def watchdog(ws):
            while not flag["stop"]:
                time.sleep(5)
                if time.time() - flag["last"] > STALE_FEED_SECONDS:
                    log.warning("No ticks for %ss - reconnecting", STALE_FEED_SECONDS)
                    try:
                        ws.close()
                    except Exception:
                        pass
                    return

        ws = websocket.WebSocketApp(url, on_open=on_open, on_message=on_message, on_error=on_error)
        threading.Thread(target=watchdog, args=(ws,), daemon=True).start()
        try:
            ws.run_forever(ping_interval=20, ping_timeout=10)
        finally:
            flag["stop"] = True
        if flag["ticks"] > 0 and time.time() - connected_at > 60:
            return                                    # was healthy for a while, caller reconnects
    raise RuntimeError("could not keep a WebSocket connection")


# ---------------------------------------------------------------------
# health endpoint (Render + UptimeRobot)
# ---------------------------------------------------------------------
def health_info():
    now = time.time()
    with lock:
        syms = {s: {"ready": states[s].ready,
                    "secs_since_tick": round(now - states[s].last_tick, 1) if states[s].last_tick else None}
                for s in SYMBOLS}
    stale = now - STATE["last_tick"] if STATE["last_tick"] else None
    ok = (stale is not None and stale < 90) or (now - STATE["start"] < 300)
    return ok, json.dumps({"ok": ok, "source": STATE["src"], "symbols": syms})


class Handler(BaseHTTPRequestHandler):
    def _reply(self, head_only):
        ok, body = health_info()
        data = body.encode()
        self.send_response(200 if ok else 503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head_only:
            self.wfile.write(data)

    def do_GET(self):
        self._reply(False)

    def do_HEAD(self):
        self._reply(True)

    def log_message(self, *args):
        pass


def serve_health():
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    log.info("[HealthCheck] Listening on port %s", PORT)
    srv.serve_forever()


# ---------------------------------------------------------------------
# main loop - never exits
# ---------------------------------------------------------------------
def describe():
    lines = []
    for s in STRATEGIES:
        lines.append("%s: %s | BB(%s,%s) on %s | %s" % (
            s["name"], ",".join(s["symbols"]), s["bb_len"], s["bb_std"], s["tf"],
            " + ".join("EMA%d %s" % (length, tf) for tf, length in s["emas"])))
    return "\n".join(lines)


def main():
    log.info("Starting with strategies:\n%s", describe())
    threading.Thread(target=serve_health, daemon=True).start()
    threading.Thread(target=refresher, daemon=True).start()

    idx = 0
    fails = 0
    loaded_src = None
    loaded_at = 0.0
    announced = None
    while True:
        src = SOURCES[idx % len(SOURCES)]
        started = time.time()
        try:
            if src != loaded_src or time.time() - loaded_at > 600:
                log.info("Loading history from %s ...", src)
                load_history(src)
                loaded_src, loaded_at = src, time.time()
                STATE["src"] = src
            if announced != src:
                notify_system("Alert bot online. Data source: %s\n%s" % (src, describe()))
                announced = src
            run_feed(src)
        except Exception as e:
            log.warning("Problem with source %s: %s", src, e)

        if time.time() - started > 120:
            fails = 0
        else:
            fails += 1
        if fails >= 3 and len(SOURCES) > 1:
            idx += 1
            fails = 0
            log.warning("Switching data source to %s", SOURCES[idx % len(SOURCES)])
        time.sleep(min(60, 3 * fails + 3))


if __name__ == "__main__":
    main()
