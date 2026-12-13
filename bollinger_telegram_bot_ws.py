#!/usr/bin/env python3
"""
BB + EMA touch alert bot (v2)

Rules (5m chart):
  BUY : price above EMA153 (5m) AND above EMA135 (15m) AND price touches lower Bollinger band (29, 2)
  SELL: price below EMA153 (5m) AND below EMA135 (15m) AND price touches upper Bollinger band (29, 2)

How it stays fast:  live trade ticks over WebSocket, indicators are updated on every tick.
How it stays alive: every network call is wrapped, history is retried, and if Binance blocks
                    this server (HTTP 418/451) the bot switches to OKX data automatically.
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
# =====================================================================
SYMBOLS = ["BTCUSDT", "SOLUSDT", "LTCUSDT"]
BB_LENGTH = 29
BB_STDDEV = 2.0
EMA_5M = 153            # EMA on the 5m chart
EMA_15M = 135           # EMA on the 15m chart (trend filter)
SOURCES = ["binance", "okx"]   # tried in this order, switches automatically on problems
LOCAL_UTC_OFFSET_HOURS = 5.5   # only for the time shown inside alert messages
# =====================================================================

HISTORY_5M = 1000       # candles loaded at start (EMA needs a long warm-up to be exact)
HISTORY_15M = 600
STALE_FEED_SECONDS = 30  # no ticks for this long -> reconnect
MS5 = 5 * 60 * 1000
MS15 = 15 * 60 * 1000


def env(*names):
    for n in names:
        v = os.environ.get(n)
        if v:
            return v.strip()
    return ""


TELEGRAM_BOT_TOKEN = env("TELEGRAM_BOT_TOKEN", "BOT_TOKEN", "TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = env("TELEGRAM_CHAT_ID", "CHAT_ID")
NTFY_TOPIC = env("NTFY_TOPIC", "NTFY_CHANNEL")
PORT = int(os.environ.get("PORT", "10000"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bbbot")

lock = threading.RLock()
STATE = {"start": time.time(), "last_tick": 0.0, "src": None}


# ---------------------------------------------------------------------
# per-symbol state
# ---------------------------------------------------------------------
class SymState:
    def __init__(self):
        self.closed5 = {}      # bucket id -> close  (closed 5m candles)
        self.closed15 = {}
        self.ema5 = None       # EMA value after the last CLOSED candle
        self.ema15 = None
        self.tail5 = []        # last BB_LENGTH-1 closed 5m closes
        self.last_k5 = None
        self.last_k15 = None
        self.ready = False
        self.b5 = None         # bucket id of the candle currently forming
        self.b15 = None
        self.last_price = None
        self.last_tick = 0.0
        self.alerted = {}      # side -> 5m bucket where we already alerted
        self.dirty = False     # needs a REST refresh of recent candles
        self.next_refresh = 0.0
        self.refresh_fails = 0


states = {s: SymState() for s in SYMBOLS}


def ema_last(values, length):
    a = 2.0 / (length + 1)
    e = values[0]
    for v in values[1:]:
        e = a * v + (1 - a) * e
    return e


def recompute(st):
    for d, keep in ((st.closed5, HISTORY_5M), (st.closed15, HISTORY_15M)):
        if len(d) > keep + 50:
            for k in sorted(d)[:-keep]:
                del d[k]
    k5 = sorted(st.closed5)
    k15 = sorted(st.closed15)
    v5 = [st.closed5[k] for k in k5]
    v15 = [st.closed15[k] for k in k15]
    st.ema5 = ema_last(v5, EMA_5M)
    st.ema15 = ema_last(v15, EMA_15M)
    st.tail5 = v5[-(BB_LENGTH - 1):]
    st.last_k5 = k5[-1]
    st.last_k15 = k15[-1]


# ---------------------------------------------------------------------
# REST history (only used at start and to correct candle closes)
# ---------------------------------------------------------------------
BINANCE_REST = ["https://api.binance.com", "https://data-api.binance.vision"]


def http_get(url, params, timeout=10):
    r = requests.get(url, params=params, timeout=timeout,
                     headers={"User-Agent": "bb-alert-bot/2.0"})
    r.raise_for_status()
    return r.json()


def okx_inst(sym):
    return sym[:-4] + "-" + sym[-4:]      # BTCUSDT -> BTC-USDT


def fetch_closed(src, sym, tf, limit):
    """Return {bucket_id: close} for CLOSED candles only."""
    tf_ms = MS5 if tf == "5m" else MS15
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
            params = {"instId": okx_inst(sym), "bar": tf, "limit": n}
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
        c5 = fetch_closed(src, sym, "5m", HISTORY_5M)
        c15 = fetch_closed(src, sym, "15m", HISTORY_15M)
        if len(c5) < 3 * EMA_5M or len(c15) < 3 * EMA_15M:
            raise RuntimeError("not enough history for %s (%d x 5m, %d x 15m)" % (sym, len(c5), len(c15)))
        new[sym] = (c5, c15)
    with lock:
        for sym, (c5, c15) in new.items():
            st = states[sym]
            st.closed5, st.closed15 = c5, c15
            recompute(st)
            st.b5 = st.b15 = None
            st.last_price = None
            st.alerted = {}
            st.dirty = False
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
            if not due:
                continue
            try:
                n5 = fetch_closed(src, sym, "5m", 6)
                n15 = fetch_closed(src, sym, "15m", 6)
                with lock:
                    st.closed5.update(n5)
                    st.closed15.update(n15)
                    recompute(st)
                    st.dirty = False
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
    text = "{icon} {side} {sym}\nPrice {price} touched {band} BB ({bv})\n{pos} EMA{e5} 5m ({ema5}) and EMA{e15} 15m ({ema15})\n{t}".format(
        icon="\U0001F7E2" if buy else "\U0001F534", side=a["side"], sym=a["sym"],
        price=fmt(a["price"]), band="lower" if buy else "upper", bv=fmt(a["band"]),
        pos="Above" if buy else "Below", e5=EMA_5M, ema5=fmt(a["ema5"]),
        e15=EMA_15M, ema15=fmt(a["ema15"]), t=now)
    log.info("ALERT %s %s @ %s", a["side"], a["sym"], fmt(a["price"]))
    threading.Thread(target=send_telegram, args=(text,), daemon=True).start()
    threading.Thread(target=send_ntfy,
                     args=("%s %s" % (a["side"], a["sym"]), text,
                           "green_circle" if buy else "red_circle", "urgent"),
                     daemon=True).start()


# ---------------------------------------------------------------------
# signal logic - runs on every live tick
# ---------------------------------------------------------------------
def evaluate(sym, st, price):
    # safety: only trade-signal when our closed-candle data is current
    if st.last_k5 != st.b5 - 1 or st.last_k15 != st.b15 - 1 or len(st.tail5) != BB_LENGTH - 1:
        if not st.dirty:
            st.dirty = True
            st.next_refresh = time.time() + 5
        return None

    a5 = 2.0 / (EMA_5M + 1)
    a15 = 2.0 / (EMA_15M + 1)
    ema5 = a5 * price + (1 - a5) * st.ema5          # EMA including the live price
    ema15 = a15 * price + (1 - a15) * st.ema15

    w = st.tail5 + [price]                           # BB including the live price (same as the chart)
    mean = sum(w) / len(w)
    sd = math.sqrt(sum((x - mean) ** 2 for x in w) / len(w))
    upper = mean + BB_STDDEV * sd
    lower = mean - BB_STDDEV * sd

    side = None
    if price <= lower and price > ema5 and price > ema15:
        side = "BUY"
    elif price >= upper and price < ema5 and price < ema15:
        side = "SELL"
    if side is None:
        return None
    if st.alerted.get(side) == st.b5:                # one alert per side per 5m candle
        return None
    st.alerted[side] = st.b5
    return {"side": side, "sym": sym, "price": price,
            "band": lower if side == "BUY" else upper, "ema5": ema5, "ema15": ema15}


def on_tick(sym, price, ts_ms):
    st = states.get(sym)
    if st is None:
        return
    alert = None
    with lock:
        now = time.time()
        st.last_tick = now
        STATE["last_tick"] = now
        if not st.ready:
            return
        b5 = ts_ms // MS5
        b15 = ts_ms // MS15
        if st.b5 is None:
            st.b5, st.b15 = b5, b15
        else:
            if b5 < st.b5:
                return                                # late tick from an old candle
            changed = False
            if b5 > st.b5:
                if st.b5 not in st.closed5 and st.last_price is not None:
                    st.closed5[st.b5] = st.last_price  # stopgap close, REST corrects it
                st.b5 = b5
                changed = True
            if b15 > st.b15:
                if st.b15 not in st.closed15 and st.last_price is not None:
                    st.closed15[st.b15] = st.last_price
                st.b15 = b15
                changed = True
            if changed:
                recompute(st)
                st.dirty = True
                st.next_refresh = now + 3
        st.last_price = price
        alert = evaluate(sym, st, price)
    if alert:
        send_alert(alert)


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
def main():
    log.info("Starting: BB(%s, %s)  EMA%s 5m  EMA%s 15m  symbols=%s",
             BB_LENGTH, BB_STDDEV, EMA_5M, EMA_15M, ",".join(SYMBOLS))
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
                notify_system("Alert bot online. Data source: %s" % src)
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
