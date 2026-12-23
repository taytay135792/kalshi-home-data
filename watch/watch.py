"""
Per-minute watcher for Taylor's resting 1-cent reward bids on Kalshi (read-only public data; never trades).

watch.json lists the orders to watch, e.g.
  {"watches": [{"ticker": "KXBBSINGLE-27JAN09SLE-41T50", "side": "yes", "price_cents": 1, "contracts": 1000,
                "placed_utc": "2026-12-23T19:45:00Z", "active": true, "note": "Sleigh Ride 41-50"}]}
Every ~60 s, for each active watch it reads the public order book and the trades since the last check and sends a
push notification through ntfy (topic in the NTFY_TOPIC secret) when a warning sign appears:
  SOLD AT YOUR PRICE  someone traded into bids at your price on your side (your order may be next, or filled)
  PRICE SLIDING       a trade at 1 cent above your price
  BUYER AT 98-99      the other side has a bid that would buy from your price + 1 cent or less (a sweeper is waiting)
  LINE SHRINKING      contracts bid at your price fell by 30%+ since the last alert baseline, or below your own size
  REWARD ENDING       the market's liquidity reward ends within 45 minutes
Each kind of alert is sent at most once per 30 minutes per watch (SOLD AT YOUR PRICE: every time it happens).
Started in the background by order_watch_launch.py from the 15-minute home-data collector; runs until that job ends.
While nothing is active it just re-reads watch.json every 2 minutes.
"""
import json, os, subprocess, sys, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone

API = "https://api.elections.kalshi.com/trade-api/v2"
HERE = os.path.dirname(os.path.abspath(__file__))
TOPIC = os.environ.get("NTFY_TOPIC", "").strip() or (open(os.path.join(HERE, "topic.txt")).read().strip() if os.path.exists(os.path.join(HERE, "topic.txt")) else "")
RUN_MINUTES = float(os.environ.get("RUN_MINUTES", "100000"))  # in the collector job: runs until the job ends
DRY = os.environ.get("DRY_RUN") == "1"
UA = {"User-Agent": "kalshi-order-watch (read-only)"}


def get(path, **p):
    url = API + path + ("?" + urllib.parse.urlencode(p) if p else "")
    for i in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404: return {}
            time.sleep(2 + 2 * i)
        except Exception:
            time.sleep(2 + 2 * i)
    return None


def notify(title, msg, prio="high"):
    line = f"[{datetime.now(timezone.utc):%H:%M:%S}Z] {title}: {msg}"
    print(line, flush=True)
    if DRY or not TOPIC: return
    req = urllib.request.Request("https://ntfy.sh/" + TOPIC, data=msg.encode(),
                                 headers={"Title": title.encode("ascii", "replace").decode(), "Priority": prio, "Tags": "warning"})
    try: urllib.request.urlopen(req, timeout=20).read()
    except Exception as e: print("ntfy failed:", e, flush=True)


def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def book(levels):
    b = {}
    for p, q in levels or []:
        c = round(float(p) * 100)
        if float(q) > 0: b[c] = b.get(c, 0) + float(q)
    return b


_cfg = {"t": 0, "w": None}


def load():
    """Latest watch.json from GitHub (git fetch, every 2 minutes; never touches the working tree), else the local copy."""
    if time.time() - _cfg["t"] >= 120 or _cfg["w"] is None:
        _cfg["t"] = time.time(); txt = None
        try:
            subprocess.run(["git", "fetch", "-q", "origin", "main"], cwd=HERE, timeout=60, capture_output=True)
            r = subprocess.run(["git", "show", "origin/main:watch/watch.json"], cwd=HERE, timeout=30, capture_output=True, text=True)
            if r.returncode == 0: txt = r.stdout
        except Exception: pass
        if txt is None:
            try: txt = open(os.path.join(HERE, "watch.json")).read()
            except Exception: txt = None
        try:
            if txt is not None: _cfg["w"] = json.loads(txt).get("watches", [])
        except Exception as e: print("watch.json unreadable:", e, flush=True)
    return [w for w in (_cfg["w"] or []) if w.get("active")]


def check(w, st, now):
    tk, side, px, size = w["ticker"], w["side"], int(w.get("price_cents", 1)), float(w.get("contracts", 1000))
    other = "no" if side == "yes" else "yes"
    name = w.get("note") or tk
    m = (get(f"/markets/{tk}") or {}).get("market")
    ob = (get(f"/markets/{tk}/orderbook") or {}).get("orderbook_fp")
    if m is None or ob is None: return
    if m.get("status") != "active":
        if not st.get("closed"): notify(f"{name}: market closed", f"{tk} is {m.get('status')}. Watch can be removed."); st["closed"] = True
        return
    mine, opp = book(ob.get(side + "_dollars")), book(ob.get(other + "_dollars"))
    at = mine.get(px, 0.0); best_opp = max(opp) if opp else 0
    def once(kind, title, msg, gap=1800):
        if now - st.get("sent", {}).get(kind, 0) >= gap:
            st.setdefault("sent", {})[kind] = now; notify(title, msg)
    # trades since the last check
    since = int(st.get("last_trade_ts", max(ts(w.get("placed_utc", "1970-01-01T00:00:00Z")), now - 120)))
    tr, cur = [], ""
    while True:
        r = get("/markets/trades", ticker=tk, min_ts=since, limit=1000, **({"cursor": cur} if cur else {})) or {}
        tr += r.get("trades", []); cur = r.get("cursor") or ""
        if not cur or not r.get("trades"): break
    seen = st.setdefault("seen", [])
    new = [t for t in tr if t["trade_id"] not in seen]
    seen += [t["trade_id"] for t in new]; del seen[:-5000]
    if tr: st["last_trade_ts"] = max(ts(t["created_time"]) for t in tr) - 1
    # a trade hits our side at our price: taker on the OTHER side, at (our side's) price <= ours
    def our_side_price(t):
        y = round(float(t["yes_price_dollars"]) * 100)
        return y if side == "yes" else 100 - y
    hit = [t for t in new if t["taker_side"] == other and our_side_price(t) <= px]
    if hit:
        n = sum(float(t["count_fp"]) for t in hit)
        notify(f"{name}: SOLD AT YOUR PRICE", f"{n:,.0f} contracts traded into {side.upper()} bids at {px}c. "
               f"{at:,.0f} left bid at {px}c (yours is {size:,.0f}). Check if your order was filled; cancel now to avoid more.")
    slide = [t for t in new if our_side_price(t) == px + 1]
    if slide and not hit:
        once("slide", f"{name}: PRICE SLIDING", f"Traded at {px + 1}c on your side ({sum(float(t['count_fp']) for t in slide):,.0f} contracts). "
             f"Your bid at {px}c is next. {at:,.0f} bid at {px}c.")
    if best_opp >= 100 - px - 1:
        q = sum(v for c, v in opp.items() if c >= 100 - px - 1)
        once("buyer", f"{name}: BUYER AT {100 - px - 1}-{100 - px}", f"{q:,.0f} contracts bid for {other.upper()} at {best_opp}c: "
             f"someone wants to buy from bids like yours. {at:,.0f} bid at {px}c.")
    base = st.get("base_at")
    if base is None or at > base: st["base_at"] = at
    elif at < base and (at < size or at <= 0.7 * base):
        once("line", f"{name}: LINE SHRINKING", f"Contracts bid at {px}c fell from {base:,.0f} to {at:,.0f}"
             + (" - less than your own order, so it may be filled or cancelled." if at < size else "."))
        st["base_at"] = at
    end = st.get("reward_end")
    if end is None or now - st.get("reward_checked", 0) > 3600:
        progs = (get("/incentive_programs", status="active", series_ticker=tk.split("-")[0], limit=1000) or {}).get("incentive_programs", [])
        ends = [ts(p["end_date"]) for p in progs if p.get("market_ticker") == tk and p.get("incentive_type") == "liquidity"]
        st["reward_end"] = end = max(ends) if ends else 0; st["reward_checked"] = now
    if end and 0 < end - now <= 2700:
        once("reward_end", f"{name}: REWARD ENDING", f"The reward for this market ends at {datetime.fromtimestamp(end, timezone.utc):%H:%M} UTC. "
             "After that the bid earns nothing; consider cancelling.", gap=86400)
    st["status_line"] = f"{tk} {side}@{px}c: {at:,.0f} bid at {px}c, best {other} bid {best_opp}c, {len(new)} new trades"


STATE = "/tmp/order_watch_state.json"


def main():
    t_end = time.time() + RUN_MINUTES * 60
    state = json.load(open(STATE)) if os.path.exists(STATE) else {}
    if not TOPIC: print("NTFY_TOPIC secret is not set: alerts are printed only.", flush=True)
    first = True
    while time.time() < t_end:
        t0 = time.time()
        ws = load()
        if not ws:
            time.sleep(60); continue
        for w in ws:
            key = f"{w['ticker']}|{w['side']}|{w.get('price_cents', 1)}|{w.get('placed_utc', '')}"
            st = state.setdefault(key, {})
            new_watch = time.time() - ts(w.get("placed_utc", "1970-01-01T00:00:00Z")) < 1200
            if not st.get("started") and new_watch:
                notify(f"Watching {w.get('note') or w['ticker']}", f"Per-minute watch started for {w['side'].upper()} at {w.get('price_cents', 1)}c "
                       f"x {w.get('contracts', 1000):,} in {w['ticker']}.", prio="default")
            st["started"] = True
            try: check(w, st, time.time())
            except Exception as e: print("check failed:", w["ticker"], e, flush=True)
            if first or int(t0) % 900 < 61: print(st.get("status_line", ""), flush=True)
        first = False
        json.dump(state, open(STATE, "w"))
        time.sleep(max(5, 60 - (time.time() - t0)))


if __name__ == "__main__":
    main()
