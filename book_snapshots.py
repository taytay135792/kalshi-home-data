"""
Order book + trade recorder for market-microstructure research (read-only public data, never trades).
Called by fetch_home.py every 15-minute cycle.

Markets: CPI (headline/core, YoY and MoM) closing within the next ~70 days, and AAA monthly gas.
Writes (gzip CSV, one file per day, appended each cycle):
  data/books/<date>_depth.csv.gz   ts, ticker, side (yes/no bids), price, size  - full depth
  data/books/<date>_top.csv.gz     ts, ticker, best yes bid/ask, sizes, depth within 5c, imbalance, volume, OI
  data/books/<date>_trades.csv.gz  every trade since the previous snapshot (trade_id de-duplicated)
"""
import csv, gzip, json, pathlib, time
from datetime import datetime, timezone, timedelta
from fetch_home import get, API, D, NOW

SERIES = ["KXCPIYOY", "KXCPICOREYOY", "KXCPI", "KXCPICORE", "KXAAAGASM", "KXAAAGASW", "KXAAAGASD"]
HORIZON_DAYS = 70
B = D / "books"


def append(path, rows, fields):
    if not rows: return
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with gzip.open(path, "at", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        if new: w.writeheader()
        w.writerows(rows)


def main():
    ts = NOW.strftime("%Y-%m-%dT%H:%M:%SZ"); day = NOW.strftime("%Y-%m-%d")
    st_path = B / "state.json"
    st = json.loads(st_path.read_text()) if st_path.exists() else {"last_ts": None, "seen": []}
    seen = set(st.get("seen", []))
    t0 = int(datetime.fromisoformat(st["last_ts"].replace("Z", "+00:00")).timestamp()) - 60 if st.get("last_ts") else int(time.time()) - 3600
    cutoff = NOW + timedelta(days=HORIZON_DAYS)
    markets = []
    for s in SERIES:
        r = get(API + "/markets", {"series_ticker": s, "status": "open", "limit": 1000}) or {}
        for m in r.get("markets", []):
            ct = datetime.fromisoformat(m["close_time"].replace("Z", "+00:00"))
            if ct <= cutoff: markets.append(m)
        time.sleep(0.12)
    depth, top, trades = [], [], []
    for m in markets:
        tk = m["ticker"]
        ob = (get(API + f"/markets/{tk}/orderbook") or {}).get("orderbook_fp") or {}
        yes = [(float(p), float(q)) for p, q in ob.get("yes_dollars") or []]   # bids to buy Yes
        no = [(float(p), float(q)) for p, q in ob.get("no_dollars") or []]     # bids to buy No (= offers of Yes at 1-p)
        for side, lv in (("yes", yes), ("no", no)):
            for p, q in lv: depth.append(dict(ts=ts, ticker=tk, side=side, price=p, size=q))
        bb = max(yes, default=(None, 0)); bn = max(no, default=(None, 0))
        ask = round(1 - bn[0], 4) if bn[0] is not None else None
        near_b = sum(q for p, q in yes if bb[0] is not None and p >= bb[0] - 0.05)
        near_a = sum(q for p, q in no if bn[0] is not None and p >= bn[0] - 0.05)
        top.append(dict(ts=ts, ticker=tk, event=m["event_ticker"], close=m["close_time"], bid=bb[0], bid_size=bb[1], ask=ask,
                        ask_size=bn[1], depth5_bid=near_b, depth5_ask=near_a,
                        imbalance=round((near_b - near_a) / (near_b + near_a), 4) if near_b + near_a else None,
                        levels_bid=len(yes), levels_ask=len(no), volume=m.get("volume_fp"), oi=m.get("open_interest_fp"),
                        last=m.get("last_price_dollars")))
        if float(m.get("volume_24h_fp") or 0) > 0:
            tr = (get(API + "/markets/trades", {"ticker": tk, "min_ts": t0, "limit": 1000}) or {}).get("trades", [])
            for t in tr:
                if t["trade_id"] in seen: continue
                seen.add(t["trade_id"])
                trades.append(dict(ticker=tk, trade_id=t["trade_id"], created_time=t["created_time"], yes_price=t["yes_price_dollars"],
                                   count=t["count_fp"], taker_side=t["taker_side"]))
        time.sleep(0.12)
    append(B / f"{day}_depth.csv.gz", depth, ["ts", "ticker", "side", "price", "size"])
    append(B / f"{day}_top.csv.gz", top, list(top[0].keys()) if top else [])
    append(B / f"{day}_trades.csv.gz", trades, ["ticker", "trade_id", "created_time", "yes_price", "count", "taker_side"])
    st["last_ts"] = ts; st["seen"] = list(seen)[-20000:]
    st_path.parent.mkdir(parents=True, exist_ok=True); st_path.write_text(json.dumps(st))
    print(f"books: {len(markets)} markets, {len(depth)} depth rows, {len(trades)} new trades")


if __name__ == "__main__":
    main()
