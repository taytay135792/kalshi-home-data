"""
Liquidity-reward forward test (read-only public data, never trades). Called by fetch_home.py every 15-minute cycle.
Added Dec 16, 2026 for the Truth Social posts markets (KXTRUTHSOCIAL, ~$100 per market per day in Kalshi liquidity rewards).

Question: if we rested TARGET contracts on both sides of each rewarded market, what share of the reward pool would we
earn, and how often would those orders get filled (and at what loss)?

Kalshi's scoring (help.kalshi.com, Liquidity Incentive Program): the book is sampled every second. Per side, the
Reference Price is the first level, walking down from the best bid, where cumulative size reaches Target Size / 5.
Orders at or better than it score size x 1.0; worse orders score size x discount^ticks. Your share of a side = your
score / all scores on that side; a snapshot is worth yes share + no share (max 2.0 across everyone) and only counts if
both sides hold at least Target Size. Reward = your share of all snapshot scores x period reward x counted fraction.

The hypothetical order: TARGET contracts placed at the current Reference Price on each side (full credit, but behind
the queue at better prices). Each cycle writes, gzip CSV per day:
  data/rewards/<date>_snap.csv.gz    one row per market and side: book shape, reference price, others' score,
                                     queue ahead of us, our share, whether the snapshot counts, est. reward $/day
  data/rewards/<date>_depth.csv.gz   full depth of each rewarded market
  data/rewards/<date>_trades.csv.gz  every trade since the previous cycle (trade_id de-duplicated)
  data/rewards/programs.csv          every incentive program seen (id de-duplicated)
  data/rewards/summary.md            running averages per market
"""
import csv, gzip, json, time
from datetime import datetime, timedelta
from fetch_home import get, API, D, NOW

SERIES = ["KXTRUTHSOCIAL"]
OUR_SIZE = None      # None = rest exactly each program's Target Size per side
R = D / "rewards"


def append(path, rows, fields):
    if not rows: return
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with gzip.open(path, "at", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        if new: w.writeheader()
        w.writerows(rows)


def ts_(s): return datetime.fromisoformat(s.replace("Z", "+00:00"))


def programs(series):
    out, cur = [], None
    while True:
        p = {"status": "active", "series_ticker": series, "limit": 200}
        if cur: p["cursor"] = cur
        r = get(API + "/incentive_programs", p) or {}
        out += [x for x in r.get("incentive_programs", []) if x.get("incentive_type") == "liquidity"]
        cur = r.get("next_cursor") or r.get("cursor")
        time.sleep(0.15)
        if not cur or not r.get("incentive_programs"): return out


def score_side(levels, target, disc):
    """levels: [(price, size)] bids on one side. Returns best, reference price, total size, others' weighted score
    (as scored once our order sits at the reference price), size ahead of us in the queue."""
    lv = sorted(levels, reverse=True)
    total = sum(q for _, q in lv)
    if not lv: return None, None, 0.0, 0.0, 0.0
    cum, ref = 0.0, lv[-1][0]
    for p, q in lv:
        cum += q
        if cum >= target / 5:
            ref = p; break
    w = sum(q * (1.0 if p >= ref - 1e-9 else disc ** round((ref - p) * 100)) for p, q in lv)
    ahead = sum(q for p, q in lv if p >= ref - 1e-9)
    return lv[0][0], ref, total, w, ahead


def main():
    try:
        import order_watch_launch; order_watch_launch.launch()   # per-minute order watch (added Dec 23, 2026)
    except Exception as e:
        print("order watch launch failed:", e)
    ts = NOW.strftime("%Y-%m-%dT%H:%M:%SZ"); day = NOW.strftime("%Y-%m-%d")
    st_path = R / "state.json"
    st = json.loads(st_path.read_text()) if st_path.exists() else {"last_ts": None, "seen": [], "prog_ids": []}
    seen, prog_ids = set(st.get("seen", [])), set(st.get("prog_ids", []))
    t0 = int(ts_(st["last_ts"]).timestamp()) - 60 if st.get("last_ts") else int(time.time()) - 3600
    snap, depth, trades, newprogs = [], [], [], []
    for s in SERIES:
        progs = {}
        for p in programs(s):
            if ts_(p["start_date"]) <= NOW < ts_(p["end_date"]):
                progs[p["market_ticker"]] = p
            if p["id"] not in prog_ids:
                prog_ids.add(p["id"]); newprogs.append(p)
        mk = {m["ticker"]: m for m in ((get(API + "/markets", {"series_ticker": s, "status": "open", "limit": 1000}) or {}).get("markets", []))}
        time.sleep(0.15)
        for tk, p in sorted(progs.items()):
            m = mk.get(tk)
            if not m: continue
            target = float(p["target_size_fp"]); disc = p["discount_factor_bps"] / 10000
            days = max((ts_(p["end_date"]) - ts_(p["start_date"])).total_seconds() / 86400, 1 / 24)
            per_day = p["period_reward"] / 10000 / days
            q = OUR_SIZE or target
            ob = (get(API + f"/markets/{tk}/orderbook") or {}).get("orderbook_fp") or {}
            time.sleep(0.15)
            sides = {"yes": [(float(a), float(b)) for a, b in ob.get("yes_dollars") or []],
                     "no": [(float(a), float(b)) for a, b in ob.get("no_dollars") or []]}
            res = {}
            for side, lv in sides.items():
                for pr, sz in lv: depth.append(dict(ts=ts, ticker=tk, side=side, price=pr, size=sz))
                best, ref, total, w, ahead = score_side(lv, target, disc)
                res[side] = dict(best=best, ref=ref, total=total, w_others=w, ahead=ahead,
                                 share=(q / (q + w)) if ref is not None else 1.0,
                                 ok_now=total >= target, ok_with_us=total + q >= target)
            counts_now = res["yes"]["ok_now"] and res["no"]["ok_now"]
            counts_us = res["yes"]["ok_with_us"] and res["no"]["ok_with_us"]
            est = per_day * (res["yes"]["share"] + res["no"]["share"]) / 2 if counts_us else 0.0
            for side, r in res.items():
                snap.append(dict(ts=ts, ticker=tk, event=m["event_ticker"], close=m["close_time"], side=side,
                                 best=r["best"], ref=r["ref"], depth_total=round(r["total"], 2), w_others=round(r["w_others"], 2),
                                 queue_ahead=round(r["ahead"], 2), our_size=q, share=round(r["share"], 4),
                                 counts_now=int(counts_now), counts_with_us=int(counts_us), reward_per_day=round(per_day, 2),
                                 est_usd_day=round(est, 2), yes_bid=m.get("yes_bid_dollars"), yes_ask=m.get("yes_ask_dollars"),
                                 volume=m.get("volume_fp"), program_end=p["end_date"]))
            if float(m.get("volume_24h_fp") or 0) > 0:
                for t in (get(API + "/markets/trades", {"ticker": tk, "min_ts": t0, "limit": 1000}) or {}).get("trades", []):
                    if t["trade_id"] in seen: continue
                    seen.add(t["trade_id"])
                    trades.append(dict(ticker=tk, trade_id=t["trade_id"], created_time=t["created_time"],
                                       yes_price=t["yes_price_dollars"], count=t["count_fp"], taker_side=t["taker_side"]))
                time.sleep(0.15)
    append(R / f"{day}_snap.csv.gz", snap, list(snap[0].keys()) if snap else [])
    append(R / f"{day}_depth.csv.gz", depth, ["ts", "ticker", "side", "price", "size"])
    append(R / f"{day}_trades.csv.gz", trades, ["ticker", "trade_id", "created_time", "yes_price", "count", "taker_side"])
    if newprogs:
        path = R / "programs.csv"; new = not path.exists(); R.mkdir(parents=True, exist_ok=True)
        with open(path, "a", newline="") as f:
            fl = ["id", "series_ticker", "event_ticker", "market_ticker", "period_reward", "start_date", "end_date",
                  "target_size_fp", "discount_factor_bps", "incentive_description"]
            w = csv.DictWriter(f, fieldnames=fl, extrasaction="ignore")
            if new: w.writeheader()
            w.writerows(newprogs)
    st.update(last_ts=ts, seen=list(seen)[-20000:], prog_ids=list(prog_ids)[-5000:])
    R.mkdir(parents=True, exist_ok=True); st_path.write_text(json.dumps(st))
    summary()
    print(f"rewards: {len(snap) // 2} rewarded markets, {len(trades)} new trades, {len(newprogs)} new programs")


def summary():
    """Running averages over all snapshot files: per market, share of snapshots that count, our mean share, est $/day."""
    rows = []
    for f in sorted(R.glob("*_snap.csv.gz")):
        with gzip.open(f, "rt") as fh: rows += list(csv.DictReader(fh))
    if not rows: return
    agg = {}
    for r in rows:
        a = agg.setdefault(r["ticker"], {"n": 0, "cnt": 0, "share": 0.0, "usd": 0.0, "first": r["ts"], "last": r["ts"]})
        a["n"] += 1; a["cnt"] += int(r["counts_with_us"]); a["share"] += float(r["share"]); a["usd"] += float(r["est_usd_day"])
        a["last"] = r["ts"]
    lines = ["# Liquidity-reward forward test (paper, read-only)", f"Updated {NOW:%Y-%m-%d %H:%M} UTC", "",
             "Hypothetical: Target Size resting at the Reference Price on both sides of every rewarded market.", "",
             "| Market | Snapshots | Counted | Mean side share | Est. reward $/day |", "|---|---|---|---|---|"]
    tot = 0.0
    for tk, a in sorted(agg.items()):
        usd = a["usd"] / a["n"]; tot += usd
        lines.append(f"| {tk} | {a['n'] // 2} | {a['cnt'] / a['n']:.0%} | {a['share'] / a['n']:.0%} | ${usd:.2f} |")
    lines += ["", f"Sum over markets (each market's average while rewarded): ${tot:.2f}/day. Fills and losses are not "
              "included here; see the trades and depth files."]
    (R / "summary.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
