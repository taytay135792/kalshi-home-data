"""
Paper rewards bot (Dec 24, 2026). Pretend 1-cent reward bids on Kalshi, run by the rules in Taylor's
"Kalshi rewards trading rules" doc. Read-only public data: it never signs in and never places, changes or cancels
real orders. Runs in the background of the 15-minute home-data collector job (started by order_watch_launch.py).

- Keeps 3 pretend bids of 1,000 x 1 cent ($10 each, $30 plus fees) resting at all times: when one ends, the screener
  looks for a replacement within about a minute (at most 30 placements a Pacific day; the fill pauses still apply).
- Each resting bid is checked about once a second (one batched order-book request for all of them); trades every
  5 seconds; the screener runs in its own thread every 15 minutes while a slot is free.
- A bid is cancelled when a rule says so (C1-C8 and the cancel table in the doc), when it has rested 7 days, when the reward period
  ends with nothing after it, or when the market closes.
- Fills: we wait in line behind everyone at 1 cent when we "placed"; trades at 1 cent on our side use up the line
  ahead of us first, then fill us. Cancels ahead of us move us up.
- Writes /tmp/paper_rewards/ (copied into data/paper_rewards/ by order_watch_launch.copy_paper() each collector
  cycle, so the collector commits them): bids.csv (one row per bid), events.csv (every placement, cancel, fill, rule),
  status.json (loop health), state.json (to resume after the job restarts).
"""
import collections, csv, datetime as dt, json, math, os, pathlib, threading, time, urllib.error, urllib.parse, urllib.request
from zoneinfo import ZoneInfo

API = "https://api.elections.kalshi.com/trade-api/v2/"
PT = ZoneInfo("America/Los_Angeles")
OUT = pathlib.Path(os.environ.get("PAPER_DIR", "/tmp/paper_rewards"))      # live files (outside git)
REPO = pathlib.Path(os.environ.get("PAPER_REPO_DIR", "data/paper_rewards"))  # copies committed by the collector
DRY = os.environ.get("PAPER_DRY") == "1"
RUN_SECONDS = float(os.environ.get("PAPER_RUN_SECONDS", "1e9"))

MIDDAY_HOURS, MIDDAY_MAX_OPEN = (11, 16), 3                # 11 AM-4 PM PT: at most 3 bids (bids then earned least; Taylor, Dec 26)
HOLD_SOFT_HOURS, HOLD_DANGER_HOURS = 2, 24                 # M9: hold after a warning-sign cancel / after real danger (Dec 26)
DANGER_REASONS = ("sold at our price", "C2", "P5", "C6", "C8")
MAX_OPEN, PRICE, SIZE, MAX_RESTING = 5, 1, 1000, 50.0   # 5 bids x $10 = $50 kept resting (Taylor, Dec 25)
BID_DOLLARS = 10.0                                       # each bid costs at most $10 if fully bought
# Higher bids (Taylor, Dec 25): 1.5c (98.5 for No, 0.1-cent markets only) and 2c (98 for No), $10 an order.
#   min_last: our side's last trade at least this (P4); max_sale: no sales at or below this on our side in 72 h (P4);
#   cancel_trade: cancel at once on any trade at or below this on our side (P5).
TIERS = {1.5: dict(min_last=5, max_sale=2.0, cancel_trade=2.5),
         2.0: dict(min_last=6, max_sale=2.5, cancel_trade=3.0)}
HALF_MAX_OPP, HALF_CANCEL_OPP = 95, 97                   # P4: other side best bid <=95c; P5: cancel at once at 97c+
HALF_BETTER = 1.25                                       # a higher price only when it estimates at least 25% more
MAX_TRIES_PER_DAY = 30                                   # safety cap on placements per Pacific day
MIN_POOL_DAY, MIN_HOURS_LEFT, MIN_EST = 10.0, 24.0, 1.0      # M2 floor $1/day (Taylor, Dec 24)
CLOSE_BUFFER_HOURS = 24                                  # C8: cancel this long before the market closes
MAX_REST_DAYS = 7                                        # a bid rests at most 7 days, then must pass the screen again
SOFT_CONFIRM_SECONDS = 180                               # soft signs must last 3 min before a cancel (Taylor, Dec 24)
FAMILY_MAX_SWEEP = 0.05                                  # skip families where 1,000+ sold at 1c on over 5% of side-days (Taylor, Dec 24)
FAMILY_LOOKBACK_DAYS, FAMILY_MARKETS, FAMILY_CACHE_HOURS = 21, 15, 24
LOW_RATE_SECONDS, LOW_RATE_FLOOR = 3600, 0.25           # cancel after 60 min under $0.25/day estimated (Taylor, Dec 24)
SKIP_SERIES = {"KXYTVIEWSW"}                              # rule M6: YouTube weekly views
FEE_RATE = 0.0175
BID_FIELDS = ["id", "placed_utc", "ticker", "title", "side", "size", "ahead_at_place", "est_day_at_place", "status",
              "ended_utc", "reason", "est_earned", "filled", "cost", "fees", "result", "payout", "net", "checks",
              "max_gap_s", "series", "event", "close_utc", "reward_end_utc", "price"]

# ---------- rate-limited public API ----------
# two lanes, so the market search never makes the every-second bid checks wait
LANES = {"screener": [threading.Lock(), [0.0], 1.2], "main": [threading.Lock(), [0.0], 2.5]}   # slower: Kalshi answered 429 (Dec 24)


def get(path, **p):
    url = API + path + ("?" + urllib.parse.urlencode(p, doseq=True) if p else "")
    lane = "screener" if threading.current_thread().name == "screener" else "main"
    lock, last, rps = LANES[lane]
    quick = lane == "main"                      # bid checks: give up after ~3 s and try again on the next check
    for i in range(4 if quick else 12):
        with lock:
            wait = last[0] + 1 / rps - time.time()
            if wait > 0: time.sleep(wait)
            last[0] = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "paper-rewards-bot (read-only)"}),
                                        timeout=8 if quick else 30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404: return {}
            if quick: print(f"public data {path}: HTTP {e.code}, retrying", flush=True)
            time.sleep(0.5 * (i + 1) if quick else min(30, 1.5 * (i + 1)))
        except Exception as e:
            if quick: print(f"public data {path}: {type(e).__name__}, retrying", flush=True)
            time.sleep(0.5 * (i + 1) if quick else min(30, 1.5 * (i + 1)))
    return None


def ts(s): return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
def iso(t): return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if t else ""
def pt_day(t): return dt.datetime.fromtimestamp(t, PT).strftime("%Y-%m-%d")


def cents(x):
    """Dollar string -> cents, to a tenth of a cent (1.5 stays 1.5, 1.0 compares equal to 1)."""
    return round(float(x) * 1000) / 10


def side_book(levels):
    b = {}
    for p, q in levels or []:
        c = cents(p)
        if float(q) > 0: b[c] = b.get(c, 0.0) + float(q)
    return b


def our_share(mine, add, target, disc, price=PRICE, tick=1.0):
    """Our fraction of one side's score if we add `add` contracts at `price` cents (Kalshi's published scoring).
    Credit halves per price tick below the reference price; in 0.1-cent markets a tick is 0.1 cent (conservative reading)."""
    b = dict(mine); b[price] = b.get(price, 0.0) + add
    tot, ref, q = 0.0, None, []
    for p in sorted(b, reverse=True):
        tot += b[p]; q.append(p)
        if ref is None and tot >= target / 5: ref = p
        if tot >= target: break
    if tot < target or price not in q: return 0.0
    w = lambda p: disc ** max(0, round((ref - p) / tick))
    return w(price) * add / sum(w(p) * b[p] for p in q)


def tick_at(market, price):
    """Price step (cents) at `price` for this market: 0.1 in the low/high band of 'tapered_deci_cent' markets."""
    for r in (market or {}).get("price_ranges") or []:
        if float(r["start"]) * 100 - 1e-9 <= price <= float(r["end"]) * 100 + 1e-9: return float(r["step"]) * 100
    return 1.0


def side_price(trade, side):
    y = cents(trade["yes_price_dollars"])
    return y if side == "yes" else round(100 - y, 1)


def fee(n, price=PRICE):
    p = price / 100
    return math.ceil(FEE_RATE * n * p * (1 - p) * 100 - 1e-9) / 100 if n else 0.0


# ---------- state ----------
class Bot:
    def __init__(self):
        OUT.mkdir(parents=True, exist_ok=True)
        for f in ("state.json", "events.csv"):                    # resume after the job restarts
            if not (OUT / f).exists() and (REPO / f).exists(): (OUT / f).write_bytes((REPO / f).read_bytes())
        st = json.loads((OUT / "state.json").read_text()) if (OUT / "state.json").exists() else {}
        self.bids = st.get("bids", [])
        self.next_id = st.get("next_id", 1)
        self.progs = {}          # ticker -> program, refreshed by the screener
        self.cands = []          # last screen result (for status)
        self.screen_info = st.get("screen_info", {})
        self.fam_cache = st.get("fam_cache", {})   # series -> [checked_ts, sweep_rate, side_days]
        self.lock = threading.Lock()
        self.loop_n, self.loop_t0, self.slow = 0, time.time(), 0
        self.last_screen = 0.0

    def event(self, b, kind, msg):
        line = [iso(time.time()), b["id"] if b else "", b["ticker"] if b else "", kind, msg]
        print(" | ".join(map(str, line)), flush=True)
        new = not (OUT / "events.csv").exists()
        with open(OUT / "events.csv", "a", newline="") as f:
            w = csv.writer(f)
            if new: w.writerow(["time_utc", "bid", "ticker", "kind", "detail"])
            w.writerow(line)

    def save(self):
        with self.lock:
            st = {"bids": self.bids, "next_id": self.next_id, "screen_info": self.screen_info, "fam_cache": self.fam_cache}
            tmp = OUT / "state.json.tmp"; tmp.write_text(json.dumps(st)); tmp.replace(OUT / "state.json")
            rows = []
            for b in self.bids:
                b["net"] = b.get("est_earned", 0) + b.get("payout", 0) - b.get("cost", 0) - b.get("fees", 0)
                r = {k: b.get(k, "") for k in BID_FIELDS}
                for k in ("placed_utc", "ended_utc", "close_utc", "reward_end_utc"):
                    r[k] = iso(b.get(k.replace("_utc", "_ts"), 0))
                for k in ("est_earned", "cost", "fees", "payout", "net", "est_day_at_place"):
                    r[k] = round(float(b.get(k, 0) or 0), 4)
                rows.append(r)
            tmp = OUT / "bids.csv.tmp"
            with open(tmp, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=BID_FIELDS); w.writeheader(); w.writerows(rows)
            tmp.replace(OUT / "bids.csv")
            el = max(1.0, time.time() - self.loop_t0)
            status = {"updated_utc": iso(time.time()), "dry": DRY, "resting": [b["id"] for b in self.bids if b["status"] == "resting"],
                      "checks_per_second_since_start": round(self.loop_n / el, 3), "slow_checks_over_3s": self.slow,
                      "last_screen_utc": iso(self.last_screen), "screen": self.screen_info}
            tmp = OUT / "status.json.tmp"; tmp.write_text(json.dumps(status, indent=1)); tmp.replace(OUT / "status.json")

    # ---------- limits ----------
    def can_place(self, now):
        open_ = [b for b in self.bids if b["status"] == "resting"]
        day = [b for b in self.bids if pt_day(b["placed_ts"]) == pt_day(now)]
        if len(day) >= MAX_TRIES_PER_DAY: return False, f"{MAX_TRIES_PER_DAY} placements today (safety cap)"
        resting = sum((b["size"] - b.get("filled", 0)) * b.get("price", PRICE) / 100 for b in open_)
        if resting + BID_DOLLARS > MAX_RESTING + 1e-9: return False, f"${resting:.2f} already resting"
        week = [b for b in self.bids if now - b["placed_ts"] < 7 * 86400 and b.get("filled", 0) > 0]
        if len(open_) >= MAX_OPEN: return False, f"{MAX_OPEN} bids resting"
        if MIDDAY_HOURS[0] <= dt.datetime.fromtimestamp(now, PT).hour < MIDDAY_HOURS[1] and len(open_) >= MIDDAY_MAX_OPEN:
            return False, f"midday: {MIDDAY_MAX_OPEN} bids resting"
        if len(week) >= 3: return False, "paused: 3 fills in 7 days"
        return True, ""

    def family_paused(self, series, now):
        return sum(1 for b in self.bids if b["series"] == series and b.get("filled", 0) > 0 and now - b["placed_ts"] < 7 * 86400) >= 2

    def family_risk(self, series, now):
        """Share of market side-days in the last 21 days on which 1,000+ contracts were sold into 1-cent bids."""
        c = self.fam_cache.get(series)
        if c and now - c[0] < FAMILY_CACHE_HOURS * 3600: return c[1]
        since = now - FAMILY_LOOKBACK_DAYS * 86400
        ms = (get("markets", series_ticker=series, limit=200) or {}).get("markets", [])
        ms = sorted(ms, key=lambda m: -float(m.get("volume_fp") or m.get("volume") or 0))[:FAMILY_MARKETS]
        side_days = big = 0
        for m in ms:
            tr, cur = [], ""
            for _ in range(5):
                r = get("markets/trades", ticker=m["ticker"], min_ts=int(since), limit=1000, **({"cursor": cur} if cur else {})) or {}
                tr += r.get("trades", []); cur = r.get("next_cursor") or ""
                if not cur: break
            if not tr: continue
            t = [ts(x["created_time"]) for x in tr]
            side_days += 2 * max(1, round((min(now, max(t) + 86400) - min(t)) / 86400))
            days = {}
            for x in tr:
                y = round(float(x["yes_price_dollars"]) * 100); q = float(x["count_fp"]); d = x["created_time"][:10]
                v = days.setdefault(d, [0.0, 0.0])
                if x["taker_side"] == "no" and y <= PRICE: v[0] += q
                if x["taker_side"] == "yes" and y >= 100 - PRICE: v[1] += q
            big += sum((a >= 1000) + (b >= 1000) for a, b in days.values())
        rate = big / side_days if side_days else 0.0
        self.fam_cache[series] = [now, round(rate, 4), side_days]
        return rate

    # ---------- screener (own thread) ----------
    def screen(self):
        now = time.time()
        P, cur = [], ""
        while True:
            r = get("incentive_programs", status="active", limit=1000, **({"cursor": cur} if cur else {}))
            if r is None: return
            p = r.get("incentive_programs", []); cur = r.get("next_cursor") or ""
            P += [x for x in p if x.get("incentive_type") == "liquidity" and ts(x["start_date"]) <= now < ts(x["end_date"])]
            if not cur or not p: break
        progs = {}
        for x in P:
            days = max((ts(x["end_date"]) - ts(x["start_date"])) / 86400, 1 / 24)
            x["per_day"] = x["period_reward"] / 1e4 / days
            progs[x["market_ticker"]] = x
        with self.lock: self.progs = progs
        ok, why = self.can_place(now)
        info = {"programs": len(progs)}
        if not ok:
            info["skipped"] = why; self.screen_info = info; return
        pool = [x for x in progs.values() if x["per_day"] >= MIN_POOL_DAY and (ts(x["end_date"]) - now) / 3600 >= MIN_HOURS_LEFT
                and x["series_ticker"] not in SKIP_SERIES and not self.family_paused(x["series_ticker"], now)]
        info["pass_M1_M6"] = len(pool)
        tk = sorted(x["market_ticker"] for x in pool)
        books = {}
        for i in range(0, len(tk), 100):
            r = get("markets/orderbooks", tickers=tk[i:i + 100]) or {}
            for o in r.get("orderbooks", []): books[o["ticker"]] = o.get("orderbook_fp") or {}
        cands = []
        for x in pool:
            t = x["market_ticker"]; ob = books.get(t)
            if ob is None: continue
            tg, disc = float(x["target_size_fp"]), x["discount_factor_bps"] / 1e4
            for side, other in (("yes", "no"), ("no", "yes")):
                mine, opp = side_book(ob.get(side + "_dollars")), side_book(ob.get(other + "_dollars"))
                ob_best = max(opp) if opp else 0
                if ob_best >= 98: continue                         # M4 / no-cross
                if sum(opp.values()) < tg: continue                # M8 other side
                # (no pre-check on bids above 1 cent: the estimate below already gives them their credit; Dec 24)
                if opp.get(97, 0) >= 1000: continue                # C3 would cancel at once
                # option A: 1,000 at 1c (whole-cent ticks here; recomputed with the market's real ticks below)
                est = x["per_day"] / 2 * our_share(mine, SIZE, tg, disc, PRICE, 1.0)
                ahead = mine.get(PRICE, 0.0)
                if est >= MIN_EST and ahead >= 200:                # M2, and C4 would not cancel at once
                    cands.append(dict(t=t, side=side, price=PRICE, size=SIZE, est=est, ahead=ahead, prog=x, mine=mine, tg=tg, disc=disc))
                # options B: $10 at 1.5c or 2c, only as the reference price (under 200 bid above it) and buyers far away (P1, P4)
                for hp in TIERS:
                    hsize = int(BID_DOLLARS / (hp / 100) + 1e-9)
                    above = sum(v for c, v in mine.items() if c > hp)
                    if above < tg / 5 and ob_best <= HALF_MAX_OPP:
                        hest = x["per_day"] / 2 * our_share(mine, hsize, tg, disc, hp, 1.0)
                        if hest >= MIN_EST:
                            cands.append(dict(t=t, side=side, price=hp, size=hsize, est=hest, ahead=mine.get(hp, 0.0),
                                              prog=x, mine=mine, tg=tg, disc=disc))
        info["pass_book"] = len(cands)
        # M3, M5, M7 need the market and its recent trades
        mk = {}
        tks = sorted({c["t"] for c in cands})
        for i in range(0, len(tks), 100):
            for m in (get("markets", tickers=",".join(tks[i:i + 100]), limit=1000) or {}).get("markets", []): mk[m["ticker"]] = m
        open_events = {b["event"] for b in self.bids if b["status"] == "resting" or b.get("filled", 0) > 0}
        def hold_h(b):                                     # M9: 24 h after real danger, 2 h after a warning sign; none after restarts / 7-day cap
            r = str(b.get("reason", ""))
            if r.startswith(("rested", "bot stopping")): return 0
            return HOLD_DANGER_HOURS if r.startswith(DANGER_REASONS) else HOLD_SOFT_HOURS
        recent_cancel = {b["ticker"] for b in self.bids if b["status"] != "resting" and now - (b.get("ended_ts") or 0) < hold_h(b) * 3600}
        earned = {}                                        # what each market already earned us this reward period
        for b in self.bids:
            if b.get("reward_end_ts", 0) > now: earned[b["ticker"]] = earned.get(b["ticker"], 0) + b.get("est_earned", 0)
        final = []
        top = {}                                           # the 60 best market sides, with all their price options
        for c in cands: top[(c["t"], c["side"])] = max(top.get((c["t"], c["side"]), 0), c["est"])
        keep = set(sorted(top, key=lambda k: -top[k])[:60])
        for c in [c for c in sorted(cands, key=lambda c: -c["est"]) if (c["t"], c["side"]) in keep]:
            m = mk.get(c["t"])
            if not m or m.get("status") != "active": continue
            if m["event_ticker"] in open_events: continue          # one bid per event
            if c["t"] in recent_cancel: continue                   # M9 hold (2 h or 24 h)
            close = ts(m["close_time"])
            if close - now < (CLOSE_BUFFER_HOURS + 24) * 3600 or ts(c["prog"]["end_date"]) > close - CLOSE_BUFFER_HOURS * 3600: continue   # M7 / C8 proxy
            last = cents(m.get("last_price_dollars") or 0)
            last_side = last if c["side"] == "yes" else 100 - last
            half = c["price"] > PRICE; tier = TIERS.get(c["price"], {})
            why = lambda k: info.__setitem__(f"{c['price']:g}c: {k}", info.get(f"{c['price']:g}c: {k}", 0) + 1) if half else None
            if last_side < (tier["min_last"] if half else 3): why("last trade too low"); continue  # M3 (P4 for higher bids)
            c["tick"] = tick_at(m, c["price"])
            if (c["price"] * 10) % round(c["tick"] * 10) != 0: why("whole-cent market"); continue  # P1: price on the market's steps
            c["est"] = c["prog"]["per_day"] / 2 * our_share(c["mine"], c["size"], c["tg"], c["disc"], c["price"], c["tick"])
            if c["est"] < MIN_EST: why("est under $1/day"); continue  # M2 with the market's real ticks
            r = get("markets/trades", ticker=c["t"], min_ts=int(now - 72 * 3600), limit=1000) or {}
            tr = r.get("trades", [])
            other = "no" if c["side"] == "yes" else "yes"
            if any(t["taker_side"] == other and side_price(t, c["side"]) <= (tier["max_sale"] if half else PRICE) for t in tr): why("recent low sales"); continue   # M5 / P4
            c.update(m=m, close=close, title=m.get("title", ""), sales_week=0)
            final.append(c)
        opts = {}                                          # one option per market side: go higher only if clearly better (P1)
        for c in final: opts.setdefault((c["t"], c["side"]), []).append(c)
        final = []
        for k, os_ in opts.items():
            os_.sort(key=lambda c: c["price"]); pick = os_[0]
            for c in os_[1:]:
                if c["est"] >= HALF_BETTER * pick["est"]: pick = c
                else: info[f"{c['price']:g}c: not 25% better"] = info.get(f"{c['price']:g}c: not 25% better", 0) + 1
            final.append(pick)
        kept = []
        for c in final:                                    # family rule: skip sweep-prone families, safest first
            c["fam_risk"] = self.family_risk(c["prog"]["series_ticker"], now)
            if c["fam_risk"] > FAMILY_MAX_SWEEP: info["family_skipped"] = info.get("family_skipped", 0) + 1; continue
            kept.append(c)
        final = kept
        info["pass_all"] = len(final)
        for c in final: c["earned"] = earned.get(c["t"], 0)
        final.sort(key=lambda c: (0 if c["earned"] > 0.005 else 1, round(c["fam_risk"], 2), 0 if c["ahead"] >= 300 else 1, -c["est"], -c["close"]))   # winners first
        self.cands = final; self.screen_info = info
        now = time.time()
        for c in final:
            ok, why = self.can_place(now)
            if not ok: break
            if c["m"]["event_ticker"] in {b["event"] for b in self.bids if b["status"] == "resting"}: continue
            self.place(c, now)

    def place(self, c, now):
        x = c["prog"]
        b = dict(id=self.next_id, placed_ts=now, ticker=c["t"], title=c["title"], side=c["side"], size=c["size"],
                 price=c.get("price", PRICE), tick=c.get("tick", 1.0),
                 ahead_at_place=round(c["ahead"], 2), ahead=c["ahead"], est_day_at_place=round(c["est"], 2), status="resting",
                 ended_ts=0, reason="", est_earned=0.0, filled=0.0, cost=0.0, fees=0.0, result="", payout=0.0, net=0.0,
                 checks=0, max_gap_s=0.0, series=x["series_ticker"], event=c["m"]["event_ticker"], close_ts=c["close"],
                 reward_end_ts=ts(x["end_date"]), per_day=x["per_day"], target=float(x["target_size_fp"]),
                 disc=x["discount_factor_bps"] / 1e4, last_check=now, rate=c["est"], low_since=0, last_trade_ts=int(now) - 5,
                 seen=[], opp_hist=[], at1_hist=[], vol_hist=[], next_trades=0)
        # trades of the last 6 hours, for rule C6 (sudden trading)
        r = get("markets/trades", ticker=c["t"], min_ts=int(now - 6 * 3600), limit=1000) or {}
        b["vol_hist"] = [[ts(t["created_time"]), float(t["count_fp"])] for t in r.get("trades", [])]
        with self.lock:
            self.bids.append(b); self.next_id += 1
        self.event(b, "placed", f"{b['side'].upper()} {b['size']:.0f} at {b['price']:g}c, {b['ahead']:.0f} ahead, est ${c['est']:.2f}/day, "
                   f"reward ends {iso(b['reward_end_ts'])}; {c['title']}")
        self.save()

    # ---------- per-second check ----------
    def end(self, b, status, reason, now):
        b["status"], b["reason"], b["ended_ts"] = status, reason, now
        self.event(b, status, reason)

    def soft(self, b, key, reason, now, prev):
        """A soft sign: cancel only if it has been seen at every check for SOFT_CONFIRM_SECONDS."""
        st = b.setdefault("soft", {})
        first, last = st.get(key, [now, now])
        if last < prev - 0.5: first = now                   # not seen at the previous check: start again
        st[key] = [first, now]
        if first == now and key not in b.setdefault("soft_logged", []):
            b["soft_logged"].append(key); self.event(b, "warning", f"{reason} (cancel if it lasts {SOFT_CONFIRM_SECONDS // 60} min)")
        if now - first >= SOFT_CONFIRM_SECONDS:
            self.end(b, "cancelled", f"{reason} (lasted {SOFT_CONFIRM_SECONDS // 60} min)", now); return True
        return False

    def check_all(self, now):
        live = [b for b in self.bids if b["status"] == "resting"]
        if not live: return
        r = get("markets/orderbooks", tickers=[b["ticker"] for b in live])
        if r is None: return
        books = {o["ticker"]: o.get("orderbook_fp") or {} for o in r.get("orderbooks", [])}
        for b in live:
            ob = books.get(b["ticker"])
            if ob is None: continue
            prev = b["last_check"]; gap = now - prev; b["last_check"] = now; b["checks"] += 1
            b["max_gap_s"] = round(max(b["max_gap_s"], gap), 1)
            if gap > 3: self.slow += 1
            side, other = b["side"], ("no" if b["side"] == "yes" else "yes")
            mine, opp = side_book(ob.get(side + "_dollars")), side_book(ob.get(other + "_dollars"))
            bp = b.get("price", PRICE); half = bp > PRICE
            at1 = mine.get(bp, 0.0); ob_best = max(opp) if opp else 0
            # reward accrues at the rate seen at the previous check (not across gaps over 60 s)
            if gap <= 60: b["est_earned"] += b["rate"] * gap / 86400
            ok_sides = sum(opp.values()) >= b["target"]
            b["rate"] = b["per_day"] / 2 * our_share(mine, b["size"] - b["filled"], b["target"], b["disc"], bp, b.get("tick", 1.0)) if ok_sides and now < b["reward_end_ts"] else 0.0
            b["ahead"] = min(b["ahead"], at1)                      # cancels ahead of us move us up
            b["opp_hist"] = [h for h in b["opp_hist"] if now - h[0] < 3600][-4000:] + [[now, ob_best]]
            b["at1_hist"] = [h for h in b["at1_hist"] if now - h[0] < 3600][-4000:] + [[now, at1]]
            b["ahead_hist"] = [h for h in b.get("ahead_hist", []) if now - h[0] < 3600][-4000:] + [[now, b["ahead"]]]
            # trades every 5 seconds
            if now >= b["next_trades"]:
                b["next_trades"] = now + 10
                tr = (get("markets/trades", ticker=b["ticker"], min_ts=b["last_trade_ts"], limit=1000) or {}).get("trades", [])
                seen = set(b["seen"]); new = [t for t in tr if t["trade_id"] not in seen]
                b["seen"] = (b["seen"] + [t["trade_id"] for t in new])[-3000:]
                if tr: b["last_trade_ts"] = int(max(ts(t["created_time"]) for t in tr)) - 1
                b["vol_hist"] = [h for h in b["vol_hist"] if now - h[0] < 6 * 3600 + 600] + [[ts(t["created_time"]), float(t["count_fp"])] for t in new]
                hit = sum(float(t["count_fp"]) for t in new if t["taker_side"] == other and side_price(t, side) <= bp)
                if hit:
                    use = min(b["ahead"], hit); b["ahead"] -= use; f = min(b["size"] - b["filled"], hit - use)
                    if f > 0:
                        b["filled"] += f; b["cost"] = b["filled"] * bp / 100; b["fees"] = fee(b["filled"], bp)
                        self.event(b, "fill", f"{f:.0f} of our {b['size']:.0f} filled at {bp:g}c (total {b['filled']:.0f})")
                    self.end(b, "filled" if b["filled"] >= b["size"] else "cancelled",
                             f"sold at our price: {hit:.0f} traded at {bp:g}c or less on our side" + (f"; {b['filled']:.0f} filled" if b["filled"] else ""), now)
                    continue
                if not half and any(side_price(t, side) == PRICE + 1 for t in new):
                    self.end(b, "cancelled", "C1: traded at 2c on our side", now); continue
                low = [side_price(t, side) for t in new if half and side_price(t, side) <= TIERS[bp]["cancel_trade"]]
                if half and low:
                    self.end(b, "cancelled", f"P5: traded at {min(low):g}c on our side", now); continue
                v10 = sum(q for t0, q in b["vol_hist"] if now - t0 <= 600)
                v6h = sum(q for t0, q in b["vol_hist"] if 600 < now - t0 <= 6 * 3600 + 600)
                if v10 >= 100 and v10 > v6h and now - b["placed_ts"] > 600:
                    self.end(b, "cancelled", f"C6: {v10:.0f} traded in 10 min vs {v6h:.0f} in the 6 h before", now); continue
            # rules on the book
            mine_above = {c: v for c, v in mine.items() if c > bp}
            if b.get("best_above") and not mine_above:
                if self.soft(b, "C1", f"C1: no bids above {bp:g}c left on our side", now, prev): continue
            if mine_above: b["best_above"] = max(mine_above)
            if ob_best >= (HALF_CANCEL_OPP if half else 98):
                self.end(b, "cancelled", f"{'P5' if half else 'C2'}/buyer: other side bids {ob_best:g}c", now); continue
            if half and ob_best > HALF_MAX_OPP:
                if self.soft(b, "P4", f"P4: other side bids {ob_best:g}c (over {HALF_MAX_OPP}c)", now, prev): continue
            if opp.get(97, 0) >= 1000:
                if self.soft(b, "C3a", f"C3: {opp[97]:.0f} bid at 97c on the other side", now, prev): continue
            lo = min(h[1] for h in b["opp_hist"])
            if ob_best - lo >= 3 and now - b["placed_ts"] > 60:
                if self.soft(b, "C3b", f"C3: other side's best bid rose {lo}c -> {ob_best}c within an hour", now, prev): continue
            front = b["ahead"] + (sum(mine_above.values()) if half else 0)   # 1c: bids ahead at 1c (as before); 1.5/2c: also bids above
            if front < 200:                                       # C4: too few bids in front of ours
                if self.soft(b, "C4", f"C4: only {front:.0f} in front of us at {bp:g}c" + (" or above" if half else ""), now, prev): continue
            # C5 (Dec 26): bids ahead of us that are simply pulled no longer cancel; bids ahead taken by sales already
            # cancel at once ("sold at our price" above)
            if now >= b["close_ts"] - CLOSE_BUFFER_HOURS * 3600:
                self.end(b, "cancelled", f"C8: within {CLOSE_BUFFER_HOURS} h of close", now); continue
            if now - b["placed_ts"] >= MAX_REST_DAYS * 86400:
                self.end(b, "cancelled", f"rested {MAX_REST_DAYS} days (cap); market must pass the screen again", now); continue
            if now >= b["reward_end_ts"]:
                nxt = self.progs.get(b["ticker"])
                if nxt and ts(nxt["end_date"]) > now:
                    b["reward_end_ts"] = ts(nxt["end_date"])
                    b["per_day"] = nxt["period_reward"] / 1e4 / max((ts(nxt["end_date"]) - ts(nxt["start_date"])) / 86400, 1 / 24)
                    self.event(b, "reward renewed", f"until {iso(b['reward_end_ts'])}, ${b['per_day']:.2f}/day")
                else:
                    self.end(b, "cancelled", "reward period ended", now); continue
            if b["rate"] < LOW_RATE_FLOOR:
                b["low_since"] = b["low_since"] or now
                if now - b["low_since"] >= LOW_RATE_SECONDS:
                    self.end(b, "cancelled", f"est. reward under ${LOW_RATE_FLOOR:.2f}/day for {LOW_RATE_SECONDS // 60} min (now ${b['rate']:.2f})", now); continue
            else:
                b["low_since"] = 0

    def settle(self):
        for b in self.bids:
            if b.get("filled", 0) > 0 and not b.get("result"):
                m = (get(f"markets/{b['ticker']}") or {}).get("market") or {}
                if m.get("result") in ("yes", "no"):
                    b["result"] = m["result"]; b["payout"] = b["filled"] * (1.0 if m["result"] == b["side"] else 0.0)
                    self.event(b, "settled", f"result {m['result']}, payout ${b['payout']:.2f}")
            b["net"] = b.get("est_earned", 0) + b.get("payout", 0) - b.get("cost", 0) - b.get("fees", 0)


def main():
    bot = Bot()
    print(f"paper bot started (dry={DRY}), {len([b for b in bot.bids if b['status'] == 'resting'])} resting", flush=True)
    t_end = time.time() + RUN_SECONDS
    scr = None
    last_save = last_settle = 0.0
    for b in bot.bids:                                             # gap after a restart: no reward accrues across it
        if b["status"] == "resting": b["last_check"] = time.time()
    while time.time() < t_end:
        t0 = time.time()
        free = bot.can_place(t0)[0]
        if (scr is None or not scr.is_alive()) and (t0 - bot.last_screen >= 900 or (free and t0 - bot.last_screen >= 60)):
            bot.last_screen = t0
            scr = threading.Thread(target=lambda: (bot.screen(), bot.save()), daemon=True, name="screener"); scr.start()
        try:
            bot.check_all(t0); bot.loop_n += 1
        except Exception as e:
            print("check failed:", e, flush=True)
        if t0 - last_settle > 3600:
            last_settle = t0
            try: bot.settle()
            except Exception as e: print("settle failed:", e, flush=True)
        if t0 - last_save >= 30:
            last_save = t0; bot.save()
        time.sleep(max(0.0, 1.0 - (time.time() - t0)))
    bot.save()


if __name__ == "__main__":
    main()
