"""
Kalshi home-value markets (Zillow ZHVI) - data collector + forecaster + paper market maker.

Read-only: public Kalshi market data and Zillow's public research CSVs. Never signs in, never trades.

Every cycle (15 min):
  1. Once a day, and every 3 hours mid-month until last month's value appears: download Zillow
     ZHVI CSVs and keep only the regions Kalshi lists                              -> data/zhvi/
  2. List every open Kalshi home-value market that settles on ZHVI                 -> data/book/<date>.csv
  3. Forecast each market's settlement month from the ZHVI trend -> fair P(Yes)   -> data/latest/fair.csv
  4. Paper market making: quote both sides around the fair price, fill on real trades that print
     through our quotes, settle when Kalshi settles                                -> data/paper/
"""
import csv, gzip, io, json, math, os, pathlib, re, time, urllib.request, urllib.parse
from datetime import datetime, timezone, timedelta

API = "https://api.elections.kalshi.com/trade-api/v2"
ZILLOW = "https://files.zillowstatic.com/research/public_csvs/zhvi/"
UA = "Mozilla/5.0 (X11; Linux x86_64) kalshi-home-data (read-only research)"
D = pathlib.Path("data")
NOW = datetime.now(timezone.utc)

# ---------- paper-trading rules ----------
MARGIN = 0.04          # quote fair-4c / fair+4c
FAIR_MIN, FAIR_MAX = 0.05, 0.95
CLIP, POS_CAP = 10, 50  # contracts per fill, max |position| per market
MAKER_RATE = 0.0175     # Kalshi maker fee (assumed charged)
QUOTE_MAX_AGE_MIN = 25
REVISION_SD = 0.0015    # extra log-uncertainty: first-release value vs the revised history we fit on
MIN_CALIB = 5           # don't paper-trade until at least this many settled markets confirm our Zillow file
MAX_CALIB_SPREAD = 0.005  # ...and their gaps to Kalshi's settlement values agree within ~0.5%


def get(url, params=None, tries=6, raw=False):
    if params: url += "?" + urllib.parse.urlencode(params)
    for a in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=120) as r:
                b = r.read()
                if r.headers.get("Content-Encoding") == "gzip": b = gzip.decompress(b)
                return b if raw else json.loads(b)
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503): time.sleep(2 + 3 * a); continue
            if e.code == 404: return None
            raise
        except Exception:
            time.sleep(2 + 2 * a)
    return None


def write_csv(path, rows, fields, append=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists() or not append
    with open(path, "a" if append else "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        if new: w.writeheader()
        w.writerows(rows)


def read_csv(path):
    if not path.exists(): return []
    with open(path) as f: return list(csv.DictReader(f))


# ---------- Kalshi ----------
RULE = re.compile(r"Zillow Home Value Index for (?P<type>[^ ].*?) in (?P<geo>.+?) \(Zillow region ID (?P<rid>\d+)\) is "
                  r"(?P<dir>above|below) \$(?P<val>[\d,\.]+)(?P<mil> million)? at (?P<mon>[A-Za-z]+) (?P<yr>\d{4})")
MONTHS = {m: i for i, m in enumerate(["january", "february", "march", "april", "may", "june", "july", "august",
                                      "september", "october", "november", "december"], 1)}


def home_series():
    cache = D / "series.json"
    if cache.exists() and (time.time() - cache.stat().st_mtime) < 86400:
        return json.loads(cache.read_text())
    out, cur = [], None
    while True:
        p = {"limit": 1000}
        if cur: p["cursor"] = cur
        r = get(API + "/series", p) or {}
        out += [s["ticker"] for s in r.get("series", []) if s["ticker"].endswith("HOME") and "UNDEFEATED" not in s["ticker"]]
        cur = r.get("cursor")
        if not cur or not r.get("series"): break
    if not out: out = json.loads(cache.read_text()) if cache.exists() else []
    cache.parent.mkdir(parents=True, exist_ok=True); cache.write_text(json.dumps(sorted(set(out))))
    return sorted(set(out))


def parse_rule(text):
    m = RULE.search(text or "")
    if not m: return None
    val = float(m["val"].replace(",", "")) * (1e6 if m["mil"] else 1)
    return dict(home_type=m["type"].strip(), geo=m["geo"], region_id=m["rid"], direction=m["dir"], strike=val,
                month=f"{int(m['yr']):04d}-{MONTHS[m['mon'].lower()]:02d}")


def list_markets(series, status):
    out = []
    for s in series:
        cur = None
        while True:
            p = {"series_ticker": s, "limit": 1000, "status": status}
            if cur: p["cursor"] = cur
            r = get(API + "/markets", p) or {}
            out += r.get("markets", [])
            cur = r.get("cursor"); time.sleep(0.12)
            if not cur or not r.get("markets"): break
    return out


def f(x):
    try: return float(x)
    except (TypeError, ValueError): return None


# ---------- Zillow ----------
GEO_FILES = ["State", "City", "Metro", "Neighborhood"]
TYPE_FILES = {   # Kalshi home type -> candidate Zillow file stems (first that exists wins; all are stored)
    "single-family homes": ["zhvi_uc_sfr_tier_0.33_0.67_sm_sa_month", "zhvi_uc_sfr_sm_sa_month"],
    "all homes": ["zhvi_uc_sfrcondo_tier_0.33_0.67_sm_sa_month"],
    "condos/co-ops": ["zhvi_uc_condo_tier_0.33_0.67_sm_sa_month"],
}


ZILLOW_RETRY_HOURS = 3            # while last month's value is missing, try again this often...
ZILLOW_RELEASE_DAYS = range(8, 26)  # ...on these days of the month (Zillow publishes mid-month)


def zhvi_latest_month():
    """Newest month column in the saved ZHVI files (e.g. '2026-10-31'), or None."""
    best = None
    for p in (D / "zhvi").glob("*.csv"):
        with open(p, newline="") as fh:
            ds = [c for c in next(csv.reader(fh), []) if re.fullmatch(r"\d{4}-\d{2}-\d{2}", c)]
        if ds and (best is None or max(ds) > best): best = max(ds)
    return best


def zillow_due(stamp_text, have, now):
    """True if Zillow should be downloaded now. Once a day as before; and on release days, every
    ZILLOW_RETRY_HOURS while the newest month we hold is older than last month (Dec 16, 2026: the
    November value was public and already priced on Kalshi while our once-a-day copy still ended in October)."""
    last = None
    if stamp_text:
        try:
            last = datetime.fromisoformat(stamp_text if "T" in stamp_text else stamp_text + "T00:00:00+00:00")
            if last.tzinfo is None: last = last.replace(tzinfo=timezone.utc)
        except ValueError:
            last = None
    if last is None or last.date() != now.date(): return True
    expected = (now.replace(day=1).date() - timedelta(days=1)).isoformat()   # last day of the previous month
    waiting = have is not None and have < expected and now.day in ZILLOW_RELEASE_DAYS
    return waiting and now - last >= timedelta(hours=ZILLOW_RETRY_HOURS)


def refresh_zillow(regions):
    """regions: set of (home_type, region_id). Writes data/zhvi/<stem>.csv with rows for those regions only."""
    stamp = D / "zhvi" / "downloaded.txt"
    have = zhvi_latest_month()
    if not zillow_due(stamp.read_text().strip() if stamp.exists() else "", have, NOW): return
    want = {}
    for t, rid in regions: want.setdefault(t, set()).add(rid)
    log = []
    for t, rids in want.items():
        for stem in TYPE_FILES.get(t, []):
            rows, header = [], None
            for g in GEO_FILES:
                b = get(ZILLOW + f"{g}_{stem}.csv", raw=True, tries=3)
                if not b: log.append(f"{g}_{stem}: not found"); continue
                rd = csv.reader(io.StringIO(b.decode("utf-8", "replace")))
                h = next(rd); header = header or h
                n = 0
                for r in rd:
                    if r and r[0] in rids:
                        rec = dict(zip(h, r)); rec["geo_file"] = g; rows.append(rec); n += 1
                log.append(f"{g}_{stem}: {n} regions kept")
            if rows:
                dates = sorted({k for r in rows for k in r if re.fullmatch(r"\d{4}-\d{2}-\d{2}", k)})
                write_csv(D / "zhvi" / f"{stem}.csv", rows, ["RegionID", "RegionName", "RegionType", "StateName", "geo_file"] + dates)
    (D / "zhvi").mkdir(parents=True, exist_ok=True)
    log.append(f"newest month: before {have}, now {zhvi_latest_month()}")
    (D / "zhvi" / "download_log.txt").write_text(NOW.isoformat() + "\n" + "\n".join(log) + "\n")
    stamp.write_text(NOW.isoformat(timespec="seconds"))   # full time now (was the date only), for the 3-hour retry


def load_zhvi(home_type):
    for stem in TYPE_FILES.get(home_type, []):
        rows = read_csv(D / "zhvi" / f"{stem}.csv")
        if rows:
            out = {}
            for r in rows:
                ser = sorted((k[:7], float(v)) for k, v in r.items() if re.fullmatch(r"\d{4}-\d{2}-\d{2}", k or "") and v)
                if ser: out[r["RegionID"]] = ser
            return stem, out
    return None, {}


# ---------- forecast ----------
def fit_ar(series_by_region):
    xs, ys = [], []
    for ser in series_by_region.values():
        lv = [math.log(v) for _, v in ser[-61:]]
        d = [b - a for a, b in zip(lv, lv[1:])]
        mu = sum(d[-24:]) / max(len(d[-24:]), 1)
        for a, b in zip(d, d[1:]): xs.append(a - mu); ys.append(b - mu)
    sxx = sum(x * x for x in xs)
    return max(0.0, min(0.98, sum(x * y for x, y in zip(xs, ys)) / sxx)) if sxx else 0.8


def forecast(ser, month, b):
    """Return (log mean, log sd, months ahead) for ZHVI at `month`, or the published value if known."""
    last_m, last_v = ser[-1]
    known = dict(ser)
    if month in known: return math.log(known[month]), 0.0, 0
    y1, m1 = map(int, last_m.split("-")); y2, m2 = map(int, month.split("-"))
    h = (y2 - y1) * 12 + (m2 - m1)
    if h <= 0: return None
    lv = [math.log(v) for _, v in ser[-61:]]
    d = [q - p for p, q in zip(lv, lv[1:])]
    mu = sum(d[-24:]) / len(d[-24:])
    res = [(d[i + 1] - mu) - b * (d[i] - mu) for i in range(max(0, len(d) - 37), len(d) - 1)]
    sig = max(0.0005, (sum(r * r for r in res) / max(len(res), 1)) ** 0.5)
    mean, cur, var = lv[-1], d[-1] - mu, 0.0
    for k in range(1, h + 1):
        cur = b * cur; mean += mu + cur
        var += (sum(b ** j for j in range(h - k + 1)) * sig) ** 2
    return mean, math.sqrt(var + REVISION_SD ** 2), h


def ncdf(x): return 0.5 * (1 + math.erf(x / math.sqrt(2)))


# ---------- calibration against Kalshi settlements ----------
def calibrate(series, zh):
    """Compare Kalshi's settled expiration values with our Zillow file for the same region+month.
    Returns (log offset to add to forecasts, spread of the gaps, n). Writes data/calibration.csv."""
    rows = []
    for m in list_markets(series, "settled"):
        p = parse_rule(m.get("rules_primary"))
        ev = m.get("expiration_value")
        if not p or not ev: continue
        try: val = float(str(ev).replace(",", "").replace("$", ""))
        except ValueError: continue
        ser = dict(zh.get(p["home_type"], {}).get(p["region_id"], []))
        if p["month"] not in ser: continue
        rows.append(dict(event=m["event_ticker"], region_id=p["region_id"], geo=p["geo"], month=p["month"],
                         kalshi_value=val, zillow_file_value=ser[p["month"]], gap_pct=round((val / ser[p["month"]] - 1) * 100, 3)))
    uniq = {(r["region_id"], r["month"]): r for r in rows}.values()
    write_csv(D / "calibration.csv", sorted(uniq, key=lambda r: (r["month"], r["geo"])),
              ["event", "region_id", "geo", "month", "kalshi_value", "zillow_file_value", "gap_pct"])
    gaps = sorted(math.log(r["kalshi_value"] / r["zillow_file_value"]) for r in uniq)
    if len(gaps) < MIN_CALIB: return None, None, len(gaps)
    med = gaps[len(gaps) // 2]
    spread = sorted(abs(g - med) for g in gaps)[len(gaps) // 2] * 1.4826   # robust sd
    return med, spread, len(gaps)


# ---------- paper trading ----------
def maker_fee(p, c): return math.ceil(MAKER_RATE * c * p * (1 - p) * 100) / 100


def main():
    series = home_series()
    mk = list_markets(series, "open")
    info = []
    for m in mk:
        p = parse_rule(m.get("rules_primary"))
        if not p: continue
        info.append(dict(ticker=m["ticker"], event=m["event_ticker"], series=m["ticker"].split("-")[0], close=m.get("close_time"),
                         bid=f(m.get("yes_bid_dollars")), ask=f(m.get("yes_ask_dollars")), last=f(m.get("last_price_dollars")),
                         volume=f(m.get("volume_fp")), oi=f(m.get("open_interest_fp")), **p))
    refresh_zillow({(i["home_type"], i["region_id"]) for i in info})

    # fair values
    zh, stems = {}, {}
    for t in {i["home_type"] for i in info}:
        stems[t], zh[t] = load_zhvi(t)
    bs = {t: fit_ar(z) for t, z in zh.items() if z}
    off, spread, ncal = calibrate(series, zh)
    calibrated = off is not None and spread <= MAX_CALIB_SPREAD
    (D / "latest").mkdir(parents=True, exist_ok=True)
    (D / "latest" / "calibration.json").write_text(json.dumps(dict(n=ncal, log_offset=off, spread=spread, calibrated=calibrated)))
    for i in info:
        ser = zh.get(i["home_type"], {}).get(i["region_id"])
        i.update(fair=None, zhvi_last_month=None, zhvi_last=None, fcst=None, fcst_sd=None, months_ahead=None, zfile=stems.get(i["home_type"]))
        if not ser: continue
        fc = forecast(ser, i["month"], bs[i["home_type"]])
        if not fc: continue
        mean, sd, h = fc
        if off is not None and h > 0:
            mean += off; sd = math.sqrt(sd ** 2 + (spread or 0) ** 2)
        p_above = (1.0 if mean > math.log(i["strike"]) else 0.0) if sd == 0 else 1 - ncdf((math.log(i["strike"]) - mean) / sd)
        i.update(fair=round(p_above if i["direction"] == "above" else 1 - p_above, 4), zhvi_last_month=ser[-1][0],
                 zhvi_last=ser[-1][1], fcst=round(math.exp(mean)), fcst_sd=round(sd, 5), months_ahead=h)
    ts = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
    fields = ["ts", "ticker", "event", "series", "geo", "region_id", "home_type", "direction", "month", "strike", "close",
              "bid", "ask", "last", "volume", "oi", "zhvi_last_month", "zhvi_last", "fcst", "fcst_sd", "months_ahead", "fair", "zfile"]
    for i in info: i["ts"] = ts
    # book history: only rows whose prices, volume or fair value changed since the last cycle, gzipped per day
    prev = {r["ticker"]: r for r in read_csv(D / "latest" / "fair.csv")}
    keyf = ("bid", "ask", "last", "volume", "fair")
    changed = [i for i in info if i["ticker"] not in prev or
               any(str(prev[i["ticker"]].get(k, "")) != str("" if i.get(k) is None else i.get(k)) for k in keyf)]
    if changed:
        bf = D / "book" / f"{NOW:%Y-%m-%d}.csv.gz"; bf.parent.mkdir(parents=True, exist_ok=True); new = not bf.exists()
        with gzip.open(bf, "at", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore"); new and w.writeheader(); w.writerows(changed)
    write_csv(D / "latest" / "fair.csv", sorted(info, key=lambda r: r["ticker"]), fields)
    paper(info, ts, calibrated)
    launch_extra()
    try:
        import book_snapshots; book_snapshots.main()     # CPI + gas order books for microstructure research
    except Exception as e:
        print("book snapshots failed:", e)
    try:
        import rewards_snapshots; rewards_snapshots.main()   # Truth Social liquidity-reward forward test (added Dec 16, 2026)
    except Exception as e:
        print("rewards snapshots failed:", e)


def launch_extra():
    """Start fetch_extra.py in the background once a day (big downloads must not delay the 15-minute cycle)."""
    import subprocess, sys
    stamp, lock = D / "extra" / "downloaded.txt", pathlib.Path("/tmp/home_extra.lock")   # lock lives on the runner, not in git
    if stamp.exists() and stamp.read_text().strip() == NOW.strftime("%Y-%m-%d"): return
    if lock.exists() and time.time() - lock.stat().st_mtime < 3 * 3600: return
    (D / "extra").mkdir(parents=True, exist_ok=True); lock.write_text(NOW.isoformat())
    subprocess.Popen([sys.executable, "-c", "import fetch_extra,pathlib;\ntry: fetch_extra.main()\nfinally: pathlib.Path('/tmp/home_extra.lock').unlink(missing_ok=True)"],
                     stdout=open(D / "extra" / "stdout.txt", "w"), stderr=subprocess.STDOUT, start_new_session=True)


def paper(info, ts, calibrated):
    P = D / "paper"; P.mkdir(parents=True, exist_ok=True)
    st_path = P / "state.json"
    st = json.loads(st_path.read_text()) if st_path.exists() else {"pos": {}, "last_vol": {}, "last_ts": None, "settled": []}
    quotes = read_csv(P / "quotes_latest.csv")   # quotes posted last cycle (these are what real trades could hit)
    qmap = {q["ticker"]: q for q in quotes} if calibrated else {}
    last_ts = st.get("last_ts")
    fills = []
    # 1) fills: trades since last cycle that printed through last cycle's quotes
    if last_ts and (NOW - datetime.fromisoformat(last_ts.replace("Z", "+00:00"))) < timedelta(minutes=QUOTE_MAX_AGE_MIN + 15):
        t0 = int(datetime.fromisoformat(last_ts.replace("Z", "+00:00")).timestamp())
        for i in info:
            q = qmap.get(i["ticker"])
            if not q or (i["volume"] or 0) <= float(st["last_vol"].get(i["ticker"], 0)): continue
            r = get(API + "/markets/trades", {"ticker": i["ticker"], "min_ts": t0, "limit": 1000}) or {}
            for t in sorted(r.get("trades", []), key=lambda x: x["created_time"]):
                px, cnt, side = float(t["yes_price_dollars"]), float(t["count_fp"]), t["taker_side"]
                pos = st["pos"].setdefault(i["ticker"], {"qty": 0.0, "cash": 0.0, "fees": 0.0, "event": i["event"]})
                bid, ask = f(q.get("our_bid")), f(q.get("our_ask"))
                c = 0
                if side == "no" and bid and px < bid - 1e-9 and pos["qty"] < POS_CAP:
                    c = min(cnt, CLIP, POS_CAP - pos["qty"]); pos["qty"] += c; pos["cash"] -= c * bid; our = bid; act = "buy"
                elif side == "yes" and ask and px > ask + 1e-9 and pos["qty"] > -POS_CAP:
                    c = min(cnt, CLIP, POS_CAP + pos["qty"]); pos["qty"] -= c; pos["cash"] += c * ask; our = ask; act = "sell"
                if c:
                    fee = maker_fee(our, c); pos["fees"] += fee
                    fills.append(dict(ts=t["created_time"], ticker=i["ticker"], event=i["event"], action=act, price=our, qty=c,
                                      trade_price=px, fair=q.get("fair"), fee=fee))
            time.sleep(0.1)
    for i in info: st["last_vol"][i["ticker"]] = i["volume"] or 0
    if fills: write_csv(P / "fills.csv", fills, list(fills[0].keys()), append=True)

    # 2) settle positions in markets that are no longer open
    open_t = {i["ticker"] for i in info}
    pnl_rows = []
    for tk, pos in list(st["pos"].items()):
        if tk in open_t: continue
        r = get(API + f"/markets/{tk}") or {}
        m = r.get("market") or {}
        if m.get("result") not in ("yes", "no"):
            r = get(API + f"/historical/markets/{tk}") or {}; m = r.get("market") or m
        if m.get("result") not in ("yes", "no"): continue
        y = 1.0 if m["result"] == "yes" else 0.0
        pnl = pos["cash"] + pos["qty"] * y - pos["fees"]
        pnl_rows.append(dict(settled_ts=NOW.strftime("%Y-%m-%dT%H:%MZ"), ticker=tk, event=pos["event"], result=m["result"],
                             expiration_value=m.get("expiration_value"), end_qty=pos["qty"], pnl=round(pnl, 2), fees=round(pos["fees"], 2)))
        del st["pos"][tk]
    if pnl_rows: write_csv(P / "pnl_by_market.csv", pnl_rows, list(pnl_rows[0].keys()), append=True)

    # 3) post this cycle's quotes
    qs = []
    for i in info:
        fr = i.get("fair")
        if not calibrated: break       # wait until settlements confirm the Zillow series (first: Dec 17, 2026)
        if fr is None or not (FAIR_MIN <= fr <= FAIR_MAX) or i.get("months_ahead") == 0: continue
        bid = math.floor((fr - MARGIN) * 100 + 1e-9) / 100
        ask = math.ceil((fr + MARGIN) * 100 - 1e-9) / 100
        if i["ask"] is not None and i["ask"] > 0 and bid >= i["ask"]: bid = round(i["ask"] - 0.01, 2)
        if i["bid"] is not None and i["bid"] > 0 and ask <= i["bid"]: ask = round(i["bid"] + 0.01, 2)
        qs.append(dict(ts=ts, ticker=i["ticker"], fair=fr, our_bid=bid if bid >= 0.01 else "", our_ask=ask if ask <= 0.99 else "",
                       mkt_bid=i["bid"], mkt_ask=i["ask"]))
    qf = ["ts", "ticker", "fair", "our_bid", "our_ask", "mkt_bid", "mkt_ask"]
    write_csv(P / "quotes_latest.csv", qs, qf)
    write_csv(P / "quotes" / f"{NOW:%Y-%m-%d}.csv", qs, qf, append=True)
    st["last_ts"] = ts
    st_path.write_text(json.dumps(st, indent=1))
    summary(info, st, calibrated)


def summary(info, st, calibrated):
    P = D / "paper"
    fills, pnl = read_csv(P / "fills.csv"), read_csv(P / "pnl_by_market.csv")
    buys = sum(float(x["qty"]) for x in fills if x["action"] == "buy"); sells = sum(float(x["qty"]) for x in fills if x["action"] == "sell")
    rp = sum(float(x["pnl"]) for x in pnl); rc = 0.0
    ev = {}
    for x in pnl: ev[x["event"]] = ev.get(x["event"], 0) + float(x["pnl"])
    mark = 0.0
    fair = {i["ticker"]: i.get("fair") for i in info}
    for tk, p in st["pos"].items():
        fr = fair.get(tk)
        if fr is not None: mark += p["cash"] + p["qty"] * fr - p["fees"]
    lines = [f"# Home-value paper market making", f"Updated {NOW:%Y-%m-%d %H:%M} UTC", "",
             f"- Markets tracked (ZHVI): {len(info)}; with a fair price: {sum(1 for i in info if i.get('fair') is not None)}",
             f"- Fills: {len(fills)} ({buys:.0f} bought, {sells:.0f} sold; round-trip share {2*min(buys,sells)/max(buys+sells,1):.0%})",
             f"- Settled P&L: ${rp:.2f} over {len(pnl)} markets / {len(ev)} events ({sum(1 for v in ev.values() if v>0)} events positive)",
             f"- Open positions: {len(st['pos'])}, marked to our fair price: ${mark:.2f}",
             f"- Calibrated against Kalshi settlements: {'yes' if calibrated else 'NO - quoting paused (see data/latest/calibration.json)'}",
             "", f"Rules: quote fair ±{MARGIN*100:.0f}c when fair is {FAIR_MIN:.0%}-{FAIR_MAX:.0%}, {CLIP}/fill, cap {POS_CAP}/market, maker fee charged."]
    (P / "summary.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
