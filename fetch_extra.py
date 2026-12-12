"""
Extra forecasting inputs for the Kalshi home-value markets. Read-only public data. Launched in the background
by fetch_home.py at most once a day; writes under data/extra/. Every source is logged in data/extra/log.txt.

  * Zillow RAW single-family ZHVI (middle tier, not smoothed / not seasonally adjusted) for our regions.
    The settlement index is a smoothed version, so recent raw months carry much of next month's value.
  * Zillow Home Value Forecast (ZHVF, all homes, month/quarter/year ahead), Metro level, whole file.
  * Redfin weekly + monthly market trackers, filtered to our cities / states / metros (weekly on Thu-Sat only).
"""
import csv, gzip, io, json, pathlib, re, time, urllib.request, zlib
from datetime import datetime, timezone

D = pathlib.Path("data"); X = D / "extra"; X.mkdir(parents=True, exist_ok=True)
UA = "Mozilla/5.0 (X11; Linux x86_64) kalshi-home-data (read-only research)"
NOW = datetime.now(timezone.utc)
LOG = []
Z = "https://files.zillowstatic.com/research/public_csvs/"
REDFIN = [  # candidates; first that responds is used (Redfin moves files occasionally)
    ("weekly_metro", "https://redfin-public-data.s3.us-west-2.amazonaws.com/redfin_covid19/weekly_housing_market_data_most_recent.tsv000"),
    ("weekly_metro", "https://redfin-public-data.s3.us-west-2.amazonaws.com/redfin_covid19/weekly_housing_market_data_most_recent.tsv000.gz"),
    ("monthly_city", "https://redfin-public-data.s3.us-west-2.amazonaws.com/redfin_market_tracker/city_market_tracker.tsv000.gz"),
    ("monthly_state", "https://redfin-public-data.s3.us-west-2.amazonaws.com/redfin_market_tracker/state_market_tracker.tsv000.gz"),
    ("monthly_metro", "https://redfin-public-data.s3.us-west-2.amazonaws.com/redfin_market_tracker/redfin_metro_market_tracker.tsv000.gz"),
    ("monthly_national", "https://redfin-public-data.s3.us-west-2.amazonaws.com/redfin_market_tracker/us_national_market_tracker.tsv000.gz"),
]


def log(s): LOG.append(f"{datetime.now(timezone.utc):%H:%M:%S} {s}"); print(s, flush=True)


def fetch(url, timeout=300):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    return urllib.request.urlopen(req, timeout=timeout)


def stream_lines(url, max_seconds=900):
    """Yield decoded text lines from a (possibly gzipped) remote file without holding it all in memory."""
    t0 = time.time()
    with fetch(url) as r:
        gz = url.endswith(".gz")
        dec = zlib.decompressobj(16 + zlib.MAX_WBITS) if gz else None
        buf = b""
        while True:
            chunk = r.read(1 << 20)
            if not chunk: break
            buf += dec.decompress(chunk) if gz else chunk
            *lines, buf = buf.split(b"\n")
            for ln in lines: yield ln.decode("utf-8", "replace")
            if time.time() - t0 > max_seconds: log(f"  stopped after {max_seconds}s"); break
        if buf: yield buf.decode("utf-8", "replace")


def targets():
    """Cities, states and region IDs Kalshi lists (from the main collector's latest snapshot)."""
    p = D / "latest" / "fair.csv"
    rows = list(csv.DictReader(open(p))) if p.exists() else []
    geos = {r["geo"] for r in rows}
    cities = {g for g in geos if "," in g}
    states = {g for g in geos if "," not in g}
    city_names = {g.split(",")[0].strip().lower() for g in cities}
    ids = {r["region_id"] for r in rows}
    return cities, states, city_names, ids


def zillow_raw(ids):
    rows, header = [], None
    for g in ["State", "City", "Metro", "Neighborhood"]:
        url = Z + f"zhvi/{g}_zhvi_uc_sfr_tier_0.33_0.67_month.csv"
        try:
            b = fetch(url).read()
        except Exception as e:
            log(f"zillow raw {g}: {e}"); continue
        rd = csv.reader(io.StringIO(b.decode("utf-8", "replace"))); h = next(rd)
        n = 0
        for r in rd:
            if r and r[0] in ids: rows.append(dict(zip(h, r), geo_file=g)); n += 1
        log(f"zillow raw {g}: {n} regions")
    if rows:
        dates = sorted({k for r in rows for k in r if re.fullmatch(r"\d{4}-\d{2}-\d{2}", k)})
        with open(X / "zhvi_raw_sfr_mid.csv", "w", newline="") as f:
            w = csv.DictWriter(f, ["RegionID", "RegionName", "RegionType", "StateName", "geo_file"] + dates, extrasaction="ignore")
            w.writeheader(); w.writerows(rows)


def zillow_forecast():
    for stem in ["Metro_zhvf_growth_uc_sfrcondo_tier_0.33_0.67_sm_sa_month.csv",
                 "Metro_zhvf_growth_uc_sfrcondo_tier_0.33_0.67_month.csv"]:
        try:
            b = fetch(Z + "zhvf_growth/" + stem).read()
            (X / stem).write_bytes(b); log(f"zillow forecast {stem}: {len(b)//1024} KB")
        except Exception as e:
            log(f"zillow forecast {stem}: {e}")


def redfin(cities, states, city_names):
    want_city = {c.lower() for c in cities} | {f"{c.lower()} metro area" for c in cities}
    want_state = {s.lower() for s in states}
    done = set()
    for name, url in REDFIN:
        if name in done: continue
        try:
            it = stream_lines(url)
            header = next(it).split("\t")
        except Exception as e:
            log(f"redfin {name} {url.rsplit('/',1)[-1]}: {e}"); continue
        hl = [h.strip('"').lower() for h in header]
        ri = next((i for i, h in enumerate(hl) if h in ("region", "region_name")), None)
        ti = next((i for i, h in enumerate(hl) if h in ("region_type", "region_type_id")), None)
        out = X / f"redfin_{name}.tsv"; n = 0
        with open(out, "w") as f:
            f.write("\t".join(header) + "\n")
            for ln in it:
                parts = ln.split("\t")
                if ri is None or len(parts) <= ri: continue
                reg = parts[ri].strip('"').lower()
                typ = parts[ti].strip('"').lower() if ti is not None and len(parts) > ti else ""
                keep = reg in want_city or reg in want_state or "national" in typ or reg in ("national", "united states") \
                       or (("metro" in typ or "metro" in reg) and any(reg.startswith(c) for c in city_names))
                if keep: f.write(ln + "\n"); n += 1
        log(f"redfin {name}: kept {n} rows from {url.rsplit('/',1)[-1]}")
        if n: done.add(name)


def main():
    cities, states, city_names, ids = targets()
    log(f"targets: {len(cities)} cities, {len(states)} states, {len(ids)} region ids")
    zillow_raw(ids)
    zillow_forecast()
    stamp = X / "redfin_downloaded.txt"
    last = stamp.read_text().strip() if stamp.exists() else ""
    if NOW.weekday() in (3, 4, 5) and last[:10] != NOW.strftime("%Y-%m-%d") and \
            (not last or (NOW - datetime.fromisoformat(last)).days >= 5) or not last:
        redfin(cities, states, city_names)
        stamp.write_text(NOW.isoformat())
    (X / "log.txt").write_text("\n".join(LOG) + "\n")
    (X / "downloaded.txt").write_text(NOW.strftime("%Y-%m-%d"))


if __name__ == "__main__":
    main()
