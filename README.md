# kalshi-home-data

Read-only research on Kalshi's home-value markets (cities, states and the US), which settle on Zillow's
Home Value Index (ZHVI, middle tier, smoothed, seasonally adjusted; first published value for the month).
Never signs in, never trades.

`fetch_home.py` runs every 15 minutes via GitHub Actions:

- `data/zhvi/` - Zillow ZHVI history for every region Kalshi lists (refreshed daily; Zillow publishes mid-month)
- `data/book/<date>.csv.gz` - open ZHVI markets each cycle, only rows whose bid/ask/last/volume/fair changed since the
  previous cycle (older days: `<date>.csv`, every row)
- `data/latest/fair.csv` - latest snapshot
- `data/paper/` - paper market making: quote both sides at fair +/- 4c, fills only on real trades that print
  through our quotes, settled when Kalshi settles. See `summary.md`.

Also collected here (read-only):

- `data/extra/` - once a day in the background (`fetch_extra.py`): Zillow raw (unsmoothed) single-family ZHVI,
  Zillow's own home value forecast (metro level) and Redfin's weekly market tracker for our metros
- `data/books/<date>_depth|top|trades.csv.gz` - every cycle (`book_snapshots.py`): full order book depth, top of book
  and new trades for CPI and monthly gas markets, for order-book research
- `data/calibration.csv` - Kalshi settlement values vs our Zillow file; paper quoting stays off until they agree

Forecast: pooled AR(1) on monthly log changes of the smoothed ZHVI, region-specific volatility from the last
3 years, plus a small allowance for the difference between first-release and revised values.
