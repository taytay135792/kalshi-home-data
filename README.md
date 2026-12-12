# kalshi-home-data

Read-only research on Kalshi's home-value markets (cities, states and the US), which settle on Zillow's
Home Value Index (ZHVI, middle tier, smoothed, seasonally adjusted; first published value for the month).
Never signs in, never trades.

`fetch_home.py` runs every 15 minutes via GitHub Actions:

- `data/zhvi/` - Zillow ZHVI history for every region Kalshi lists (refreshed daily; Zillow publishes mid-month)
- `data/book/<date>.csv` - every open ZHVI market each cycle: bid/ask/last/volume plus our forecast and fair price
- `data/latest/fair.csv` - latest snapshot
- `data/paper/` - paper market making: quote both sides at fair +/- 4c, fills only on real trades that print
  through our quotes, settled when Kalshi settles. See `summary.md`.

Forecast: pooled AR(1) on monthly log changes of the smoothed ZHVI, region-specific volatility from the last
3 years, plus a small allowance for the difference between first-release and revised values.
