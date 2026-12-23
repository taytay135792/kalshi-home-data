# Order watch (kalshi-home-data/watch)

Per-minute warnings for Taylor's resting 1-cent reward bids on Kalshi. Read-only: it reads Kalshi's public order
books and trades and never signs in or trades.

- Started in the background by `order_watch_launch.py` from the 15-minute home-data collector job, so it runs
  whenever that job runs.
- `watch.json`: the orders to watch (`active: true`). Re-read from GitHub every 2 minutes.
- `topic.txt`: the ntfy topic alerts are pushed to (https://ntfy.sh). This repo is public, so anyone who finds the
  topic could read the alerts; they only name the market and price.
- Alerts: SOLD AT YOUR PRICE, PRICE SLIDING, BUYER AT 98-99, LINE SHRINKING, REWARD ENDING, market closed.
- Log on the runner: /tmp/order_watch.log (printed lines also show which alerts fired).
