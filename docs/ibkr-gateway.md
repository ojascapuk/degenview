# IB Gateway market data

DegenView connects to IB Gateway or TWS on loopback only. A broker connection
supplies the endpoint and reserves the next client ID for market data. For
market data alone, start DegenView with `DEGENVIEW_IBKR_PORT=4001` for an
already running live Gateway. Use the actual configured socket port. The
standalone host defaults to `127.0.0.1` and the client ID to 11.
`DEGENVIEW_IBKR_HOST` and `DEGENVIEW_IBKR_CLIENT_ID` override those standalone
defaults. Each simultaneous client needs its own ID.

## Configuration

[assets/ibkr.json](../assets/ibkr.json) contains the compiled defaults.
To override any subset without rebuilding, set `DEGENVIEW_IBKR_CONFIG` to a
JSON file and restart DegenView. For example, save this as `ibkr-local.json`.

```json
{
  "history_secs": 120,
  "market_data_type": 3,
  "history": {
    "five_minute_days": 3,
    "retries": 1
  }
}
```

```sh
DEGENVIEW_IBKR_PORT=4001 DEGENVIEW_IBKR_CONFIG="$PWD/ibkr-local.json" target/debug/degenview
```

The app reads the file once. Unknown fields, unreadable files and out-of-range
values prevent IBKR connections. Never put login credentials in this file.

| Setting | Effect |
| --- | --- |
| `connect_secs`, `handshake_secs`, `write_secs` | TCP connect, handshake reads and API readiness, and individual socket writes |
| `search_secs`, `contract_secs`, `quote_secs` | Symbol search, contract details and quote snapshot deadlines |
| `account_secs`, `preview_secs` | Account, positions, orders and executions reads, and order preview deadline |
| `history_secs` | Deadline per historical page attempt. Expiry cancels its request ID |
| `farm_wait_ms` | How long to wait for an initial US service status when none has arrived (1–60000 ms). A silent Gateway gets a bounded request |
| `stream_poll_ms` | Broker event worker and chart quote read interval (1–5000 ms) |
| `refresh_secs` | Chart refresh cadence while active. A failed history read backs off from completion |
| `retry_after_secs` | Cooldown after an IBKR pacing refusal and broker rate-limit retry hint |
| `pacing_requests`, `pacing_window_secs` | Rolling budget per connection for bars of 30 seconds or less (1–10000 requests). Minute and larger bars use the scheduler below |
| `market_data_type` | 1 live, 2 frozen, 3 delayed, 4 delayed frozen. Availability depends on account permissions |
| `market_client_id` | Positive standalone market data client ID |
| `history.*_days` | Maximum intraday page size in days (1–30) by native bar size. `short_days` covers two- and three-minute bars |
| `history.*_years` | Maximum daily, weekly and monthly page sizes (1–10 years) |
| `history.what_to_show` | Price series for charts (TRADES by default, or MIDPOINT, BID, ASK). The live diagnostic always uses TRADES |
| `history.regular_hours` | Request regular trading hours for regular-session charts. Extended charts request extended data |
| `history.retries` | Extra attempts (0–3) for a timeout or transient transport failure when the window can shrink. Each retry halves the window, rounded up |
| `history.max_pages` | Bound on pages per multi-page read (1–1000). Charts display one page at a time, with separate background requests for older pages |

All values in seconds accept integers from 1 to 3600.
Only market data reads use the smaller-window retry. Orders are never replayed.

## Historical requests and streaming

DegenView gives IBKR history its own workers. Requests for recent prices take
priority over older pages. Matching in-flight requests share successful answers.
The scheduler spaces calls and limits concurrency for every bar size. If the queue
cannot dispatch in time, DegenView reports that it is waiting for a slot. The chart
tries again on refresh. A pacing refusal from Gateway pauses new history calls and
has a separate message. Quotes and order operations do not wait in this queue.

| Setting | Default | Effect |
|---|---:|---|
| `min_request_interval_ms` | 1000 | Minimum delay between history requests |
| `max_concurrent_requests` | 3 | History requests in flight per client |
| `duplicate_secs` | 15 | How long identical answers can be reused |
| `queue_secs` | 15 | Maximum wait for a request slot |
| `streaming` | true | Stream chart quotes in live (1) and delayed (3) modes, plus forming history bars in live mode |
| `stream_limit` | 24 | Maximum subscriptions per client for each of quotes and history |
| `stream_refresh_secs` | 10 | Chart read interval in live mode |
| `stream_idle_secs` | 180 | Release subscriptions nobody reads |
| `stream_stale_secs` | 90 | Stop reusing a subscription that stopped receiving updates |
| `refresh_secs` | 60 | Poll interval when streaming is disabled or delayed mode is selected |

With live subscriptions, the Gateway sends replacements for the forming bar.
DegenView reads the latest values on its chart cadence. Older pages always use
one-shot requests. A refused subscription can fall back to a one-shot read.
Data permissions still apply. The default market data mode is delayed (3).

In delayed mode the app keeps a market data subscription open per chart symbol.
The IBKR broker header reads bid and ask from it. TRADES candles use
the trade timestamp supplied by Gateway, so delayed trades update the matching
bar. Historical requests supply volume and open each new bar. When a trade
crosses a bar boundary, history can refresh after the duplicate window.
The paper simulator still displays its chart price on both buttons. A delayed
stream does not grant real-time market data permissions.

During US trading hours, run the read-only price test with a free client ID.

```sh
DEGENVIEW_IBKR_PORT=4001 DEGENVIEW_IBKR_CLIENT_ID=41885 cargo test --locked -p degenview --lib live_ibkr_delayed_prices -- --ignored --nocapture
```

## Local candle cache

DegenView keeps IBKR prices in `ibkr-cache.sqlite` in the application data
directory. It is separate from the Tiingo archive, contains no account data
and is never synced. The key contains the SMART USD stock ticker, timeframe,
session, regular-hours setting, requested price series and data mode.
The archive uses UTC open times and replaces overlapping candles.
On opening a chart the worker can show saved bars immediately with the stale
indicator. A preview alone does not establish a current price for alerts or
paper orders. The first refresh after a restart checks the Gateway. A fresh
answer can be reused in the same session. If a tail refresh misses the old
series entirely, the chart requests a full recent page to repair the gap.

| Setting under `cache` | Default | Effect |
|---|---:|---|
| `enabled` | true | Read and write the local SQLite cache |
| `initial_bars` | 500 | Maximum initial bars within the chart request |
| `page_bars` | 500 | Maximum older bars within a scroll request |
| `auto_backfill` | false | Fetch an older page ahead of the user. Scrolling, indicators and replay can request older bars independently |
| `allow_offline_charts` | true | Allow saved previews while Gateway is unavailable |
| `refresh_overlap_bars` | 3 | Recheck this many bars in addition to the forming and elapsed bars |
| `revalidate_hours` | 24 | Recheck the recent page after this interval |
| `max_bars_per_series` | 50000 | Keep at most this many bars per key |
| `retention_days` | see defaults | Age limits by interval group. Applied on reads and on writes to the series |
| `max_size_mb` | 2048 | Soft budget for SQLite pages in use. Evict cold series on writes. SQLite reuses freed space, and the file and write-ahead log can be larger |

Bar counts are upper bounds. IBKR requests use durations and may return fewer
bars due to page limits, holidays and market sessions. Reducing the bar count
does not change the provider's limits. To change just the initial and scroll
page sizes, a complete override file can be as small as

```json
{"cache":{"initial_bars":250,"page_bars":250}}
```

## Troubleshooting missing US stock history

A working account connection does not establish that historical data is available.
Look at the farm name as well as the code. For example, `2105 ushmds` means
the US history connection is down even if `2106 apachmds` reports a healthy
Asia-Pacific service. Check the Gateway connection status and network access
to IBKR. Increasing a timeout cannot restore a disconnected upstream service.
The next chart refresh can use the service when Gateway reports US recovery
(2106) or an idle farm available on demand (2107).

For the read-only diagnostic, reserve client IDs equal to `market_client_id`
plus 3 and plus 1. The diagnostic tries delayed and live modes and prints the
request ID, parameters, elapsed time and bar count or error for TSLA and AAPL.
It stops each mode on a reported history outage or local pacing limit. A failed
test means the requested data was unavailable or empty.

```sh
DEGENVIEW_IBKR_PORT=4001 cargo test --locked -p degenview --lib live_ibkr_history -- --ignored --nocapture
```
