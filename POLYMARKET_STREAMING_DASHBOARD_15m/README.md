# Polymarket Streaming Dashboard

FastAPI + React dashboard for the sibling BTC 15-minute trading stack. It has had no
container since 2026-12-03: `python manage.py start --native` in this folder serves it at
[127.0.0.1:5175](http://127.0.0.1:5175). Use the [operations runbook](../OPERATIONS.md) for service control,
rebuilds, persistent stops and verification. The [UI guide](DASHBOARD_GUIDE.md)
explains model and accounting displays.

The UI fits a 16:9 streaming frame and shows market/model probabilities, entry
thresholds, position state, trading windows, worker/model status and performance.

## Configuration and view selection

Copy missing configuration from [.env.example](.env.example) to `.env`.

- `MODE=live` selects live state and trades even when the live worker is stale.
- `MODE=dry_run` selects the grid. The strategy mirror is resolved from canonical
  live parameters, with `DEFAULT_INSTANCE_ID` only a fallback.
- Dry/live alternation is opt-in and saved in the browser. Reconnection restores
  the selected source and instance.
- `DASHBOARD_API_TOKEN` optionally protects data HTTP routes and WebSocket access.
  Keep the default localhost binding. A browser token can be stored as
  `dashboardApiToken` in local storage; do not bake a secret into a public bundle.

## Data and permissions

Collectors own change detection and publish cached snapshots. HTTP/WebSocket
consumers never consume another client's pending update. Atomic CSV corrections
produce an accounting reset; congestion closes a slow WebSocket so reconnection
loads a complete snapshot.

Live cash and precise realized PnL come from `15m_live_state.json`. Recorded
account-equity history comes from `15m_live_equity.csv`, preserving timestamps and
cash adjustments. Paper equity accumulates realized PnL. Neither cash changes nor
an old chart value establish a trading profit or authorize financial repair.
