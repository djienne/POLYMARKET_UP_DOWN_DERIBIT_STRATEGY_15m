# Agent Notes

## Scope and sources

- `BTC_pricer_15m/`: calc, grid, live, market data and persistence.
- `POLYMARKET_STREAMING_DASHBOARD_15m/`: dashboard source, native use only (no container).
- [OPERATIONS.md](OPERATIONS.md) is the runbook. `BTC_pricer_15m/config.yaml` is
  canonical configuration; `BTC_pricer_15m/scripts/stack_services.py` defines the six services.
- Preserve concurrent edits, live history and old experiment evidence. Never
  persist credentials or treat a historical account balance as current authority.

## Docker verification

Run builds, tests, smoke checks and runtime verification through Docker from
`BTC_pricer_15m/`. Do not use native Windows pytest/npm runs as verification.
After every code change, rebuild and run the full suite:

```powershell
docker compose --profile local-live build
docker run --rm --cpus 8 --network none -e OPENBLAS_NUM_THREADS=1 -e NUMBA_NUM_THREADS=1 -v /app/results btc_pricer_15m-calc:latest sh -c "ls tests/test_*.py | xargs -P 8 -n 4 python -m pytest -q"
```

The suite takes about 16 s (exit code 0 means all passed). Every test must earn its place: it calls the bot's code and would fail if that code broke. No
network, no real pauses (`conftest.py` shortens `time.sleep`), no second test for the same rule.

Calc pytest includes mandatory pyflakes undefined-name checks. The anonymous
`/app/results` volume isolates tests from production history. Use isolated results/config paths for diagnostic
fixtures. Tests of mocks alone do not establish scientific correctness.

Before considering a code change complete, rebuild/recreate the full authorized
stack with `local-live`, then verify actual runtime progress. Root
`python .\manage.py restart --build` explicitly includes live. Preserve stopped
intent and unresolved safety latches; never acknowledge a fault to bypass a gate.

## Runtime and dashboard

Root `manage.py` manages `redis spot calc grid live watchdog`
and tries to start Docker Desktop on Windows. The `dashboard` and `docker-logs`
containers were removed on 2026-12-03 (user); the dashboard-folder
`manage.py start --native` still runs the dashboard natively on
[127.0.0.1:5175](http://127.0.0.1:5175).

`.live_desired.json` is persistent live intent. The watchdog safety trigger is
an independent latch requiring `--acknowledge-safety-stop` after diagnosis.
The 12-hour stack maintenance marker does not expire live intent or safety.
Use managers to stop live; a raw container stop does not record operator intent.
The reactive watchdog records a hold before stopping live. The recovery watchdog
respects both holds and dependency health; it does not repair running unhealthy
workers or create missing containers.

In `MODE=live`, retain live account data regardless of liveness. Paper selection
uses `MODE=dry_run` or explicit view selection. Each trader's own lock heartbeat
proves loop progress; shared model freshness is a separate status. Collectors own
change detection and event publication; HTTP/WebSocket snapshots read their cache.
Dashboard never receives a Docker socket; its internal logs adapter only exposes
fixed-container model probability lines.

## Strategy: what is measured

- The rule is strict on purpose: the price must be at least 0.55 and the model far
  above it, which gives about two entries every three days. A day without a trade is normal. To tell
  "quiet" from "broken", use `HELPERS/fleet_health.ps1` (its order rows ask the venue).
- Real money runs on the free price (`accept_gmx_spot_for_entry`), because the paid
  Chainlink feed is not worth it here.
- Test any setting on the recorded ticks with `BTC_pricer_15m/scripts/dev/replay.py`
  (14 s for a month; its header lists the traps that once gave a fake 98% win rate).
- Replay from 5 September to 23 December 2026, fees and real offers included: the old
  live settings lost 4.1% per trade (95% range -12.8 to +5.1, 53 trades). The settings
  used since 23 December 2026 (floor 0.55, stop-loss 20%, entries from 120 s) made +1.6%
  (-2.7 to +6.3, 67 trades), and -0.6% if every fill is 1 cent worse. **No proven profit.**
- Settings picked on past months only made +2.4% +/- 5.0% in the next month (34 trades).
  The market price forecasts better than our model in every month (error 0.1900 against
  0.1951), and the model adds nothing once the price is known (weight 0.01 +/- 0.10).
- If a change is wanted, the next one to test is a floor of 0.85: +4.5% on 48 trades, and
  the daily bot also does best there. It needs its own paper variant first, because
  live only follows a paper twin with the same settings.
- Paper enters only if the edge survives a price 2 cents worse, and live follows paper. The
  replay copies this (`--margin`). Checked against paper on 23 December: 168 entries to
  paper's 180, 138 the same. When you change the replay, compare both ways: entries it
  misses and entries it invents.
- `results/15m_live_tick_eval.current*.csv[.gz]` is the only tick record, one row per live
  tick, compressed every 64 MB. The replay depends on it: keep it, and do not add a second
  log of the same prices.
- "Taken in the replay but not live?": `BTC_pricer_15m/scripts/dev/why_missed.py --since DATE`
  prints one line per market with what replay, paper and live did, and why. "NO REASON FOUND" is a logging bug.
  The timing of a real entry is in `results/15m_mirror_signal_audit.csv`, stage `decision`.
- Since experiment v6, grid and live price calc's surface again at the newest BTC spot on every tick
  (`prob_source` = `twap_local`), and live once more right before it sends an order. The tick log keeps
  calc's own number next to it (`event_prob_up`) and the surface, so both can be compared and recomputed.
- An entry refused because its price or probability is over 2 s old is tried again on the
  next tick. Raising the 2 s limit measured worse.

## Scientific/accounting boundaries

Calibration schema v5 carries payoff, market fee/contract metadata and input
observation times. The 60-second-average SSVI forecast is approximate, not exact
oracle replication. Unknown contracts/fees and stale probabilities block entries.
Resolved token payouts determine expiry PnL; do not fabricate a final BTC price
or use next-market strikes as settlement ground truth.

The current grid has 1296 combinations and experiment `twap_v6_20261223`. Do not
mix legacy terminal-payoff results into it. Compare live with its exact parameter
mirror or live-shadow; resolve the mirror from current config rather than a
historical instance number. Entries are blocked in the first 120 and final 180 seconds.

Keep cash, realized trading PnL and dated account equity distinct. Reconcile against
authenticated account evidence before modifying live records. `pnl_mean_to_sd`
is an unannualized per-trade statistic; complete historical drawdown and current
worker health are separate from profitability or scientific validity.
