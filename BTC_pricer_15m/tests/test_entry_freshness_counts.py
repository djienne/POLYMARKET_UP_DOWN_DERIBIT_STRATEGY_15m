"""Entry-input freshness reports cover one market's entry window each."""
from __future__ import annotations

import logging
import re

from scripts.trader.data_feed import SharedDataFeed

# HELPERS/fleet_health.ps1 parses exactly this prefix.
FLEET_HEALTH = re.compile(r"entry input freshness: counts=\{([^}]+)\}")


def _feed(market_id: str) -> SharedDataFeed:
    feed = object.__new__(SharedDataFeed)
    feed._freshness_counts = {}
    feed._freshness_started_at = 0.0
    feed._freshness_market_id = None
    feed._freshness_spot_age_s = -1.0
    feed._current_market_id = market_id
    return feed


def _reports(caplog) -> list[str]:
    lines = [r.getMessage() for r in caplog.records if "entry input freshness" in r.getMessage()]
    caplog.clear()
    return lines


def test_partial_window_is_flushed_on_close_market_change_and_shutdown(caplog, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr("scripts.trader.data_feed.time.monotonic", lambda: clock[0])
    caplog.set_level(logging.INFO, logger="scripts.trader.data_feed")
    feed = _feed("m1")

    for reason in ("valid", "valid", "stale_probability_spot"):
        feed._record_entry_freshness(reason, counted=True, spot_age_s=1.25)
    assert _reports(caplog) == []  # no one-tick report as the window opens
    feed._record_entry_freshness("valid", counted=False, spot_age_s=0.5)  # final 180 s
    (line,) = _reports(caplog)
    assert line == ("entry input freshness: counts={'valid': 2, 'stale_probability_spot': 1} "
                    "consumer_spot_age_s=1.250 market=m1 flush=window_closed")
    assert FLEET_HEALTH.search(line).group(1) == "'valid': 2, 'stale_probability_spot': 1"

    # A 60 s interval still reports inside the window.
    feed._record_entry_freshness("valid", counted=True, spot_age_s=1.0)
    clock[0] += 60.0
    feed._record_entry_freshness("valid", counted=True, spot_age_s=1.0)
    assert _reports(caplog)[0].endswith("counts={'valid': 2} consumer_spot_age_s=1.000 market=m1 flush=interval")

    # Counts never merge into the next market's report.
    feed._record_entry_freshness("valid", counted=True, spot_age_s=1.0)
    feed._current_market_id = "m2"
    feed._record_entry_freshness("stale_probability", counted=True, spot_age_s=1.5)
    assert _reports(caplog) == [
        "entry input freshness: counts={'valid': 1} consumer_spot_age_s=1.000 market=m1 flush=market_changed"
    ]
    feed._flush_freshness_counts("shutdown")
    assert _reports(caplog) == [
        "entry input freshness: counts={'stale_probability': 1} consumer_spot_age_s=1.500 market=m2 flush=shutdown"
    ]
    feed._flush_freshness_counts("shutdown")
    assert _reports(caplog) == []
