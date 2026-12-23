"""Entries are judged on the newest BTC price: feed, live re-check before the POST, and their logs."""
import csv
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from scripts.dev import why_missed
from scripts.trader.contracts import entry_inputs_valid
from scripts.trader.grid_execution import dispatch_grid_tick
from scripts.trader.risk_engine import RiskEngine
from tests.test_durable_submission import make_trader
from tests.test_twap_pipeline import modern_feed

GMX = "ws_median(binance,kraken)+gmx"
SURFACE = {"rho": -0.107, "eta": 2.18, "lam": 0.39, "thetas": [8.968e-4, 2.7e-3], "ttms": [2.42e-3, 7.9e-3],
           "expiry_names": ["a", "b"]}


class Spot:
    def __init__(self, price, age_s=0.3, source=GMX):
        self.price, self.age_s, self.source = price, age_s, source

    def latest(self, max_age_s=None):
        if max_age_s is not None and self.age_s > max_age_s:
            return None
        return SimpleNamespace(price=self.price, source=self.source,
                               source_timestamp_ms=int((time.time() - self.age_s) * 1000))


def priced_feed(tmp_path, monkeypatch, *, spot, evaluated_age_s=0.0, event_source=GMX):
    """The pipeline feed with a real surface in the event, whose own spot is 1.5 s old."""
    feed, broker, event, _contract = modern_feed(tmp_path, monkeypatch)
    now = datetime.now(timezone.utc)
    event = replace(event, event_id=event.event_id + "s", spot_source=event_source,
                    terminal_payload={"smile_forward": 80_000.0, "ssvi_surface": {"surface_params": SURFACE}},
                    probability_evaluated_at_iso=(now - timedelta(seconds=evaluated_age_s)).isoformat(),
                    probability_spot_observed_at_iso=(now - timedelta(seconds=1.5)).isoformat())
    assert broker.publish(event)
    feed._local_eval_enabled, feed._spot_consumer = True, spot
    return feed, event


def test_tick_is_priced_on_the_newest_spot(tmp_path, monkeypatch):
    spot = Spot(80_000.0)
    feed, event = priced_feed(tmp_path, monkeypatch, spot=spot)
    level = feed.tick()
    spot.price = 80_100.0
    higher = feed.tick()
    assert (level.prob_source, higher.prob_source) == ("twap_local", "twap_local")
    assert level.prob_above == pytest.approx(0.5, abs=0.03) and higher.prob_above > level.prob_above + 0.1
    assert higher.spot_price == 80_100.0 and higher.prob_above + higher.prob_below == pytest.approx(1.0)
    # The age is that of the price itself, never "now".
    assert 0.2 < (higher.timestamp - higher.probability_spot_observed_at).total_seconds() < 1.0
    assert higher.probability_inputs["event_prob_up"] == event.prob_above
    assert higher.probability_inputs["event_id"] == event.event_id


@pytest.mark.parametrize("spot,evaluated_age_s,event_source", [
    (Spot(80_500.0, age_s=2.5), 0.0, GMX),                   # price too old
    (Spot(80_500.0, age_s=-5.0), 0.0, GMX),                  # price from the future
    (Spot(80_500.0, source="ws_median(binance)"), 0.0, GMX),  # live refuses this source, not the event's
    (None, 0.0, GMX),
])
def test_unusable_spot_keeps_the_published_number(tmp_path, monkeypatch, spot, evaluated_age_s, event_source):
    feed, event = priced_feed(tmp_path, monkeypatch, spot=spot, evaluated_age_s=evaluated_age_s, event_source=event_source)
    tick = feed.tick()
    assert (tick.prob_source, tick.prob_above) == ("twap_event", event.prob_above)


def test_stalled_calc_still_blocks_entries_and_says_why(tmp_path, monkeypatch):
    feed, _event = priced_feed(tmp_path, monkeypatch, spot=Spot(80_100.0), evaluated_age_s=2.5)
    tick = feed.tick()
    assert tick.entry_signals == () and tick.input_reason == "stale_probability"
    assert "0" in tick.refused_signal_index


def test_refresh_renews_an_old_tick_and_leaves_it_alone_without_a_price(tmp_path, monkeypatch):
    spot = Spot(80_100.0)
    feed, _event = priced_feed(tmp_path, monkeypatch, spot=spot)
    old = replace(feed.tick(), probability_spot_observed_at=datetime.now(timezone.utc) - timedelta(seconds=3))
    assert entry_inputs_valid(old) == (False, "stale_probability_spot")
    spot.price = 79_900.0
    renewed = feed.refresh_probability(old)
    assert entry_inputs_valid(renewed) == (True, "") and renewed.prob_above < 0.5 < old.prob_above
    feed._spot_consumer = None
    assert feed.refresh_probability(old) is old


@pytest.mark.parametrize("mirror,reads", [(True, 1), (False, 3)])
def test_mirror_entry_reads_the_book_once(mirror, reads):
    calls = []
    book = SimpleNamespace(asks=[(0.60, 100.0)])
    client = SimpleNamespace(fetch_order_book=lambda token: calls.append(token) or book,
                             simulate_market_buy=lambda b, usd: (usd / 0.60, 0.60, usd))
    config = SimpleNamespace(max_entry_price=0.95, live_recheck_delay_seconds=0.0, edge_alpha_up=1.0, edge_floor_up=0.5)
    engine = RiskEngine(config, client)
    engine.check_slippage("token", 6.0)
    price = engine.simulate_entry_recheck("token", 6.0, {"direction": "UP", "model_prob": 0.9, "mirror_controlled_entry": mirror})
    assert price == 0.60 and len(calls) == reads


def test_refused_edge_of_the_mirror_is_logged_once_and_mirror_goes_first():
    order, lines = [], []

    def instance(number):
        return SimpleNamespace(id=number, position=None, staged_entry=None,
                               on_tick=lambda tick, diagnostics=None: order.append(number) or [],
                               _append_entry_diagnostic=lambda d, tick, signal, **kw: lines.append((number, kw["rejection_reason"])))

    now = datetime.now(timezone.utc)
    tick = SimpleNamespace(refused_signal_index={"1": {"direction": "UP"}, "2": {"direction": "UP"}}, input_reason="stale_probability_spot",
                           timestamp=now, probability_evaluated_at=now, probability_spot_observed_at=now - timedelta(seconds=3),
                           elapsed_seconds=300.0, time_remaining_seconds=600.0, prob_source="twap_event")
    config = SimpleNamespace(liquidity_mode="independent", no_trade_first_seconds=120, no_trade_last_seconds=180)
    dispatch_grid_tick([instance(i) for i in range(4)], tick, config, diagnostics=[], mirror_instance_id=2)
    assert order == [2, 0, 1, 3] and lines == [(2, "stale_probability_spot")]


def test_why_missed_names_the_stale_input(tmp_path):
    market = "btc-updown-15m-1797989400"
    with (tmp_path / "15m_grid_entry_eval.current.csv").open("w", newline="") as f:
        w = csv.writer(f); w.writerow(["market_id", "instance_id", "entered", "rejection_reason"])
        w.writerows([[market, 839, 0, "stale_probability_spot"]] * 3 + [[market, 5, 0, "other"]])
    line, = why_missed.table({1797989400: 0.85}, why_missed.paper(tmp_path, 839, 0), why_missed.live(tmp_path, 0))
    assert line == (1797989400, "ENTERED 0.85", "stale_probability_spot x3", "no signal: paper did not enter")
    old = tmp_path / "archives" / "paper_old"; old.mkdir(parents=True)
    (old / "trades.csv").write_text(f"instance_id,event,market_id,entry_price\n839,ENTRY,{market},0.8\n")
    assert why_missed.paper(tmp_path, 839, 0)[0] == {1797989400: 0.8}


@pytest.mark.parametrize("newest_prob,posts", [(0.99, 1), (0.56, 0)])
def test_order_is_not_sent_when_the_newest_price_removed_the_edge(tmp_path, newest_prob, posts):
    trader, venue, opportunity = make_trader(tmp_path)
    now = datetime.now(timezone.utc)
    tick = replace(opportunity["tick"], payoff_kind="chainlink_twap_60s", contract_supported=True,
                   fee_schedule={"enabled": False}, barrier_source="chainlink_twap", barrier_confirmed=True,
                   up_token_id="123", down_token_id="456", probability_evaluated_at=now,
                   probability_spot_observed_at=now, market_end_time=now + timedelta(seconds=600))
    opportunity["tick"] = tick
    trader.refresh_probability = lambda t: replace(t, prob_above=newest_prob, prob_below=1 - newest_prob)
    result = trader.execute_entry(opportunity)
    assert len(venue.posts) == posts and not result.entered
    trace = trader._entry_trace
    assert trace["prob_up"] == newest_prob and trace["signed_s"] >= trace["book_checks_s"]
    assert ("before_post_s" in trace) == bool(posts)


def test_a_failing_refresh_or_log_never_breaks_the_entry_path(tmp_path):
    trader, _venue, opportunity = make_trader(tmp_path)

    def broken(*args, **kwargs):
        raise RuntimeError("fixture")

    trader.refresh_probability = trader._log_mirror_signal_audit = broken
    assert trader._with_newest_probability(opportunity["tick"]) is opportunity["tick"]
    trader._log_entry_decision(None, opportunity["tick"], SimpleNamespace(entered=True), datetime.now(timezone.utc), 1)
