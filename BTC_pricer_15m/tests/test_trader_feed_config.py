"""The live trader's SharedDataFeed must not take paper-only knobs from grid:.

2026-12-21: a grid: "paper trial" of entry_event_wait_seconds ran in the
real-money trader because main.run_trader built its feed from the grid section.
"""
from __future__ import annotations

from pathlib import Path

import yaml

from scripts.trader.config import GridConfig, TraderConfig, trader_feed_config
from scripts.trader.data_feed import _results_dir_from_config

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "config.yaml"

# Settings shared with the mirror on purpose, at today's effective values.
SHARED = {
    "no_trade_first_seconds": 120,
    "no_trade_last_seconds": 180,
    "tick_interval_seconds": 0,
    "market_scan_interval_seconds": 30,
    "settlement_wait_seconds": 20,
    "binance_sanity_check_enabled": True,
    "binance_sanity_tolerance_pct": 1.0,
}
# Paper-simulation knobs as the live process sees them (TraderConfig defaults:
# live: sets none of them). The recheck pause keeps live's ~1.5 s tick.
LIVE_PAPER_KNOBS = {
    "entry_event_wait_seconds": 0.0,
    "paper_recheck_delay_seconds": 1.0,
    "paper_delayed_book_slippage": 0.0,
}


def _live_feed(config_path: Path) -> GridConfig:
    return trader_feed_config(config_path, TraderConfig.from_json(config_path))


def _effective(cfg: GridConfig) -> dict:
    return {name: getattr(cfg, name) for name in (*SHARED, *LIVE_PAPER_KNOBS)}


def test_live_feed_effective_settings_from_real_config():
    feed = _live_feed(CONFIG)
    assert _effective(feed) == {**SHARED, **LIVE_PAPER_KNOBS}
    grid = GridConfig.from_json(CONFIG)
    assert {name: getattr(grid, name) for name in SHARED} == SHARED
    # Same results dir as the grid view the live feed used before.
    assert _results_dir_from_config(feed) == _results_dir_from_config(grid)


def test_grid_paper_trials_do_not_reach_the_live_feed(tmp_path):
    raw = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    raw["grid"]["entry_event_wait_seconds"] = 1.0
    raw["grid"]["paper_recheck_delay_seconds"] = 0.25
    raw["grid"]["paper_delayed_book_slippage"] = 0.05
    trial = tmp_path / "config.yaml"
    trial.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")

    assert _effective(_live_feed(trial)) == {**SHARED, **LIVE_PAPER_KNOBS}
    grid = GridConfig.from_json(trial)
    assert grid.entry_event_wait_seconds == 1.0
    assert grid.paper_recheck_delay_seconds == 0.25
    assert grid.paper_delayed_book_slippage == 0.05


def test_live_section_controls_the_live_feed_paper_knobs(tmp_path):
    raw = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    raw["live"]["paper_recheck_delay_seconds"] = 0.0
    trial = tmp_path / "config.yaml"
    trial.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")

    assert _live_feed(trial).paper_recheck_delay_seconds == 0.0
    assert GridConfig.from_json(trial).paper_recheck_delay_seconds == 1.0
