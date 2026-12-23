"""Dispatch helpers for the grid search execution modes."""

from __future__ import annotations

import hashlib
import random

from scripts.trader.config import GridConfig
from scripts.trader.data_feed import TickData
from scripts.trader.grid_diagnostics import GridEntryDiagnostic
from scripts.trader.order_book import MutableOrderBook
from scripts.trader.position import TradeEvent
from scripts.trader.trader import PaperInstance


def _phase_instances(
    instances: list[PaperInstance],
    tick: TickData,
    phase: str,
    capacity_seed: int,
    predicate=None,
) -> list[PaperInstance]:
    pool = [inst for inst in instances if predicate(inst)] if predicate else list(instances)
    key = f"{capacity_seed}:{tick.market_id}:{tick.timestamp.isoformat()}:{phase}"
    seed = int(hashlib.sha256(key.encode("utf-8")).hexdigest()[:16], 16)
    rng = random.Random(seed)
    rng.shuffle(pool)
    return pool


def _log_refused_mirror_edge(mirror, tick, config, diagnostics) -> None:
    """One line when the mirrored instance had an edge but the tick's inputs were refused.

    A refused tick carries no signals, so without this nothing records why no entry followed."""
    signal = (tick.refused_signal_index or {}).get(str(mirror.id))
    if (signal is None or mirror.position is not None or mirror.staged_entry is not None
            or tick.elapsed_seconds < config.no_trade_first_seconds
            or tick.time_remaining_seconds <= config.no_trade_last_seconds):
        return
    ages = {
        name: round((tick.timestamp - at).total_seconds(), 3)
        for name, at in (("prob_age_s", tick.probability_evaluated_at), ("spot_age_s", tick.probability_spot_observed_at))
        if at is not None
    }
    mirror._append_entry_diagnostic(diagnostics, tick, signal, rejection_reason=tick.input_reason,
                                    rejection_details={**ages, "prob_source": tick.prob_source})


def _tag(events: list[TradeEvent], liquidity_mode: str) -> list[TradeEvent]:
    for event in events:
        event.liquidity_mode = liquidity_mode
    return events


def dispatch_grid_tick(
    instances: list[PaperInstance],
    tick: TickData,
    config: GridConfig,
    diagnostics: list[GridEntryDiagnostic] | None = None,
    mirror_instance_id: int | None = None,
) -> list[TradeEvent]:
    """Dispatch one shared tick for independent or capacity-aware execution."""
    mirror = next((i for i in instances if i.id == mirror_instance_id), None) if mirror_instance_id is not None else None
    if mirror is not None and diagnostics is not None:
        _log_refused_mirror_edge(mirror, tick, config, diagnostics)
    if config.liquidity_mode != "capacity_aware":
        events: list[TradeEvent] = []
        # Live copies this instance: judge it first, while the prices are newest. From September to
        # December 2026 the inputs went over 2 s old before the loop reached it, and it never traded.
        # Instances do not share liquidity here, so the order changes no result.
        for inst in ([mirror] if mirror is not None else []) + [i for i in instances if i is not mirror]:
            events.extend(inst.on_tick(tick, diagnostics=diagnostics))
        return _tag(events, config.liquidity_mode)

    events: list[TradeEvent] = []

    for inst in _phase_instances(instances, tick, "transition", config.capacity_seed):
        event = inst.handle_market_transition(tick)
        if event:
            events.append(event)

    if tick.settlement_pending or tick.is_expired or tick.spot_price <= 0:
        return _tag(events, config.liquidity_mode)

    up_current = MutableOrderBook.from_snapshot(tick.up_order_book)
    up_delayed = MutableOrderBook.from_snapshot(tick.up_order_book_delayed or tick.up_order_book)
    down_current = MutableOrderBook.from_snapshot(tick.down_order_book)
    down_delayed = MutableOrderBook.from_snapshot(tick.down_order_book_delayed or tick.down_order_book)

    for inst in _phase_instances(
        instances,
        tick,
        "exit",
        config.capacity_seed,
        predicate=lambda item: item.position is not None,
    ):
        event = inst.try_exit(
            tick,
            up_current,
            up_delayed,
            down_current,
            down_delayed,
            consume_liquidity=True,
        )
        if event:
            events.append(event)

    for inst in _phase_instances(
        instances,
        tick,
        "entry",
        config.capacity_seed,
        predicate=lambda item: item.position is None,
    ):
        event = inst.try_entry(
            tick,
            up_current,
            up_delayed,
            down_current,
            down_delayed,
            consume_liquidity=True,
            diagnostics=diagnostics,
        )
        if event:
            events.append(event)

    return _tag(events, config.liquidity_mode)
