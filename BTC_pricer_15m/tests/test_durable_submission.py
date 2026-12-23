"""Exercise signed submission, durable state and restart recovery without networking."""
from datetime import datetime, timedelta, timezone
from dataclasses import replace
from decimal import Decimal
import json
import threading

import pytest
from requests.exceptions import ReadTimeout

from py_clob_client_v2 import OrderArgs, OrderType, PartialCreateOrderOptions, Side
from py_clob_client_v2.config import get_contract_config
from py_clob_client_v2.order_utils import ExchangeOrderBuilderV2
from py_clob_client_v2.order_utils.model.order_data_v2 import OrderDataV2
from py_clob_client_v2.signer import Signer

from scripts.trader.executor_live import LiveExecutor
from scripts.trader.executor import CancelResult, OrderResult
from scripts.trader.position import TradeResult
from scripts.trader.state import StateManager
from tests.conftest import make_tick
from tests.test_live_trader_safety import _trader, _LiveExec

_REAL_IS_PROTOCOL_V2 = LiveExecutor._is_protocol_v2  # conftest stubs the network lookup

# Public fixture key; never a user wallet. The transport below cannot send HTTP.
FIXTURE_KEY = "0x" + "01" * 32


class SignedTransport:
    def __init__(self, state_path):
        self.signer = Signer(FIXTURE_KEY, 137)
        self.state_path = state_path
        self.posts = []
        self.balance = 0.0
        self.status = None
        self.salt = 12345

    def get_tick_size(self, token_id):
        return "0.01"

    def get_neg_risk(self, token_id):
        return False

    def create_order(self, args, options=None):
        builder = ExchangeOrderBuilderV2(
            get_contract_config(137).exchange_v2, 137, self.signer,
            generate_salt=lambda: self.salt,
        )
        q, p = Decimal(str(args.size)), Decimal(str(args.price))
        return builder.build_signed_order(OrderDataV2(
            maker=self.signer.address(), signer=self.signer.address(),
            tokenId=args.token_id, makerAmount=str(int(q * p * 1_000_000)),
            takerAmount=str(int(q * 1_000_000)), side=0, signatureType=0,
            timestamp="1788595200000",
        ))

    def post_order(self, signed, order_type):
        # The durable intent must already be readable before the venue receives
        # anything. Read the actual exported state, not a captured callback arg.
        pending = json.loads(self.state_path.read_text())["pending_entry"]
        assert pending["submission_state"] == "submitting"
        assert pending["submitted_order_hash"].startswith("0x")
        assert "signature" not in json.dumps(pending)
        self.posts.append((signed, pending["order_id"]))
        raise ReadTimeout("fixture venue accepted order, but response was lost")


def make_trader(tmp_path):
    executor = LiveExecutor(private_key=FIXTURE_KEY)
    trader = _trader(
        tmp_path, executor=executor,
        clob_health_gate_enabled=False, availability_ledger_enabled=False,
        persistence_backend="sqlite", live_sqlite_db_file=tmp_path / "live.sqlite",
    )
    transport = SignedTransport(trader.config.live_state_file)
    executor._client = transport
    executor._initialized = True
    executor._config = trader.config
    executor.get_usdc_balance = lambda: 100.0
    executor.get_position = lambda *a, **k: transport.balance
    executor.get_order_status = lambda order_id: transport.status
    executor.get_trades = lambda *a, **k: []
    executor.get_open_orders = lambda **k: []
    trader._record_clob_order_outcome = lambda result: None
    tick = make_tick(prob_above=0.99, prob_below=0.01, poly_prob_up=0.55)
    trader.state.current_market = {
        "market_id": tick.market_id, "title": "Fixture market",
        "reference_price": tick.barrier,
    }
    opportunity = {"direction": "UP", "token_id": "123", "model_prob": 0.99,
                   "polymarket_prob": 0.55, "tick": tick}
    return trader, transport, opportunity


def test_accepted_timeout_is_one_submission_and_survives_restart(tmp_path):
    trader, venue, opportunity = make_trader(tmp_path)
    result = trader.execute_entry(opportunity)
    assert result.ambiguous
    assert len(venue.posts) == 1
    assert trader.state.pending_entry["submitted_order_hash"] == venue.posts[0][1]
    assert trader.state.open_positions == []

    restored = StateManager(trader.config)
    assert restored.load()
    trader.state = restored
    # Unknown order status plus zero current balance does NOT prove no order.
    trader._reconcile_pending_entry()
    assert trader.state.pending_entry is not None
    again = trader.execute_entry(opportunity)
    assert again.rejection_reason == "pending_entry_unresolved"
    assert len(venue.posts) == 1


def test_signed_order_identity_is_stable_and_changes_with_salt(tmp_path):
    trader, venue, _ = make_trader(tmp_path)
    options = PartialCreateOrderOptions(tick_size="0.01", neg_risk=False)
    args = OrderArgs(token_id="123", price=0.55, size=10.0, side=Side.BUY)
    signed = venue.create_order(args, options)
    order_id = trader.executor._signed_order_id(signed, options)
    # Independently recover the signer from the signed EIP-712 message. This
    # protects the actual SDK/signature boundary, which cancellation tests mock.
    from eth_account import Account
    from eth_account.messages import encode_typed_data
    builder = ExchangeOrderBuilderV2(get_contract_config(137).exchange_v2, 137, venue.signer)
    message = encode_typed_data(full_message=builder.build_order_typed_data(signed))
    from eth_utils import keccak
    assert order_id == "0x" + keccak(b"\x19" + message.version + message.header + message.body).hex()
    assert Account.recover_message(message, signature=signed.signature) == venue.signer.address()
    venue.salt += 1
    assert trader.executor._signed_order_id(venue.create_order(args, options), options) != order_id


def test_persistence_failure_prevents_any_post(tmp_path, monkeypatch):
    trader, venue, opportunity = make_trader(tmp_path)
    def failed_save():
        raise OSError("fixture disk unavailable")
    monkeypatch.setattr(trader.state, "save", failed_save)
    with pytest.raises(OSError, match="disk unavailable"):
        trader.execute_entry(opportunity)
    assert venue.posts == []


def test_pending_without_returned_order_id_blocks_new_exposure(tmp_path):
    trader, venue, opportunity = make_trader(tmp_path)
    trader.state.pending_entry = {
        "token_id": "123", "order_id": None, "reason": "legacy_unknown_submission",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    trader.state.save()
    trader._reconcile_pending_entry()
    assert trader.state.pending_entry is not None
    assert trader.execute_entry(opportunity).rejection_reason == "pending_entry_unresolved"
    assert venue.posts == []


def test_partial_timeout_is_not_adopted_until_residual_cancelled(tmp_path, monkeypatch):
    trader, venue, opportunity = make_trader(tmp_path)
    trader.execute_entry(opportunity)
    venue.balance = 6.0
    venue.status = {"status": "live", "size_matched": "6", "original_size": "10", "price": "0.55"}
    monkeypatch.setattr(trader.executor, "cancel_order_detailed", lambda _: CancelResult(success=False))
    trader._reconcile_pending_entry()
    assert trader.state.pending_entry is not None
    assert trader.state.open_positions == []

    def cancel(_):
        venue.status["status"] = "cancelled"
        return CancelResult(success=True)
    monkeypatch.setattr(trader.executor, "cancel_order_detailed", cancel)
    monkeypatch.setattr(trader, "_place_backup_tp_order", lambda *a, **k: None)
    trader.executor._post_cancel_reconcile_seconds = 0
    trader._reconcile_pending_entry()
    assert trader.state.pending_entry is None
    assert trader.state.open_positions[0].shares == 6.0
    assert trader.state.open_positions[0].cost_basis == pytest.approx(3.30)
    assert trader.state.last_entered_market_id == opportunity["tick"].market_id
    assert len(venue.posts) == 1


def test_stale_cancel_rechecks_late_fill_instead_of_discarding_it(tmp_path, monkeypatch):
    trader, venue, opportunity = make_trader(tmp_path)
    trader.execute_entry(opportunity)
    trader.config.pending_entry_max_age_seconds = 1
    trader.state.pending_entry["created_at"] = (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat()
    venue.status = {"status": "live", "size_matched": "0", "price": "0.55"}
    def cancel(_):
        venue.balance = 6.0
        venue.status = {"status": "cancelled", "size_matched": "6", "price": "0.55"}
        return CancelResult(success=True)
    monkeypatch.setattr(trader.executor, "cancel_order_detailed", cancel)
    monkeypatch.setattr(trader, "_place_backup_tp_order", lambda *a, **k: None)
    trader.executor._post_cancel_reconcile_seconds = 0
    trader._reconcile_pending_entry()
    assert trader.state.pending_entry is None
    assert trader.state.open_positions[0].shares == 6.0
    assert len(venue.posts) == 1


def test_order_the_venue_never_received_stops_blocking_entries(tmp_path, monkeypatch):
    trader, venue, opportunity = make_trader(tmp_path)
    trader.execute_entry(opportunity)
    monkeypatch.setattr(trader.executor, "cancel_order_detailed",
                        lambda _: CancelResult(success=False, terminal_absent=True, reason="order can't be found"))
    trader.executor._post_cancel_reconcile_seconds = 0
    trader._reconcile_pending_entry()
    assert trader.state.pending_entry is not None  # too early to call it lost
    trader.state.pending_entry["created_at"] = (datetime.now(timezone.utc) - timedelta(seconds=121)).isoformat()
    trader._reconcile_pending_entry()
    assert trader.state.pending_entry is None


def test_buy_found_resting_is_cancelled_after_its_fill_window(tmp_path, monkeypatch):
    trader, venue, opportunity = make_trader(tmp_path)
    trader.execute_entry(opportunity)
    venue.status = {"status": "live", "size_matched": "0", "price": "0.55"}
    cancelled = []
    monkeypatch.setattr(trader.executor, "cancel_order_detailed",
                        lambda order_id: cancelled.append(order_id) or CancelResult(success=False))
    trader.state.pending_entry["created_at"] = (datetime.now(timezone.utc) - timedelta(seconds=3)).isoformat()
    trader._reconcile_pending_entry()
    assert len(cancelled) == 1


def test_late_cancel_confirmation_is_not_ambiguous(tmp_path):
    trader, venue, _ = make_trader(tmp_path)
    executor = trader.executor
    executor._post_cancel_reconcile_seconds, executor._post_cancel_reconcile_poll_seconds = 0.2, 0.01
    answers = iter([{"status": "live"}, {"status": "cancelled"}])
    last = {}
    executor.get_order_status = lambda _: last.update(next(answers, {})) or dict(last)
    executor.get_position = lambda *a, **k: 0.0
    executor.get_trades = lambda *a, **k: []
    assert executor._post_cancel_buy_reconcile(
        order_id="0x1", token_id="123", fallback_price=0.55, pre_balance=0.0) is None


@pytest.mark.parametrize("slow_stage", ["sign", "persist"])
@pytest.mark.parametrize("remaining, expected_posts", [(180.25, 0), (181.25, 1)])
def test_submission_window_rechecked_after_signing_and_persistence(tmp_path, monkeypatch, slow_stage, remaining, expected_posts):
    trader, venue, opportunity = make_trader(tmp_path)
    base = datetime.now(timezone.utc)
    elapsed = [0.0]
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return base + timedelta(seconds=elapsed[0])
    monkeypatch.setattr("scripts.trader.single_trader.datetime", Clock)
    monkeypatch.setattr("scripts.trader.contracts.datetime", Clock)
    opportunity["tick"] = replace(
        opportunity["tick"], payoff_kind="chainlink_twap_60s",
        contract_supported=True, fee_schedule={"enabled": False},
        barrier_source="chainlink_twap", barrier_confirmed=True,
        up_token_id="123", down_token_id="456",
        probability_evaluated_at=base, probability_spot_observed_at=base,
        market_end_time=base + timedelta(seconds=remaining),
        time_remaining_seconds=remaining, elapsed_seconds=900 - remaining,
    )
    original_sign = venue.create_order
    def slow_sign(*args, **kwargs):
        signed = original_sign(*args, **kwargs)
        elapsed[0] = 0.75  # Still fresh, but now inside the prohibited final180s.
        return signed
    if slow_stage == "sign":
        monkeypatch.setattr(venue, "create_order", slow_sign)
    else:
        original_save = trader.state.save
        def slow_save():
            original_save()
            elapsed[0] = 0.75
        monkeypatch.setattr(trader.state, "save", slow_save)
    result = trader.execute_entry(opportunity)
    assert not result.entered
    assert len(venue.posts) == expected_posts, result


def test_deployment_pause_blocks_only_new_entries(tmp_path):
    trader, venue, opportunity = make_trader(tmp_path)
    (tmp_path / ".entries_paused").write_text("deployment")
    assert trader.execute_entry(opportunity).rejection_reason == "entries_paused"
    assert venue.posts == []
    # Existing-position settlement remains callable and is not behind this gate.
    from tests.test_live_trader_safety import _position
    position = _position()
    trader.state.add_position(position)
    trader._get_settlement_service().settle_position_at_final(position, 82900, "fixture")
    assert not trader.state.open_positions
    assert trader.state.closed_positions[-1].result == TradeResult.LOSS_EXPIRY


def test_modern_small_fill_remains_a_position_until_authoritative_resolution(tmp_path, monkeypatch):
    executor = _LiveExec(OrderResult(success=True, order_id="small-filled", shares_filled=1,
                                   avg_fill_price=0.55, total_cost=0.55))
    executor.positions["123"] = 1.0
    trader = _trader(tmp_path, executor, clob_health_gate_enabled=False, availability_ledger_enabled=False)
    now = datetime.now(timezone.utc)
    contract = {"payoff_kind": "chainlink_twap_60s", "averaging_window_seconds": 60,
                "condition_id": "fixture-condition", "outcome_token_ids": {"UP": "123", "DOWN": "456"},
                "fee_schedule": {"enabled": False}, "supported": True}
    tick = replace(make_tick(prob_above=0.99, prob_below=0.01),
                   payoff_kind="chainlink_twap_60s", contract_supported=True,
                   fee_schedule={"enabled": False}, contract_metadata=contract,
                   up_token_id="123", down_token_id="456",
                   probability_evaluated_at=now, probability_spot_observed_at=now,
                   barrier_source="chainlink_twap", barrier_confirmed=True,
                   market_end_time=now + timedelta(seconds=600))
    trader.state.current_market = {"market_id": tick.market_id, "reference_price": tick.barrier}
    monkeypatch.setattr(trader, "_record_clob_order_outcome", lambda result: None)
    attempt = trader.execute_entry({"direction": "UP", "token_id": "123", "tick": tick,
                                    "model_prob": 0.99, "polymarket_prob": 0.55})
    assert attempt.position is not None
    position = attempt.position
    assert position.shares == 1.0 and position.pending_settlement
    assert trader.state.pending_entry is None
    assert not position.tp_order_id
    service = trader._get_settlement_service()
    monkeypatch.setattr(service, "resolve_position_payout", lambda *args: (1.0, "fixture_resolved_payout"))
    assert service.attempt_settlement(position)
    assert not trader.state.open_positions
    trade = trader.state.closed_positions[-1]
    assert trade.proceeds == 1.0 and trade.pnl == pytest.approx(0.45)
    assert trade.final_btc_price is None


@pytest.mark.parametrize("requested_token, expected_posts", [("wrong-contract", 0), ("123", 1)])
def test_modern_order_token_is_bound_to_the_verified_tick(tmp_path, requested_token, expected_posts):
    trader, venue, opportunity = make_trader(tmp_path)
    now = datetime.now(timezone.utc)
    opportunity["token_id"] = requested_token
    opportunity["tick"] = replace(
        opportunity["tick"], payoff_kind="chainlink_twap_60s", contract_supported=True,
        fee_schedule={"enabled": False}, barrier_source="chainlink_twap", barrier_confirmed=True,
        up_token_id="123", down_token_id="456", probability_evaluated_at=now,
        probability_spot_observed_at=now, market_end_time=now + timedelta(seconds=600),
    )
    result = trader.execute_entry(opportunity)
    assert len(venue.posts) == expected_posts
    if not expected_posts:
        assert result.rejection_reason == "token_contract_mismatch"


def _held_entry_permit(trader):
    permit = threading.Event()
    permit.set()  # main.run_trader sets it once the live lease is held
    trader.set_entry_permit(permit)
    return permit


def test_lease_lost_while_entry_is_in_flight_never_posts(tmp_path, monkeypatch):
    # Lease renewal fails on its own thread while the main loop is between the
    # entry gates and the POST: the pre-POST check must refuse.
    trader, venue, opportunity = make_trader(tmp_path)
    permit = _held_entry_permit(trader)
    original_sign = venue.create_order
    def sign_then_lose_lease(*args, **kwargs):
        signed = original_sign(*args, **kwargs)
        permit.clear()
        return signed
    monkeypatch.setattr(venue, "create_order", sign_then_lose_lease)
    result = trader.execute_entry(opportunity)
    assert not result.entered
    assert venue.posts == []
    assert trader.state.pending_entry is None
    assert trader.execute_entry(opportunity).rejection_reason == "entry_permit_revoked"


def test_rejected_post_is_not_sent_again_with_the_same_tick(tmp_path, monkeypatch):
    trader, venue, opportunity = make_trader(tmp_path)
    def explicit_rejection(signed, order_type):
        venue.posts.append((signed, None))
        return {"success": False, "errorMsg": "fixture: order not matched"}
    monkeypatch.setattr(venue, "post_order", explicit_rejection)
    assert not trader.execute_entry(opportunity).entered
    assert len(venue.posts) == 1
    assert trader.state.pending_entry is None


@pytest.mark.parametrize("version", ["v2", "v1"])
def test_order_is_signed_for_the_exchange_of_its_protocol_version(monkeypatch, version):
    """Protocol V2 markets (since 2026-12-01) refuse Exchange V2 signatures as invalid."""
    from eth_account import Account
    from eth_account.messages import encode_typed_data
    from py_clob_client_v2 import ClobClient

    monkeypatch.setattr(LiveExecutor, "_is_protocol_v2", _REAL_IS_PROTOCOL_V2)
    client = ClobClient("https://clob.polymarket.com", key=FIXTURE_KEY, chain_id=137, signature_type=1, funder="0x" + "33" * 20)
    balance_params = []

    def get(url, headers=None, params=None):
        if "/clob-markets/" in url:
            return {"t": [{"t": "123", "o": "Up"}], "mts": 0.01, "v": version}
        if url.endswith("/version"):
            return {"version": 2}
        balance_params.append(params)
        return {"balance": "7000000"}

    monkeypatch.setattr(client, "_get", get)
    monkeypatch.setattr(client, "_l2_headers", lambda *a, **k: {})
    monkeypatch.setattr("requests.get", lambda url, timeout: type("R", (), {
        "raise_for_status": lambda self: None, "json": lambda self: {"condition_id": "0xabc"}})())
    executor = LiveExecutor(private_key=FIXTURE_KEY)
    executor._client, executor._initialized = client, True

    options = executor._order_options("123")
    signed = client.create_order(OrderArgs(token_id="123", price=0.55, size=10, side=Side.BUY), options=options)
    exchange, domain_version = {
        "v2": ("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa", "3"),
        "v1": ("0xE111180000d2663C0091e4f400237545B87B996B", "2"),
    }[version]
    typed = ExchangeOrderBuilderV2(exchange, 137, client.signer, domain_version=domain_version).build_order_typed_data(signed)
    assert typed["domain"] == {"name": "Polymarket CTF Exchange", "version": domain_version, "chainId": 137, "verifyingContract": exchange}
    assert Account.recover_message(encode_typed_data(full_message=typed), signature=signed.signature) == client.signer.address()
    assert executor._signed_order_id(signed, options) == ExchangeOrderBuilderV2(
        exchange, 137, client.signer, domain_version=domain_version).build_order_hash(typed)
    assert executor.get_position("123", strict=True) == 7.0
    assert balance_params[-1]["asset_type"] == ("CONDITIONAL-V2" if version == "v2" else "CONDITIONAL")


def test_unknown_protocol_version_stops_the_order(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr("requests.get", lambda url, timeout: SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: {"condition_id": "0xabc"}))
    executor = LiveExecutor(private_key=FIXTURE_KEY)
    executor._client = SimpleNamespace(get_clob_market_info=lambda condition_id: {"v": "v3"})
    with pytest.raises(RuntimeError, match="v3"):
        _REAL_IS_PROTOCOL_V2(executor, "123")
