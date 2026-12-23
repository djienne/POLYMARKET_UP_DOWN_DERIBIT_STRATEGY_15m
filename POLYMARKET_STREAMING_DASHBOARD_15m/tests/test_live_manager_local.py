import live_manager
import pytest
from scripts.live_runtime_state import desired_live_running, latch_live_stop, safety_stop_active


def test_local_start_uses_only_local_docker(tmp_path, monkeypatch):
    calls: list[list[str]] = []
    monkeypatch.setattr(live_manager, "RESULTS_DIR", tmp_path)
    monkeypatch.setattr(live_manager, "LOCATION_PATH", tmp_path / ".live_location")
    monkeypatch.setattr(live_manager, "_docker_compose", lambda args: calls.append(args))

    live_manager.switch_local()

    assert calls == [["--profile", "local-live", "up", "-d", "live"]]
    assert (tmp_path / ".live_location").read_text(encoding="ascii") == "local"


def test_live_stop_persists_intent_before_docker_stop(tmp_path, monkeypatch):
    monkeypatch.setattr(live_manager, "RESULTS_DIR", tmp_path)
    monkeypatch.setattr(live_manager, "LOCATION_PATH", tmp_path / ".live_location")
    calls = []

    def stop():
        assert not desired_live_running(tmp_path)
        assert (tmp_path / ".live_desired.json").exists()
        calls.append("stop")

    monkeypatch.setattr(live_manager, "stop_local_live", stop)
    live_manager.switch_stop()
    assert calls == ["stop"]


def test_live_resume_requires_acknowledgment_and_preserves_diagnosis(tmp_path, monkeypatch):
    monkeypatch.setattr(live_manager, "RESULTS_DIR", tmp_path)
    monkeypatch.setattr(live_manager, "LOCATION_PATH", tmp_path / ".live_location")
    calls = []
    monkeypatch.setattr(live_manager, "start_local_live", lambda: calls.append("start"))
    latch_live_stop(tmp_path, "test fault")
    with pytest.raises(RuntimeError, match="acknowledge"):
        live_manager.switch_local()
    assert not calls and safety_stop_active(tmp_path)
    live_manager.switch_local(acknowledge_safety_stop=True)
    assert calls == ["start"]
    assert desired_live_running(tmp_path)
    assert not safety_stop_active(tmp_path)
    assert list((tmp_path / "diagnostics").glob("live_watchdog_acknowledged_*.txt"))
