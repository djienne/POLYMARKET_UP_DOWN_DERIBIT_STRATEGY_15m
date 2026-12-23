"""Local-Docker live-trader orchestration for BTC_pricer_15m.

All live controls operate on the local Docker Compose ``live`` service.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from manage import (
    BOT_ROOT,
    CommandResult,
    log,
)
from scripts.live_runtime_state import prepare_live_start, safety_stop_active, set_live_desired


_NO_WINDOW = 0x08000000 if os.name == "nt" else 0

ROOT = Path(__file__).resolve().parent
RESULTS_DIR = BOT_ROOT / "results"
LOCATION_PATH = RESULTS_DIR / ".live_location"

LIVE_CONTAINER = "btc_pricer_15m_live"


def _run(
    args,
    *,
    capture: bool = True,
    cwd=None,
    env=None,
) -> CommandResult:
    kwargs: dict = dict(
        text=True,
        capture_output=capture,
        cwd=str(cwd) if cwd else None,
        env=env,
    )
    if os.name == "nt":
        kwargs["creationflags"] = _NO_WINDOW
    completed = subprocess.run([str(a) for a in args], **kwargs)
    return CommandResult(
        returncode=completed.returncode,
        stdout=completed.stdout or "",
        stderr=completed.stderr or "",
    )


def _read_location_raw() -> str:
    try:
        return LOCATION_PATH.read_text(encoding="utf-8").strip()
    except OSError:
        return "stopped"


def set_location(kind: str) -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    LOCATION_PATH.write_text(kind, encoding="ascii")


def _docker_ps_names(filter_name: str) -> list[str]:
    result = _run(
        ["docker", "ps", "--filter", f"name={filter_name}", "--format", "{{.Names}}"],
        capture=True,
    )
    if result.returncode != 0:
        return []
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]


def local_live_running() -> bool:
    return LIVE_CONTAINER in _docker_ps_names(LIVE_CONTAINER)


def _docker_compose(args: list[str]) -> None:
    result = _run(["docker", "compose", *args], cwd=BOT_ROOT, capture=False)
    if result.returncode != 0:
        raise RuntimeError(
            f"docker compose {' '.join(args)} failed with exit code {result.returncode}"
        )


def start_local_live() -> None:
    _docker_compose(["--profile", "local-live", "up", "-d", "live"])


def stop_local_live() -> None:
    if local_live_running():
        _docker_compose(["--profile", "local-live", "stop", "live"])


def switch_stop() -> None:
    log("stopping LOCAL Docker live trader", prefix="live")
    set_live_desired(RESULTS_DIR, running=False, reason="manage.py live stop")
    stop_local_live()
    set_location("stopped")
    log("live is now STOPPED", prefix="live")


def switch_local(*, acknowledge_safety_stop: bool = False) -> None:
    log("starting LOCAL Docker live trader", prefix="live")
    prepare_live_start(RESULTS_DIR, acknowledge_safety_stop=acknowledge_safety_stop)
    start_local_live()
    set_location("local")
    log("LIVE is now LOCAL Docker", prefix="live")


def show_status() -> None:
    raw = _read_location_raw()
    print(f"location: {raw}", flush=True)
    print(f"safety hold:      {'yes' if safety_stop_active(RESULTS_DIR) else 'no'}", flush=True)
    try:
        local_up = "yes" if local_live_running() else "no"
    except Exception:
        local_up = "unknown"
    print(f"local docker:      {local_up}", flush=True)


def dispatch(live_args: list[str]) -> int:
    if not live_args:
        live_args = ["status"]
    cmd = live_args[0].lower()
    options = live_args[1:]
    if any(option != "--acknowledge-safety-stop" for option in options):
        log("unknown live option", prefix="live")
        return 2
    acknowledge = "--acknowledge-safety-stop" in options
    try:
        if cmd == "status":
            show_status()
            return 0
        if cmd in {"local", "start"}:
            switch_local(acknowledge_safety_stop=acknowledge)
            return 0
        if cmd == "restart":
            switch_stop()
            switch_local(acknowledge_safety_stop=acknowledge)
            return 0
        if cmd == "stop":
            switch_stop()
            return 0
        log("unknown live command. Use: status | local | start | restart | stop", prefix="live")
        return 2
    except Exception as exc:
        log(f"ERROR: {exc}", prefix="live")
        return 1


if __name__ == "__main__":
    sys.exit(dispatch(sys.argv[1:]))
