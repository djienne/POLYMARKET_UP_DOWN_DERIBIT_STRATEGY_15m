"""Why did replay, paper and live not take the same trades? One line per market where any of them entered.

    docker run --rm --cpus 3 -v "${PWD}:/app:ro" -w /app btc_pricer_15m-calc:latest python scripts/dev/why_missed.py --since 2026-12-23

(from this bot's folder, in PowerShell). Read only. For whoever did not enter it gives the reasons found in the logs:
paper from the grid entry log, live from the mirror signal audit. "NO REASON FOUND" means a log is missing: fix that first.
"""
import argparse, csv, gzip, io, sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(Path(__file__).parent))


def rows(path):
    if path.name.endswith(".zst"):
        try:
            import zstandard
        except ImportError:
            print(f"skipped {path.name}: zstandard is not installed", file=sys.stderr); return
        text = io.TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(path.open("rb")), encoding="utf-8", errors="replace")
    else:
        text = (gzip.open if path.name.endswith(".gz") else open)(path, "rt", encoding="utf-8", errors="replace", newline="")
    with text:
        yield from csv.DictReader(text)


def start_of(market_id):
    tail = str(market_id or "")[-10:]
    return int(tail) if tail.isdigit() else 0


def paper(results, mirror, since):
    """({market: entry price}, {market: Counter of refusal reasons}) of the paper instance live copies."""
    entered, reasons = {}, defaultdict(Counter)
    def logs(name):  # a new experiment moves the old paper files to results/archives
        return sorted([*results.glob(name), *results.glob("archives/paper_*/" + name)])
    for path in logs("trades.csv"):
        if path.stat().st_mtime < since: continue
        for r in rows(path):
            if r["instance_id"] == str(mirror) and r["event"] == "ENTRY" and start_of(r["market_id"]) >= since:
                entered[start_of(r["market_id"])] = float(r["entry_price"])
    for path in logs("15m_grid_entry_eval.current*.csv*"):
        if path.name.endswith(".part") or path.stat().st_mtime < since: continue
        for r in rows(path):
            if r["instance_id"] == str(mirror) and r["entered"] == "0" and start_of(r["market_id"]) >= since:
                reasons[start_of(r["market_id"])][r["rejection_reason"]] += 1
    return entered, reasons


def live(results, since):
    """({market: signal price of the real entry}, {market: Counter of refusal reasons})."""
    entered, reasons = {}, defaultdict(Counter)
    path = results / "15m_mirror_signal_audit.csv"
    for r in rows(path) if path.exists() else ():
        m = start_of(r["market_id"])
        if r["event"] != "ENTRY" or m < since: continue
        if r["stage"] == "decision" and r["status"] == "entered": entered[m] = float(r["trigger_ask"] or 0)
        elif r["stage"] == "decision" or (r["stage"] == "attempt_result" and r["status"] == "rejected"): reasons[m][r["reason"]] += 1
    return entered, reasons


def explain(market, entered, reasons, ignore=("entry_staged",)):
    if market in entered: return f"ENTERED {entered[market]:.2f}"
    found = [(k, n) for k, n in reasons.get(market, Counter()).most_common() if k and k not in ignore]
    return ", ".join(f"{k} x{n}" for k, n in found[:3]) or "NO REASON FOUND"


def table(replayed, paper_result, live_result, skipped=lambda market: "no entry by its rule"):
    """[(market, replay, paper, live)] for every market where one of the three entered."""
    lines = []
    for m in sorted(set(replayed) | set(paper_result[0]) | set(live_result[0])):
        lines.append((m, explain(m, replayed, {}) if m in replayed else skipped(m), explain(m, *paper_result),
                      explain(m, *live_result) if m in paper_result[0] or m in live_result[0] or live_result[1].get(m)
                      else "no signal: paper did not enter"))
    return lines


def main():
    import numpy as np
    import pandas as pd
    import yaml
    import replay
    from scripts.trader.config import GridConfig, TraderConfig
    from scripts.trader.mirror_control import resolve_mirror_instance_id

    o = argparse.ArgumentParser(); o.add_argument("--since", required=True); o.add_argument("--workers", type=int, default=2); o = o.parse_args()
    since = pd.Timestamp(o.since, tz="UTC"); results = ROOT / "results"; path = ROOT / "config.yaml"
    c = yaml.safe_load(path.read_text(encoding="utf-8")); rule = c["live"]
    mirror = resolve_mirror_instance_id(grid_config=GridConfig.from_json(path), live_config=TraderConfig.from_json(path))
    a, won = replay.load(since, o.workers)
    mk, start = np.unique(a.mk.to_numpy(np.int64), return_index=True); end = np.append(start[1:], len(a)); col = lambda k: a[k].to_numpy(float)
    _ret, price = replay.simulate(start, end, np.array([won[m] for m in mk]), col("ts") - col("mk"), col("rem"), col("p"), col("ua"), col("da"), a.ok.to_numpy(),
                                  *(float(rule[k]) for k in ("edge_alpha_up", "edge_alpha_down", "edge_floor_up", "edge_floor_down", "tp_percentage", "stop_loss_pct",
                                                             "no_trade_first_seconds", "no_trade_last_seconds", "max_entry_price")), 0.05, 0.0,
                                  float(c["grid"]["grid_entry_confirm_seconds"]), float(c["grid"]["paper_delayed_book_slippage"]), 1.4)
    replayed = {int(m): p for m, p in zip(mk, price) if not np.isnan(p)}; usable = a.groupby("mk").ok.mean().to_dict()
    lines = table(replayed, paper(results, mirror, since.timestamp()), live(results, since.timestamp()),
                  lambda m: f"no entry by its rule ({usable[m]:.0%} of ticks usable)" if m in usable else "market not settled or not recorded")
    print(f"paper instance {mirror}; {len(mk)} markets replayed since {o.since}; {len(lines)} with an entry somewhere")
    for m, *cells in lines: print(pd.Timestamp(m, unit="s").strftime("%d %b %H:%M"), *(f"| {n}: {x}" for n, x in zip(("replay", "paper", "live"), cells)))
    print("NO REASON FOUND:", sum("NO REASON" in x for line in lines for x in line[1:]))


if __name__ == "__main__":
    main()
