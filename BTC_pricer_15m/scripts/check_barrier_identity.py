"""Compare calc's locked strikes (and settlement prices) with Polymarket's official values.

The TWAP contracts' priceToBeat/finalPrice (Gamma eventMetadata) are the Chainlink 60 s TWAP
at the window start/end, so chainlink_twap strikes and settlements must match them exactly.
Gamma posts them ~20 min after the window. Same file in the 5m and 15m stacks.
Usage: python -m scripts.check_barrier_identity [results/settlements] [last_n]
"""
import json
import sys
import urllib.request
from pathlib import Path

GAMMA = "https://gamma-api.polymarket.com/events?slug="


def main(settlements: Path, last_n: int) -> int:
    diffs = []
    for rec in sorted(settlements.glob("btc-updown-*.json"))[-last_n:]:
        row = json.loads(rec.read_text(encoding="utf-8"))
        with urllib.request.urlopen(GAMMA + rec.stem, timeout=20) as r:
            events = json.load(r)
        meta = (events[0].get("eventMetadata") or {}) if events else {}
        for ours, theirs, label in (("strike", "priceToBeat", "strike"), ("settlement_price", "finalPrice", "settle")):
            if row.get(ours) is None:
                continue
            if meta.get(theirs) is None:
                print(f"{rec.stem}: {theirs} not posted yet")
                continue
            d = float(row[ours]) - float(meta[theirs])
            diffs.append(abs(d))
            source = row.get("strike_source" if ours == "strike" else "settlement_source")
            print(f"{rec.stem}: {label}={row[ours]:.6f} [{source}] {theirs}={meta[theirs]:.6f} diff={d:+.6f}")
    if diffs:
        print(f"n={len(diffs)} exact={sum(d < 1e-6 for d in diffs)} max|diff|={max(diffs):.6f}")
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1] if len(sys.argv) > 1 else "results/settlements"),
                  int(sys.argv[2]) if len(sys.argv) > 2 else 12))
