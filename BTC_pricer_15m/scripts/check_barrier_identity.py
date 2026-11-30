"""Compare calc's locked strikes with Polymarket's official priceToBeat (Gamma eventMetadata).

The TWAP contracts' priceToBeat is the Chainlink 60 s TWAP at the window start, so a
chainlink_twap strike must match it exactly. Gamma posts it ~20 min after the start.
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
        ptb = ((events[0].get("eventMetadata") or {}) if events else {}).get("priceToBeat")
        if ptb is None or row.get("strike") is None:
            print(f"{rec.stem}: not posted yet")
            continue
        d = float(row["strike"]) - float(ptb)
        diffs.append(abs(d))
        print(f"{rec.stem}: strike={row['strike']:.6f} [{row.get('strike_source')}] ptb={ptb:.6f} diff={d:+.6f}")
    if diffs:
        print(f"n={len(diffs)} exact={sum(d < 1e-6 for d in diffs)} max|diff|={max(diffs):.6f}")
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1] if len(sys.argv) > 1 else "results/settlements"),
                  int(sys.argv[2]) if len(sys.argv) > 2 else 12))
