"""Replay the entry rule on recorded ticks, with real offers, fees and exact targets.

    docker run --rm --cpus 3 -v "${PWD}:/app:ro" -w /app btc_pricer_15m-calc:latest python scripts/dev/replay.py --since 2026-12-01

(from this bot's folder, in PowerShell; the 5m image is btc_pricer_5m-calc:latest)

One file for the 15m and 5m bots (the period comes from the project folder). Read only.
Without options it tests the live: settings of config.yaml.
It needs the tick logs in results/ and Polymarket's public market data (targets and winners).

Each rule below fixed a result that was wrong at first (2026-12-23):
* No offer, no trade. Logs before 2026-12-23 hold the mid price where nobody was selling
  (offer == mid); that alone made a fake 98% win rate.
* A bid on one side is 1 - the offer on the other side; never derive it from a mid price.
* A book that has not changed for 15 s means the venue has stopped: no order fills.
* The target is Polymarket's own priceToBeat. The one logged before 2026-11-30 was off by
  $8 typically and up to $350, so the logged probability is moved to the exact target.
* Paper enters only if the edge survives a price 2 cents worse, and live follows paper. Without
  that filter the replay counted twice the entries (checked against paper, 2026-12-23).
* Live looks again just before its order; an entry that fails there is lost (`--look`, 2026-12-26).
* Inputs older than 3 s are skipped, as the bot does. Counting them made the 15m rule look
  like -10% per trade instead of -2%.
"""
import argparse, gzip, json, time, urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path

import numba as nb
import numpy as np
import pandas as pd
import yaml
from scipy.special import ndtr, ndtri

ROOT = Path(__file__).resolve().parents[2]
TAG = "5m" if ROOT.name.endswith("_5m") or (ROOT / "results/5m_ticks.current.csv").exists() else "15m"
LOGS = {"15m": "15m_live_tick_eval.current*.csv*", "5m": "5m_ticks.current*.csv*"}[TAG]
COLUMNS = {"timestamp": "ts", "market_id": "mk", "elapsed_seconds": "el", "remaining_seconds": "rem", "spot_price": "spot",
           "barrier": "bar", "barrier_confirmed": "conf", "up_model_prob": "up", "up_poly_prob": "uq", "down_poly_prob": "dq",
           "up_executable_price": "ua", "down_executable_price": "da", "book_age_s": "age", "input_reason": "refused"}


def read_log(path):
    try:
        d = pd.read_csv(path, usecols=lambda c: c in COLUMNS, dtype=str, on_bad_lines="skip", encoding_errors="replace")
    except (ValueError, EOFError, OSError):
        return None
    if "up_executable_price" not in d:
        return None
    if "input_reason" in d:  # since 2026-12-23: the bot's own verdict on its inputs, empty when usable
        d["input_reason"] = np.where(d.input_reason.isna(), "0", "1")
    d = d.rename(columns=COLUMNS).reindex(columns=list(COLUMNS.values()))
    d["ts"] = (pd.to_datetime(d.ts, utc=True, errors="coerce", format="ISO8601") - pd.Timestamp(0, tz="UTC")).dt.total_seconds()
    d["mk"] = d.mk.str[-10:]
    d = d.apply(pd.to_numeric, errors="coerce").astype(float)
    return d[d.ts.notna() & (d.ts >= d.mk) & (d.ts < d.mk + d.el + d.rem + 5)]


def official(markets):
    """{market: (price to beat, 1.0 if UP won)} from Polymarket, 50 markets per request."""
    def get(batch):
        url = "https://gamma-api.polymarket.com/events?limit=50&" + "&".join(f"slug=btc-updown-{TAG}-{m}" for m in batch)
        request = urllib.request.Request(url, headers={"User-Agent": "python", "Accept-Encoding": "gzip"})
        for attempt in range(4):
            try:
                with urllib.request.urlopen(request, timeout=30) as r:
                    body = r.read()
                    return json.loads(gzip.decompress(body) if r.headers.get("Content-Encoding") == "gzip" else body)
            except OSError:
                if attempt == 3: raise  # no targets means no markets, which would look like "no trades"
                time.sleep(1 + attempt)
    with ThreadPoolExecutor(4) as pool:
        events = [e for batch in pool.map(get, [markets[i:i + 50] for i in range(0, len(markets), 50)]) for e in batch]
    out = {}
    for e in events:
        paid = json.loads(e["markets"][0].get("outcomePrices") or "[]")
        if (e.get("eventMetadata") or {}).get("priceToBeat") and sorted(map(float, paid)) == [0.0, 1.0]:
            out[int(e["slug"][-10:])] = float(e["eventMetadata"]["priceToBeat"]), float(paid[0])
    return out


@nb.njit
def causal_slope(mk, x, d, ok):
    """1/volatility of each market from its ticks so far: least squares of quantile on distance."""
    b = np.full(len(x), np.nan); xd = xx = 0.0
    for i in range(len(x)):
        if i == 0 or mk[i] != mk[i - 1]: xd = xx = 0.0
        if ok[i]: xd += x[i] * d[i]; xx += x[i] * x[i]
        if xx > 0: b[i] = xd / xx
    return b


def load(since, workers):
    files = [f for f in sorted((ROOT / "results").glob(LOGS)) if not f.name.endswith((".zst", ".part"))
             and pd.Timestamp(f.stat().st_mtime, unit="s", tz="UTC") >= since]
    with ProcessPoolExecutor(workers) as pool:
        a = pd.concat([d for d in pool.map(read_log, files, chunksize=4) if d is not None])
    a = a[a.mk >= since.timestamp()]
    known = official(sorted(a.mk.astype(int).unique().tolist()))
    a = a[a.mk.isin(known)].sort_values(["mk", "ts"], kind="stable").drop_duplicates(["mk", "ts"])
    for ask, mid in (("ua", "uq"), ("da", "dq")):
        a[ask] = a[ask].where((a[ask] > 0) & (a[ask] < 1) & ~((a[ask] - a[mid]).abs() < 1e-5))
    a = a[~(a.ua + a.da < 0.99)].reset_index(drop=True)
    target = a.mk.map({m: v[0] for m, v in known.items()})
    root_time = np.sqrt(np.maximum(a.rem - 40, 5.0))  # variance time left of a 60 s average
    d = ndtri(a.up.clip(1e-4, 1 - 1e-4)); x = np.log(a.spot.where(a.spot > 0) / a.bar.where(a.bar > 0)) / root_time
    ok = np.isfinite(x) & a.up.between(0.002, 0.998)
    b = causal_slope(a.mk.to_numpy(), np.where(ok, x, 0.0), d.to_numpy(), ok.to_numpy())
    exact = (a.bar - target).abs() < 0.01
    a["p"] = np.where(exact, a.up, np.where(b > 0, ndtr(d + np.log(a.bar / target) * b / root_time), np.nan))
    first = a.mk.ne(a.mk.shift())
    def unchanged(columns):
        moved = first | pd.concat([a[c].ne(a[c].shift()) & ~(a[c].isna() & a[c].shift().isna()) for c in columns], axis=1).any(axis=1)
        return a.ts - a.ts.where(moved).ffill()
    # Older logs do not say whether the inputs were fresh: guess it from how long they stood still.
    # Not possible since the probability is priced on every tick, so there the bot's verdict counts.
    fresh = np.where(a.refused.notna(), a.refused == 0, (unchanged(["spot"]) <= 3) & (unchanged(["up"]) <= 3))
    a["ok"] = ((a.conf == 1) & a.p.notna() & fresh
               & (a.age.where(a.age.notna(), unchanged(["ua", "da"])) <= 15))
    return a, {m: v[1] for m, v in known.items()}


@nb.njit
def edge(p, price, rate, alpha, floor):
    cost = price * (1 + rate * (1 - price))
    return cost >= floor and p > cost and p >= max(floor, 1 - (1 - cost) ** alpha)


@nb.njit
def simulate(start, end, won, ts, rem, p, ua, da, ok, au, ad, fu, fd, tp, sl, first, last, cap, rate, slip, hold, margin, look):
    """One entry per market: signal, wait `hold` s, re-check, pay the worst price seen plus the fee.

    `margin`: paper enters only if the edge survives a price this much worse, and live follows paper.
    `look`: s until live checks again with fresh inputs (it gives up after 15 s); 0 = no second look."""
    n = len(start); ret = np.full(n, np.nan); price = np.full(n, np.nan)
    for m in range(n):
        i, b = start[m], end[m]
        while i < b:
            side = 0
            if ts[i] >= first and rem[i] >= last and ok[i]:
                for s in (1, -1):
                    ask = ua[i] if s == 1 else da[i]
                    if ask <= cap and edge(p[i] if s == 1 else 1 - p[i], ask, 0.0, au if s == 1 else ad, fu if s == 1 else fd) and edge(p[i] if s == 1 else 1 - p[i], ask + margin, rate, au if s == 1 else ad, fu if s == 1 else fd): side = s; break
            if side == 0: i += 1; continue
            A = ua if side == 1 else da; other = da if side == 1 else ua; alpha = au if side == 1 else ad; floor = fu if side == 1 else fd
            j = i + 1
            while j < b and ts[j] - ts[i] < hold: j += 1
            if j + 1 >= b or rem[j] < last: break
            if np.isnan(A[j]) or np.isnan(A[j + 1]) or not ok[j]: i = j + 1; continue
            fill = max(A[i], A[j], A[j + 1]) + slip; cost = fill * (1 + rate * (1 - fill))
            if A[j] > cap or fill > cap + 0.02 or not edge(p[j] if side == 1 else 1 - p[j], fill + margin, rate, alpha, floor): i = j + 1; continue
            k = j + 1
            if look > 0:
                while k < b and (ts[k] - ts[j] < look or not ok[k] or np.isnan(A[k])): k += 1
                if k >= b or ts[k] - ts[j] > 15 or A[k] > cap or not edge(p[k] if side == 1 else 1 - p[k], A[k] + margin, rate, alpha, floor): break
            out = won[m] if side == 1 else 1 - won[m]
            for q in range(k + 1, b):
                bid = 1 - other[q]
                if np.isnan(bid): continue
                if tp > 0 and bid >= min(fill * (1 + tp), 0.99): out = min(fill * (1 + tp), 0.99); break  # resting sell, no fee
                if sl > 0 and rem[q] > last and bid <= fill * (1 - sl):
                    nxt = 1 - other[min(q + 1, b - 1)]; w = max(0.0, min(bid, bid if np.isnan(nxt) else nxt) - slip)
                    out = w - rate * w * (1 - w); break
            ret[m] = out / cost - 1; price[m] = fill; break
    return ret, price


def report(name, ret, price, mk):
    k = ~np.isnan(ret); r = ret[k]
    if len(r) < 5: print(f"{name:14s} {len(r)} trades: too few"); return
    day, ix = np.unique(mk[k] // 86400, return_inverse=True); s, c = np.bincount(ix, r), np.bincount(ix)
    pick = np.random.default_rng(0).integers(0, len(day), (4000, len(day))); lo, hi = np.quantile(s[pick].sum(1) / c[pick].sum(1), [0.025, 0.975])
    print(f"{name:14s} {len(r):5d} trades  {len(r) / len(np.unique(mk // 86400)):.2f}/day  price {np.mean(price[k]):.3f}  win {np.mean(r > 0):.1%}"
          f"  per trade {r.mean():+.1%}  95% range [{lo:+.1%}, {hi:+.1%}]")


def main():
    o = argparse.ArgumentParser(); add = o.add_argument
    config = yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")); live, grid = config["live"], config["grid"]
    add("--since", default="2026-12-01")
    for name, key in (("alpha-up", "edge_alpha_up"), ("alpha-down", "edge_alpha_down"), ("floor-up", "edge_floor_up"), ("floor-down", "edge_floor_down"), ("tp", "tp_percentage"), ("sl", "stop_loss_pct"),
                      ("cap", "max_entry_price"), ("first", "no_trade_first_seconds"), ("last", "no_trade_last_seconds")):
        add(f"--{name}", type=float, default=float(live[key]))
    add("--fee", type=float, default=0.05); add("--slip", type=float, default=0.0); add("--hold", type=float, default=4.0); add("--margin", type=float, default=float(grid["paper_delayed_book_slippage"])); add("--look", type=float, default=1.4); add("--workers", type=int, default=2)
    o = o.parse_args()
    a, won = load(pd.Timestamp(o.since, tz="UTC"), o.workers)
    mk, start = np.unique(a.mk.to_numpy(np.int64), return_index=True); end = np.append(start[1:], len(a))
    w = np.array([won[m] for m in mk]); col = lambda c: a[c].to_numpy(float)
    print(f"{TAG}: {len(a):,} ticks, {len(mk):,} markets, {a.ok.mean():.0%} of ticks usable")
    run = lambda tp, sl: simulate(start, end, w, a.ts.to_numpy() - a.mk.to_numpy(), col("rem"), col("p"), col("ua"), col("da"), a.ok.to_numpy(),
                                  o.alpha_up, o.alpha_down, o.floor_up, o.floor_down, tp, sl, o.first, o.last, o.cap, o.fee, o.slip, o.hold, o.margin, o.look)
    ret, price = run(o.tp, o.sl); month = pd.to_datetime(mk, unit="s").strftime("%Y-%m")
    for m in sorted(set(month)): report(m, ret[month == m], price[month == m], mk[month == m])
    report("all", ret, price, mk); report("held to payout", *run(0.0, 0.0), mk)
    # Does the model know more than the price? One reading per market, one third in.
    x = a[a.ok & a.ua.notna() & a.da.notna() & (a.el >= (a.el + a.rem) / 3)].drop_duplicates("mk"); y = x.mk.map(won)
    mid = (x.ua + 1 - x.da) / 2; e = (x.p - y) ** 2 - (mid - y) ** 2
    print(f"forecast error: model {((x.p - y) ** 2).mean():.4f}, market price {((mid - y) ** 2).mean():.4f}, "
          f"difference {e.mean():+.4f} +/- {1.96 * e.std() / len(e) ** 0.5:.4f} (above 0: the market is better)")


if __name__ == "__main__":
    main()
