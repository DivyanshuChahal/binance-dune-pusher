#!/usr/bin/env python3
"""
Push a Binance "fair price" for every second to Dune, for three pairs:
SOL/USDC, SOL/USDT and USDC/USDT. Rolling window of the last 7 complete UTC
days (today is ignored). Uploading replaces each table, so every daily run is
"drop the oldest day, add the newest".

How the fair price is built (per second):
  1. Download Binance's free daily trade files (data.binance.vision):
       SOLUSDT spot, SOLUSDT perpetual (USD-M futures), USDCUSDT spot.
     Each file's SHA-256 checksum is verified.
  2. Every trade becomes a middle price: trade price +/- half a tick
     (a trade at the bid gets +1/2 tick, a trade at the ask gets -1/2 tick).
  3. Every 0.1 s, read the latest middle price of each market.
  4. The perp trades a few bps away from spot (funding). Remove that gap using
     its average over the previous 10 minutes, then blend 50/50 with spot:
         sol_usdt = (spot + perp - gap) / 2
         sol_usdc = sol_usdt / usdc_usdt
  5. For each second, from its 10 snapshots:
         fair    = average  (use this for the spread)
         fair_lo = lowest   (most generous price for a SELL fill)
         fair_hi = highest  (most generous price for a BUY fill)

Tables (Dune adds the "dataset_" prefix to API uploads):
  dune.<namespace>.dataset_binance_fair_solusdc_1s_7d
  dune.<namespace>.dataset_binance_fair_solusdt_1s_7d
  dune.<namespace>.dataset_binance_fair_usdcusdt_1s_7d
Columns: sec (unix seconds, UTC), fair, fair_lo, fair_hi

Only required configuration: DUNE_API_KEY (env var / GitHub secret).
Optional env vars:
  DAYS            window length in days                 (default "7")
  END_DATE        last day of the window, YYYY-MM-DD    (default: yesterday UTC)
  DUNE_IS_PRIVATE "true"/"false"                        (default "false")
  DRY_RUN         "1" = write CSVs to ./out instead of uploading
Needs: Python 3.9+ and numpy.
"""

import os
import io
import sys
import json
import time
import zipfile
import hashlib
import datetime as dt
import urllib.request
import urllib.error

import numpy as np

# ----------------------------- configuration --------------------------------
DUNE_API_KEY = os.environ.get("DUNE_API_KEY")
WINDOW_DAYS = int(os.environ.get("DAYS", "7"))
END_DATE = os.environ.get("END_DATE", "").strip()
IS_PRIVATE = os.environ.get("DUNE_IS_PRIVATE", "false").lower() == "true"
DRY_RUN = os.environ.get("DRY_RUN", "") == "1"

SPOT_URL = "https://data.binance.vision/data/spot/daily/aggTrades"
PERP_URL = "https://data.binance.vision/data/futures/um/daily/aggTrades"
DUNE_UPLOAD_URL = "https://api.dune.com/api/v1/table/upload/csv"

# market name -> (dump base url, symbol, tick size)
MARKETS = {
    "sol_spot": (SPOT_URL, "SOLUSDT", 0.01),
    "sol_perp": (PERP_URL, "SOLUSDT", 0.01),
    "usdc_spot": (SPOT_URL, "USDCUSDT", 0.00001),
}
# pair -> (Dune table name, decimals written to the CSV)
TABLES = {
    "SOL/USDC": ("binance_fair_solusdc_1s_7d", 6),
    "SOL/USDT": ("binance_fair_solusdt_1s_7d", 6),
    "USDC/USDT": ("binance_fair_usdcusdt_1s_7d", 8),
}

SNAPS_PER_SEC = 10          # one snapshot every 0.1 s
GAP_WINDOW_SEC = 600        # perp-vs-spot gap = average over the previous 10 minutes
SECONDS_PER_DAY = 86_400
UA = {"User-Agent": "binance-dune-pusher/2.0"}


# ------------------------------- http helpers -------------------------------
def _urlopen(url, data=None, headers=None, timeout=180):
    req = urllib.request.Request(url, data=data, headers={**UA, **(headers or {})},
                                 method="POST" if data is not None else "GET")
    return urllib.request.urlopen(req, timeout=timeout)


def get_bytes(url, retries=4, timeout=300):
    """GET raw bytes. Returns None on HTTP 404; retries transient errors."""
    last = None
    for i in range(retries):
        try:
            with _urlopen(url, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            last = e
        except Exception as e:  # noqa: BLE001 - network flakiness
            last = e
        time.sleep(3 * (i + 1))
    raise RuntimeError(f"GET failed after {retries} tries: {url}: {last}")


# ------------------------------- Binance trades -----------------------------
_cache = {}


def load_trades(market, day, wait_if_missing=False):
    """(times in seconds, middle prices) for one market and one UTC day, or None if not published."""
    key = (market, day)
    if key in _cache:
        return _cache[key]
    base, symbol, tick = MARKETS[market]
    ds = day.strftime("%Y-%m-%d")
    url = f"{base}/{symbol}/{symbol}-aggTrades-{ds}.zip"
    blob = None
    for attempt in range(4 if wait_if_missing else 1):
        blob = get_bytes(url)
        if blob is not None:
            break
        print(f"    {market} {ds}: not published yet, waiting 5 min (attempt {attempt + 1})")
        time.sleep(300)
    if blob is None:
        _cache[key] = None
        return None
    checksum = get_bytes(url + ".CHECKSUM")
    if checksum:
        want = checksum.decode().split()[0].strip().lower()
        if hashlib.sha256(blob).hexdigest() != want:
            blob = get_bytes(url)
            if blob is None or hashlib.sha256(blob).hexdigest() != want:
                raise RuntimeError(f"checksum mismatch: {url}")
    half = tick / 2
    times, mids = [], []
    with zipfile.ZipFile(io.BytesIO(blob)) as z, z.open(z.namelist()[0]) as fh:
        for line in io.TextIOWrapper(fh, "utf-8"):
            p = line.split(",")
            if not p[0].isdigit():
                continue  # header row (futures files have one)
            ts = int(p[5])
            times.append(ts / 1e6 if ts > 10 ** 14 else ts / 1e3)  # microseconds or milliseconds
            px = float(p[1])
            mids.append(px + half if p[6].strip().lower() == "true" else px - half)
    t, m = np.array(times), np.array(mids)
    order = np.argsort(t, kind="stable")
    _cache[key] = (t[order], m[order])
    print(f"    {market} {ds}: {len(t):,} trades")
    return _cache[key]


def snapshots(market, day, grid):
    """Latest middle price at each grid time, using this day's and the previous day's trades."""
    parts = [load_trades(market, day - dt.timedelta(days=1)), load_trades(market, day, wait_if_missing=True)]
    if parts[1] is None:
        return None
    parts = [x for x in parts if x is not None]
    t = np.concatenate([x[0] for x in parts])
    m = np.concatenate([x[1] for x in parts])
    idx = np.searchsorted(t, grid, side="right") - 1
    return m[np.clip(idx, 0, None)]


# ------------------------------- fair price ---------------------------------
def build_day(day):
    """Per-second fair / fair_lo / fair_hi for each pair, or None if a file is missing."""
    day0 = int(dt.datetime(day.year, day.month, day.day, tzinfo=dt.timezone.utc).timestamp())
    lead = GAP_WINDOW_SEC * SNAPS_PER_SEC                      # warm-up snapshots for the gap average
    n = (SECONDS_PER_DAY + GAP_WINDOW_SEC) * SNAPS_PER_SEC
    grid = day0 - GAP_WINDOW_SEC + (np.arange(n) + 0.5) / SNAPS_PER_SEC   # .05, .15, ... .95 of each second
    spot = snapshots("sol_spot", day, grid)
    perp = snapshots("sol_perp", day, grid)
    usdc = snapshots("usdc_spot", day, grid)
    if spot is None or perp is None or usdc is None:
        return None
    gap = perp - spot
    c = np.concatenate([[0.0], np.cumsum(gap)])
    i = np.arange(n)
    lo = np.clip(i + 1 - lead, 0, None)
    gap_avg = (c[i + 1] - c[lo]) / (i + 1 - lo)                 # previous 10 minutes, no look-ahead
    sol_usdt = (spot + perp - gap_avg) / 2
    series = {"SOL/USDC": sol_usdt / usdc, "SOL/USDT": sol_usdt, "USDC/USDT": usdc}
    secs = day0 + np.arange(SECONDS_PER_DAY)
    out = {}
    for pair, x in series.items():
        w = x[lead:].reshape(SECONDS_PER_DAY, SNAPS_PER_SEC)
        out[pair] = np.column_stack([secs, w.mean(1), w.min(1), w.max(1)])
    return out


# --------------------------------- upload -----------------------------------
def to_csv(rows, decimals):
    buf = io.StringIO()
    buf.write("sec,fair,fair_lo,fair_hi\n")
    np.savetxt(buf, rows, delimiter=",", fmt=["%d"] + [f"%.{decimals}f"] * 3)
    return buf.getvalue()


def upload_to_dune(table, csv_str, description):
    payload = json.dumps({"table_name": table, "data": csv_str, "description": description,
                          "is_private": IS_PRIVATE}).encode("utf-8")
    print(f"    uploading {len(csv_str) / 1e6:.1f} MB -> table '{table}' ...")
    headers = {"X-Dune-Api-Key": DUNE_API_KEY, "Content-Type": "application/json"}
    last = None
    for i in range(4):
        try:
            with _urlopen(DUNE_UPLOAD_URL, data=payload, headers=headers, timeout=600) as r:
                print(f"    Dune OK [{r.status}]: {r.read().decode()[:200]}")
                return
        except urllib.error.HTTPError as e:
            msg = e.read().decode(errors="replace")[:600]
            if 400 <= e.code < 500 and e.code != 429:
                raise RuntimeError(f"Dune upload rejected [{e.code}]: {msg}")
            last = f"[{e.code}] {msg}"
        except Exception as e:  # noqa: BLE001
            last = str(e)
        print(f"    upload attempt {i + 1} failed: {last}; retrying")
        time.sleep(5 * (i + 1))
    raise RuntimeError(f"Dune upload failed after retries: {last}")


def main():
    if not DUNE_API_KEY and not DRY_RUN:
        sys.exit("ERROR: DUNE_API_KEY environment variable is required.")
    today = dt.datetime.now(dt.timezone.utc).date()
    end = dt.date.fromisoformat(END_DATE) if END_DATE else today - dt.timedelta(days=1)
    days = [end - dt.timedelta(days=k) for k in range(WINDOW_DAYS - 1, -1, -1)]
    print(f"Window = {days[0]} .. {days[-1]} ({WINDOW_DAYS} days, UTC; today ignored)")

    per_pair = {p: [] for p in TABLES}
    built = []
    for day in days:
        print(f"== {day} ==")
        res = build_day(day)
        if res is None:
            print(f"    SKIP {day}: a Binance file is not published yet (next run will include it)")
            continue
        for p, rows in res.items():
            if not np.isfinite(rows).all() or (rows[:, 1:] <= 0).any():
                raise RuntimeError(f"bad values for {p} on {day}")
            per_pair[p].append(rows)
            print(f"    {p:9} {day}: fair median {np.median(rows[:, 1]):.6f}")
        built.append(day)
        for k in [k for k in _cache if k[1] < day]:   # free memory: keep only this day for the next lookback
            del _cache[k]
    if not built:
        sys.exit("ERROR: no day could be built.")

    for pair, (table, decimals) in TABLES.items():
        rows = np.vstack(per_pair[pair])
        csv_str = to_csv(rows, decimals)
        desc = (f"Binance fair price per second for {pair} (50/50 spot + gap-adjusted perp, averaged over each "
                f"second; fair_lo/fair_hi = lowest/highest 0.1 s snapshot). Days {built[0]}..{built[-1]} UTC. "
                f"Auto-updated daily.")
        if DRY_RUN:
            os.makedirs("out", exist_ok=True)
            open(f"out/{table}.csv", "w").write(csv_str)
            print(f"DRY RUN: wrote out/{table}.csv ({len(rows):,} rows)")
        else:
            upload_to_dune(table, csv_str, desc)
            print(f"DONE: {len(rows):,} rows -> dune.<namespace>.dataset_{table}")
    print("Done.")


if __name__ == "__main__":
    main()
