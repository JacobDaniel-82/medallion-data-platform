import os
import sys
import time
from datetime import datetime, timezone

import clickhouse_connect

from envfile import load_env

load_env()

SYMBOL = os.getenv("RECONCILE_SYMBOL", "BTCUSDT")
WINDOW = 300
SETTLE = 600   # windows that ended in the last 10 minutes may not have fired yet

ch = clickhouse_connect.get_client(
    host=os.getenv("CLICKHOUSE_HOST", "localhost"),
    port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
    username=os.getenv("CLICKHOUSE_USER", "default"),
    password=os.environ["CLICKHOUSE_PASSWORD"],
    database="medallion_warehouse",
)

rollup = {
    int(ws): (int(cnt), o, h, l, c, v)
    for ws, cnt, o, h, l, c, v in ch.query(
        "SELECT toUnixTimestamp(window_start), win_candles, win_open, win_high, win_low, win_close, win_volume "
        "FROM candles_5m_latest WHERE symbol = {s:String}", parameters={"s": SYMBOL}).result_rows
}
bronze = {
    int(ws): (int(cnt), o, h, l, c, v)
    for ws, cnt, o, h, l, c, v in ch.query(
        "SELECT ws, count(), argMin(op, open_time), max(hi), min(lo), argMax(cl, open_time), sum(vo) FROM ("
        " SELECT intDiv(toUnixTimestamp(open_time), 300) * 300 AS ws, open_time, any(open_price) AS op, "
        " any(high_price) AS hi, any(low_price) AS lo, any(close_price) AS cl, any(volume) AS vo "
        " FROM bronze_market_candles WHERE source = 'flink' AND symbol = {s:String} GROUP BY ws, open_time) "
        "GROUP BY ws", parameters={"s": SYMBOL}).result_rows
}
if not rollup:
    sys.exit(f"No rollups for {SYMBOL} yet.")


def label(ws):
    return datetime.fromtimestamp(ws, timezone.utc).strftime("%m-%d %H:%M")


first = min(rollup) + WINDOW               # skip the first window, the job may have started inside it
last = (int(time.time()) - SETTLE) // WINDOW * WINDOW
checked = missing = count_diff = value_diff = orphan = 0
problems = []
for ws in sorted(set(bronze) | set(rollup)):
    if ws < first or ws >= last:
        continue
    b, r = bronze.get(ws), rollup.get(ws)
    if r is None:
        missing += 1
        problems.append(f"{label(ws)}: {b[0]} bronze candles, no rollup")
    elif b is None:
        orphan += 1
        problems.append(f"{label(ws)}: rollup with no bronze candles")
    else:
        checked += 1
        if r[0] != b[0]:
            count_diff += 1
            problems.append(f"{label(ws)}: rollup has {r[0]} candles, bronze has {b[0]}")
        elif any(abs(x - y) > 1e-6 for x, y in zip(r[1:], b[1:])):
            value_diff += 1
            problems.append(f"{label(ws)}: open/high/low/close/volume differ")

print(f"5-minute windows for {SYMBOL}, {label(first)} to {label(last)} UTC")
print(f"  compared: {checked}")
print(f"  bronze window without a rollup: {missing}   rollup without bronze candles: {orphan}")
print(f"  candle count differs: {count_diff}   values differ: {value_diff}")
for p in problems[:5]:
    print("   ", p)
bad = missing + orphan + count_diff + value_diff
print("RESULT: " + ("all rollups match bronze" if not bad else f"{bad} windows differ"))
sys.exit(1 if bad else 0)