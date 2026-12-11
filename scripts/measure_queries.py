import os
import re
import sys

import clickhouse_connect

from envfile import load_env

load_env()

TAG = sys.argv[1] if len(sys.argv) > 1 else "baseline"
TABLE = sys.argv[2] if len(sys.argv) > 2 else "silver_market_candles"
RUNS = int(os.getenv("RUNS", "3"))
ONLY = os.getenv("ONLY")
GOLD = sys.argv[3] if len(sys.argv) > 3 else "gold_hourly_market_stats"

text = open("superset/dashboard_queries.sql", encoding="utf-8").read()
blocks = {}
for chunk in re.split(r"^-- DATASET: ", text, flags=re.M)[1:]:
    name, _, sql = chunk.partition("\n")
    blocks[name.strip()] = sql.strip().replace("silver_market_candles", TABLE).replace("gold_hourly_market_stats", GOLD)
if ONLY:
    blocks = {k: v for k, v in blocks.items() if k in ONLY.split(",")}
ch = clickhouse_connect.get_client(
    host=os.getenv("CLICKHOUSE_HOST", "localhost"),
    port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
    username=os.getenv("CLICKHOUSE_USER", "default"),
    password=os.environ["CLICKHOUSE_PASSWORD"],
    database="medallion_warehouse",
)

for name, sql in blocks.items():
    for i in range(RUNS):
        if i == 0:
            for cmd in ("SYSTEM DROP MARK CACHE", "SYSTEM DROP UNCOMPRESSED CACHE"):
                ch.command(cmd)                      # first run is "cold" for ClickHouse caches
        settings = {"log_comment": f"{TAG}:{name}", "use_query_cache": 0,
                    "max_execution_time": 900, "max_memory_usage": 3500000000}
        try:
            with ch.query_row_block_stream(sql, settings=settings) as stream:
                for _ in stream:                     # read and discard, so Python memory stays flat
                    pass
        except Exception as exc:
            print(f"{name} run {i + 1} FAILED: {str(exc)[:150]}")
            break
    print(f"done {name}", flush=True)

ch.command("SYSTEM FLUSH LOGS")
rows = ch.query(f"""
    SELECT replaceOne(log_comment, '{TAG}:', '') AS dataset,
           count() AS runs,
           round(median(query_duration_ms)) AS median_ms,
           max(read_rows) AS read_rows,
           round(max(read_bytes) / 1048576, 1) AS read_mib,
           round(max(memory_usage) / 1048576, 1) AS peak_mem_mib
    FROM system.query_log
    WHERE type = 'QueryFinish' AND event_date >= today() - 1 AND log_comment LIKE '{TAG}:%'
    GROUP BY dataset ORDER BY median_ms DESC""").result_rows

os.makedirs("results", exist_ok=True)
with open(f"results/measure_{TAG}.csv", "w", encoding="utf-8") as f:
    f.write("dataset,runs,median_ms,read_rows,read_mib,peak_mem_mib\n")
    for r in rows:
        f.write(",".join(str(x) for x in r) + "\n")
        print(r)
print(f"saved results/measure_{TAG}.csv")