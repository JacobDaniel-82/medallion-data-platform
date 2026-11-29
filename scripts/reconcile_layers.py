import json
import os
import subprocess
import sys

import clickhouse_connect

from envfile import load_env

load_env()

TOPIC = "binance.klines.1m"
DLQ_TOPIC = "binance.klines.1m.dlq"
KB = "/opt/kafka/bin"
SYMBOL = os.getenv("RECONCILE_SYMBOL", "BTCUSDT")
HOUR = 3_600_000


def kafka(*args):
    result = subprocess.run(
        ["docker", "exec", "crypto-kafka", *args],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180,
    )
    return result.stdout


def offsets(topic):
    def one(flag):
        out = kafka(f"{KB}/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092",
                    "--topic", topic, "--time", str(flag)).strip()
        return int(out.split(":")[-1]) if out else 0
    return one(-2), one(-1)


def read_topic(topic, with_key):
    start, end = offsets(topic)
    count = end - start
    if count <= 0:
        return 0, []
    args = [f"{KB}/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092",
            "--topic", topic, "--from-beginning", "--max-messages", str(count), "--timeout-ms", "30000"]
    if with_key:
        args += ["--property", "print.key=true"]
    return count, [line for line in kafka(*args).splitlines() if line.strip()]


def dead_key(line):
    """The candle key of a dead-lettered message, if the message still contains one."""
    try:
        doc = json.loads(line)
        inner = doc.get("event")
        if inner is None and isinstance(doc.get("raw"), str):
            inner = json.loads(doc["raw"])
        return f"{inner['symbol']}|{inner['interval']}|{int(inner['open_time'])}"
    except Exception:
        return None


def main():
    ch = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database="medallion_warehouse",
    )

    def rows(sql):
        return ch.query(sql).result_rows

    def key(s, i, ms):
        return f"{s}|{i}|{int(ms)}"

    total, lines = read_topic(TOPIC, True)
    keys = [line.split("\t", 1)[0] for line in lines]
    mine = [k for k in keys if k.startswith(SYMBOL + "|")]
    kafka_keys = set(mine)
    if not kafka_keys:
        sys.exit(f"No {SYMBOL} messages in the topic.")
    times = [int(k.rsplit("|", 1)[1]) for k in kafka_keys]
    lo, hi = min(times), max(times)
    dlq_total, dlq_lines = read_topic(DLQ_TOPIC, False)
    dead = {k for k in (dead_key(line) for line in dlq_lines) if k}

    in_range = f"symbol = '{SYMBOL}' AND toUnixTimestamp64Milli(open_time) BETWEEN {lo} AND {hi}"
    bronze = [key(*r) for r in rows(
        "SELECT symbol, `interval`, toUnixTimestamp64Milli(open_time) FROM bronze_market_candles "
        f"WHERE source = 'flink' AND {in_range}")]
    quarantined = {key(*r) for r in rows(
        "SELECT symbol, `interval`, open_time_ms FROM quarantine_market_candles "
        f"WHERE source = 'flink' AND symbol = '{SYMBOL}' AND open_time_ms BETWEEN {lo} AND {hi}")}
    late = {key(*r) for r in rows(
        f"SELECT symbol, `interval`, toUnixTimestamp64Milli(open_time) FROM late_events WHERE {in_range}")}
    silver = [key(*r) for r in rows(
        f"SELECT symbol, `interval`, toUnixTimestamp64Milli(open_time) FROM silver_market_candles WHERE {in_range}")]
    silver_max = rows("SELECT toUnixTimestamp64Milli(max(open_time)) FROM silver_market_candles")[0][0]

    bronze_set, silver_set = set(bronze), set(silver)
    missing = kafka_keys - (bronze_set | quarantined | late | dead)
    silver_missing = {k for k in bronze_set if int(k.rsplit("|", 1)[1]) <= silver_max} - silver_set

    # Gold is compared with silver over whole hours that are complete.
    h_lo, h_hi = lo - lo % HOUR, hi - hi % HOUR
    silver_hours = rows(
        "SELECT count() FROM silver_market_candles "
        f"WHERE symbol = '{SYMBOL}' AND toUnixTimestamp64Milli(open_time) >= {h_lo} AND toUnixTimestamp64Milli(open_time) < {h_hi}")[0][0]
    gold_sum, gold_rows, gold_hours = rows(
        "SELECT sum(candle_count), count(), uniqExact(hour_start) FROM gold_hourly_market_stats "
        f"WHERE symbol = '{SYMBOL}' AND toUnixTimestamp(hour_start) * 1000 >= {h_lo} AND toUnixTimestamp(hour_start) * 1000 < {h_hi}")[0]
    gold_sum = gold_sum or 0

    user, secret = os.environ["MINIO_ROOT_USER"], os.environ["MINIO_ROOT_PASSWORD"]
    try:
        a_rows, a_distinct, a_min, a_max = rows(
            "SELECT count(), uniqExact(kafka_offset), min(kafka_offset), max(kafka_offset) "
            f"FROM s3('http://minio:9000/archive/binance/klines/dt=*/*.parquet', '{user}', '{secret}', 'Parquet')")[0]
    except Exception as exc:
        a_rows = a_distinct = a_min = a_max = None
        print("Archive could not be read:", str(exc)[:200])
    _, kafka_end = offsets(TOPIC)

    def row(name, events="", distinct="", extra="", missing_="-"):
        print(f"{name:<36}{events!s:>8}{distinct!s:>10}{extra!s:>14}{missing_!s:>9}")

    print(f"{'LAYER':<36}{'EVENTS':>8}{'DISTINCT':>10}{'EXTRA COPIES':>14}{'MISSING':>9}")
    row("Kafka topic (all messages)", total)
    row(f"  keyed {SYMBOL}", len(mine), len(kafka_keys), len(mine) - len(kafka_keys))
    row("  other symbols or unkeyed", total - len(mine))
    row("Dead-letter topic", dlq_total)
    row("Bronze (source=flink)", len(bronze), len(bronze_set), len(bronze) - len(bronze_set), len(missing))
    row("Quarantine (flink)", len(quarantined))
    row("Late events (parked)", len(late))
    row("Silver (all sources)", len(silver), len(silver_set), len(silver) - len(silver_set), len(silver_missing))
    row("Gold hourly (sum of candles)", gold_sum, gold_hours, gold_rows - gold_hours, silver_hours - gold_sum)
    if a_rows is not None:
        row("Archive (MinIO Parquet)", a_rows, a_distinct, a_rows - a_distinct, (a_max - a_min + 1) - a_distinct)
        print(f"  archive covers offsets {a_min}..{a_max}; Kafka ends at {kafka_end - 1}; "
              f"{kafka_end - 1 - a_max} newest messages not yet flushed (flush every 5 minutes)")
    print()
    print("Missing (bronze) = keys in Kafka that are in none of bronze, quarantine, late events or dead-letter.")
    print("Missing (silver) = bronze keys older than the newest silver candle that silver lacks (run dbt first).")
    print("Missing (gold) = silver candles in complete hours minus candles counted in gold (run dbt first).")

    problems = []
    if missing:
        problems.append(f"{len(missing)} events missing between Kafka and bronze, e.g. {sorted(missing)[:3]}")
    if silver_missing:
        problems.append(f"{len(silver_missing)} bronze candles are not in silver")
    if len(silver) != len(silver_set):
        problems.append("silver contains duplicate candles")
    if silver_hours != gold_sum:
        problems.append(f"gold counts {gold_sum} candles but silver has {silver_hours}")
    if a_rows is not None and (a_max - a_min + 1) != a_distinct:
        problems.append("the archive has gaps")
    print("RESULT: " + ("; ".join(problems) if problems else "no events missing and no duplicates in silver, gold or the archive"))
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()