# Drill 3 — Old Timestamps and Event-Time Handling

**Date:** 30 November 2026  
**Status:** Successful — separate window updates, final aggregation, and too-late handling confirmed.

**Clock note:** Times are UTC (container clock, about 30 seconds ahead of Binance's); Discord shows local time.

## 1. Baseline

Command:

```powershell
python scripts\drill_snapshot.py drill3_before
```

Timestamp: `2026-11-30 07:23:44 UTC`

Results:

- Flink job: `klines-stream=RUNNING`
- Kafka messages: 5,467
- Keyed BTCUSDT events: 5,465 distinct
- Bronze Flink records: 5,465 distinct
- Quarantine: 0
- Late events: 0
- Silver: 5,458 distinct
- Gold hourly: 5,460 candles across 91 windows
- Archive: 5,466 distinct records
- Two newest Kafka messages had not yet been flushed to the archive.

The reconciliation reported no missing events or duplicate copies.

The window validation compared 1,090 five-minute windows:

- Bronze windows without rollups: 0
- Rollups without Bronze candles: 0
- Candle-count differences: 0
- Value differences: 0

**Baseline result:** Passed.

## 2. Inject events within the allowed lateness period

Command:

```powershell
python scripts\inject_events.py late-in
```

Output:

```text
sent ETHUSDT|1m|1796022960000, window starts 07:15 UTC
sent ETHUSDT|1m|1796023020000, window starts 07:15 UTC
```

After waiting approximately one minute, the following query was executed:

```sql
SELECT window_start, candle_count, close_price, version
FROM medallion_warehouse.candles_5m
WHERE symbol = 'ETHUSDT'
ORDER BY window_start, version
FORMAT PrettyCompact
```

Observed result:

```text
window_start             candle_count  close_price  version
2026-11-30 07:15:00.000  2             3010         1796023492082
```

The same query was executed a second time and returned the same result.

**Flink log evidence — separate window updates:**

The first Flink log search showed two separate rollup updates for the same ETHUSDT window:

```text
rollup ETHUSDT window=1796022900000 candles=1
rollup ETHUSDT window=1796022900000 candles=2
```

This confirms that the window was updated first with one candle and then with two candles.

The SQL query captured only the final version, containing both injected candles, with a count of 2 and a close price of 3010.

A subsequent retest was performed while the Flink job was down. In that run, the logs showed only `candles=2`, because both events were replayed together rather than being processed as two separate updates.

**Result:** Both separate window updates were confirmed in the original Flink logs, and the final aggregation was confirmed by the SQL query.

## 3. Inject an event outside the allowed lateness period

Command:

```powershell
python scripts\inject_events.py too-late
```

Output:

```text
sent ETHUSDT|1m|1796012760000 (180 minutes old)
```

Queried the late-events table:

```sql
SELECT reason, symbol, open_time
FROM medallion_warehouse.late_events
```

Observed result:

```text
too_late  ETHUSDT  2026-11-30 04:26:00.000
```

Queried non-BTCUSDT Bronze records:

```sql
SELECT symbol, count()
FROM medallion_warehouse.bronze_market_candles
WHERE source = 'flink' AND symbol != 'BTCUSDT'
GROUP BY symbol
```

Observed result:

```text
ETHUSDT  2
```

**Result:** The too-late event was found in the late-events table, and the two within-window ETHUSDT events were present in Bronze.

## 4. Post-injection snapshot

Command:

```powershell
python scripts\drill_snapshot.py drill3_after
```

Timestamp: `2026-11-30 07:27:01 UTC`

Results:

- Flink job: `klines-stream=RUNNING`
- Kafka messages: 5,474
- Keyed BTCUSDT events: 5,469 distinct
- Bronze Flink records: 5,469 distinct
- Quarantine: 0
- Snapshot-reported late events: 0
- Silver: 5,458 distinct
- Gold hourly: 5,460 candles across 91 windows
- Archive: 5,466 distinct records
- Eight newest Kafka messages had not yet been flushed to the archive.

The snapshot reported no missing events or duplicate copies.

Window validation:

- Compared: 1,091 windows
- Missing windows: 0
- Extra windows: 0
- Candle-count differences: 0
- Value differences: 0

**Observation:** The snapshot's late-event count was zero, despite the earlier direct query returning the ETHUSDT `too_late` record. The snapshot's reconciliation totals also focus on BTCUSDT, so the direct query is the evidence for the injected ETHUSDT records.

## 5. Cleanup

After capturing the post-injection snapshot, the demo records were removed.

```powershell
docker exec crypto-clickhouse clickhouse-client --query "ALTER TABLE medallion_warehouse.bronze_market_candles DELETE WHERE source = 'flink' AND symbol != 'BTCUSDT' SETTINGS mutations_sync = 1"

docker exec crypto-clickhouse clickhouse-client --query "ALTER TABLE medallion_warehouse.candles_5m DELETE WHERE symbol != 'BTCUSDT' SETTINGS mutations_sync = 1"

docker exec crypto-clickhouse clickhouse-client --query "TRUNCATE TABLE medallion_warehouse.late_events"
```

The commands completed without reported errors.

## 6. Rebuild downstream models

Command:

```powershell
python scripts\dbt_env.py run --select path:models/crypto
```

Results:

- `silver_market_candles`: PASS
- `gold_daily_price_summary`: PASS
- `gold_hourly_market_stats`: PASS
- `gold_daily_volatility`: PASS
- `gold_daily_volume_profile`: PASS

Final dbt result:

```text
Completed successfully
PASS=5 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=5
```

## 7. Pipeline Monitor observations

The following notification was observed:

**12:54 PM — WARN**

- Two one-minute price moves above 2.0% in the last 24 hours.

This warning was a bug in my monitor: it compared the injected ETHUSDT candle (about 3,000) with BTCUSDT (about 59,000) in the same minute, producing a false jump. After adding a symbol filter, the same check went from WARN (2) to OK (0).

## 8. Conclusion

The drill confirmed that:

- Events within the allowed lateness period contributed to the final five-minute aggregation.
- Flink logs confirmed two separate updates to the same window: first `candles=1`, then `candles=2`.
- The final SQL aggregation contained both injected candles.
- An event 180 minutes old was recorded in the late-events table with reason `too_late`.
- The normal BTCUSDT pipeline remained consistent.
- All 1,091 checked windows matched Bronze.
- All five dbt crypto models rebuilt successfully.
- Demo data was cleaned up after evidence collection.

**Final verdict:** Event-time handling, separate window updates, final aggregation, and too-late event handling were demonstrated successfully.

### README limitation to record

A resent event for a minute that already exists is dropped as a duplicate if it is inside the allowed lateness, and parked in `late_events` as `too_late_duplicate` if it is older. Only a candle for a new minute updates a window.