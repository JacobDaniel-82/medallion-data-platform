# Drill 5 — Historical Day Deletion and Archive Replay

**Date:** 30 November 2026  
**Status:** PASS

**Clock note:** Times are UTC (container clock, about 30 seconds ahead of Binance's); Discord shows local time.

## 1. Dry-run verification

**Command:**

```powershell
python scripts\replay_day.py 2026-11-27 --dry-run
```

**Output:**

```text
Day 2026-11-27
  archive:        1440 messages, 1440 distinct candles
  bronze before:  1440 rows, 1440 distinct candles, 0 extra copies
Dry run, nothing changed.
```

The dry-run confirmed that the archive contained 1,440 distinct candles for November 27 and that Bronze initially contained the same 1,440 distinct candles.

No data was changed during this check.

## 2. Capture the baseline snapshot

**Command:**

```powershell
python scripts\drill_snapshot.py drill5_before
```

**Timestamp:** `2026-11-30 07:38:05 UTC`

**Results:**

- Flink job: `klines-stream=RUNNING`
- Kafka topic: 5,487 messages
- Keyed BTCUSDT: 5,480 distinct; 0 extra copies
- Other symbols or unkeyed: 7
- Dead-letter topic: 3 messages
- Bronze (`source=flink`): 5,480 distinct; 0 missing
- Quarantine: 0
- Late events: 0
- Silver: 5,469 distinct; 0 missing
- Gold hourly: 5,460 candles across 91 windows
- Archive: 5,480 distinct messages; 0 extra copies

**Archive coverage:** Offsets `0..5479`. Kafka ended at offset count `5486`, with seven newest messages not yet flushed.

**Baseline reconciliation:** No missing events and no duplicates in Silver, Gold, or the archive.

**Baseline window check:** 1,093 windows compared; all rollups matched Bronze.

## 3. Delete the historical Bronze records

The historical Bronze records for November 27 were deleted to simulate a data-loss scenario.

**Command:**

```powershell
docker exec crypto-clickhouse clickhouse-client --query "ALTER TABLE medallion_warehouse.bronze_market_candles DELETE WHERE source = 'flink' AND toDate(open_time) = '2026-11-27' SETTINGS mutations_sync = 1"
```

The command completed without reporting an error.

## 4. Replay the archived day

The archived data for November 27 was replayed into Bronze.

**Command:**

```powershell
python scripts\replay_day.py 2026-11-27
```

**Output:**

```text
Day 2026-11-27
  archive:        1440 messages, 1440 distinct candles
  bronze before:  0 rows, 0 distinct candles, 0 extra copies
  reloaded:       1440 rows into bronze, 0 rejected by the contract
  bronze after:   1440 rows, 1440 distinct candles, 0 extra copies
RESULT: distinct candles in bronze vs the archive of the original run: MATCH. Now run dbt so silver and gold pick up the reloaded day.
```

The replay restored all 1,440 archived candles into Bronze.

- Records reloaded: 1,440
- Records rejected by the contract: 0
- Bronze after replay: 1,440 rows
- Distinct candles after replay: 1,440
- Extra copies: 0

The restored distinct candle count matched the original archive.

**Replay verdict: MATCH.**

## 5. Run dbt transformations

After replaying the historical records, the crypto dbt models were executed.

**Command:**

```powershell
python scripts\dbt_env.py run --select path:models/crypto
```

**Results:**

- `silver_market_candles`: OK
- `gold_daily_price_summary`: OK
- `gold_hourly_market_stats`: OK
- `gold_daily_volatility`: OK
- `gold_daily_volume_profile`: OK

**Final dbt summary:**

```text
Completed successfully
Done. PASS=5 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=5
```

All five selected models completed successfully.

## 6. Capture the post-replay snapshot

**Command:**

```powershell
python scripts\drill_snapshot.py drill5_after
```

**Timestamp:** `2026-11-30 07:39:46 UTC`

**Results:**

- Flink job: `klines-stream=RUNNING`
- Kafka topic: 5,488 messages
- Keyed BTCUSDT: 5,481 distinct; 0 extra copies
- Other symbols or unkeyed: 7
- Dead-letter topic: 3 messages
- Bronze (`source=flink`): 5,481 distinct; 0 missing
- Quarantine: 0
- Late events: 0
- Silver: 5,481 distinct; 0 missing
- Gold hourly: 5,460 candles across 91 windows
- Archive: 5,488 distinct messages; 0 extra copies

**Archive coverage:** Offsets `0..5487`. Kafka ended at offset count `5488`, with one newest message not yet flushed.

**Post-replay reconciliation:** No missing events and no duplicates in Silver, Gold, or the archive.

**Post-replay window check:**

- Windows compared: 1,094
- Bronze window without rollup: 0
- Rollup without Bronze candles: 0
- Candle-count differences: 0
- Value differences: 0

**Result:** `all rollups match bronze`.

## 7. Important behaviour and limitations

- The replay restores historical records into Bronze using the MinIO archive as the source of truth.
- Silver may not gain additional historical records for that day if batch-source rows already cover the same date. The overall Silver count increased between snapshots while live ingestion continued, so aggregate counts alone do not isolate the historical day's contribution.
- This replay does not regenerate the five-minute rollups. The window check nevertheless passed, with all 1,094 compared windows matching Bronze.

These limitations distinguish what the replay directly demonstrated from what the aggregate reconciliation and window checks validated.

## 8. Final result

**Status: PASS**

The dry-run verified the original archive count, the historical Bronze records were deleted, and replay restored all 1,440 distinct candles with zero rejected records.

The replay verdict was `MATCH`, all five dbt models passed, and the final reconciliation and five-minute window checks reported no missing records, duplicates, or rollup mismatches.

| Validation | Result |
|---|---|
| Dry-run archive verification | Passed — 1,440 distinct candles |
| Historical Bronze deletion | Completed |
| Archive replay | Passed — 1,440 records restored |
| Rejected replay records | 0 |
| Replay comparison | MATCH |
| dbt crypto models | Passed — 5/5 |
| Flink job after replay | RUNNING |
| Missing events | 0 |
| Duplicate copies | 0 |
| 5-minute rollup consistency | Passed — 1,094 windows |
| Archive reconciliation | Passed |

### Conclusion

The drill demonstrated that historical Bronze data can be restored from the MinIO archive after deletion.

All 1,440 archived candles were successfully replayed, with no contract rejections or duplicate copies. The downstream dbt transformations completed successfully, and the final reconciliation and window checks confirmed consistency across the validated data layers.

**Final verdict:** Historical archive replay worked successfully, restoring all 1,440 candles with zero rejected records and no detected reconciliation or rollup mismatches.