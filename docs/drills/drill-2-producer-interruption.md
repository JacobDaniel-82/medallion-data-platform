# Drill 2 — Producer Interruption and Backfill Recovery

## Objective

Test whether the pipeline can recover from a temporary producer outage and backfill missed market candles after the producer restarts.

The objectives are to verify that:

- The producer can be stopped without affecting the other pipeline services.
- The streaming pipeline remains operational during the producer interruption.
- The producer identifies the last processed candle when restarted.
- Missed candles are backfilled automatically.
- No events are lost during the interruption.
- Silver, Gold, and the MinIO archive remain consistent after recovery.
- The 5-minute rollups continue matching Bronze.

**Clock note:** Times are UTC (container clock, about 30 seconds ahead of Binance's); Discord shows local time.

---

## 1. Capture the baseline

**Command:**

```powershell
python scripts\drill_snapshot.py drill2_before
```

**Output:**

```text
# drill2_before   2026-11-30 06:51:46 UTC

Flink jobs: klines-stream=RUNNING

## reconcile_layers.py (exit code 0)
LAYER                                 EVENTS  DISTINCT  EXTRA COPIES  MISSING
Kafka topic (all messages)              5435                                -
  keyed BTCUSDT                         5433      5433             0        -
  other symbols or unkeyed                 2                                -
Dead-letter topic                          1                                -
Bronze (source=flink)                   5433      5433             0        0
Quarantine (flink)                         0                                -
Late events (parked)                       0                                -
Silver (all sources)                    5414      5414             0        0
Gold hourly (sum of candles)            5400        90             0        0
Archive (MinIO Parquet)                 5434      5434             0        0
  archive covers offsets 0..5433; Kafka ends at 5435; 2 newest messages not yet flushed (flush every 5 minutes)

Missing (bronze) = keys in Kafka that are in none of bronze, quarantine, late events or dead-letter.
Missing (silver) = bronze keys older than the newest silver candle that silver lacks (run dbt first).
Missing (gold) = silver candles in complete hours minus candles counted in gold (run dbt first).
RESULT: no events missing and no duplicates in silver, gold or the archive

## check_windows.py (exit code 0)
5-minute windows for BTCUSDT, 11-26 12:20 to 11-30 06:40 UTC
  compared: 1084
  bronze window without a rollup: 0   rollup without bronze candles: 0
  candle count differs: 0   values differ: 0
RESULT: all rollups match bronze
```

**Baseline observations:**

- Flink streaming job was running.
- Bronze contained 5,433 distinct BTCUSDT events.
- No missing events or duplicate copies were detected.
- Silver contained 5,414 distinct events.
- The MinIO archive contained 5,434 distinct events.
- All 1,084 compared 5-minute windows matched Bronze.
- Two newest Kafka messages had not yet been flushed to the archive, which is expected because the archive flushes every five minutes.

---

## 2. Stop the producer

**Command:**

```powershell
docker stop crypto-producer
```

**Output:**

```text
crypto-producer
```

The producer was stopped to simulate a temporary interruption in market-data ingestion.

The other pipeline services were left running.

---

## 3. Wait for the interruption period

The planned interruption period was approximately 15 minutes.

The baseline snapshot was captured at `06:51:46 UTC`. The producer's startup log appeared at `07:06:34 UTC`, an interval of approximately 14 minutes and 48 seconds from the baseline snapshot.

The exact time at which the stop command was executed was not recorded, so the actual producer downtime cannot be measured to the second. However, the recorded interval is consistent with the planned interruption period.

---

## 4. Restart the producer and inspect its logs

**Command:**

```powershell
docker start crypto-producer
```

**Output:**

```text
crypto-producer
```

After restarting the producer, its recent logs were inspected.

**Command:**

```powershell
docker logs --since 3m crypto-producer
```

**Output:**

```text
2026-11-30 07:06:34,497 INFO starting: topic=binance.klines.1m symbol=BTCUSDT
2026-11-30 07:06:34,527 INFO resuming after the candle that opened at 1796021400000
2026-11-30 07:06:36,500 INFO published 15 candles, dead-lettered 0, last open_time 1796022300000
```

**Observations:**

- The producer started successfully.
- It detected the last processed candle and resumed from the appropriate point.
- It published 15 candles to Kafka to cover the missed period.
- Zero messages were dead-lettered during the backfill.
- The producer completed the backfill successfully.

This is the key evidence for the producer recovery mechanism.

---

## 5. Rebuild Silver and Gold using dbt

After the producer restarted and backfilled the missed candles, the crypto dbt models were executed.

**Command:**

```powershell
python scripts\dbt_env.py run --select path:models/crypto
```

**Output:**

```text
07:16:27  Running with dbt=1.12.6
07:16:27  Registered adapter: clickhouse=1.10.3
07:16:29  Found 13 models, 35 data tests, 2 sources, 547 macros
07:16:29
07:16:29  Concurrency: 1 threads (target='dev')
07:16:29
07:16:35  1 of 5 START sql table model `medallion_warehouse`.`silver_market_candles` ..... [RUN]
07:16:36  1 of 5 OK created sql table model `medallion_warehouse`.`silver_market_candles`  [OK in 0.88s]
07:16:36  2 of 5 START sql table model `medallion_warehouse`.`gold_daily_price_summary` .. [RUN]
07:16:37  2 of 5 OK created sql table model `medallion_warehouse`.`gold_daily_price_summary`  [OK in 0.30s]
07:16:37  3 of 5 START sql table model `medallion_warehouse`.`gold_hourly_market_stats` .. [RUN]
07:16:37  3 of 5 OK created sql table model `medallion_warehouse`.`gold_hourly_market_stats`  [OK in 0.46s]
07:16:37  4 of 5 START sql table model `medallion_warehouse`.`gold_daily_volatility` ..... [RUN]
07:16:37  4 of 5 OK created sql table model `medallion_warehouse`.`gold_daily_volatility`  [OK in 0.29s]
07:16:38  5 of 5 START sql table model `medallion_warehouse`.`gold_daily_volume_profile` . [RUN]
07:16:38  5 of 5 OK created sql table model `medallion_warehouse`.`gold_daily_volume_profile`  [OK in 0.32s]
07:16:38
07:16:38  Finished running 5 table models in 0 hours 0 minutes 8.74 seconds (8.74s).
07:16:38
07:16:38  Completed successfully
07:16:38
07:16:38  Done. PASS=5 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=5
```

**Observations:**

All five selected crypto models completed successfully:

- `silver_market_candles`
- `gold_daily_price_summary`
- `gold_hourly_market_stats`
- `gold_daily_volatility`
- `gold_daily_volume_profile`

dbt completed with:

- PASS = 5
- WARN = 0
- ERROR = 0
- SKIP = 0

---

## 6. Capture the post-recovery snapshot

**Command:**

```powershell
python scripts\drill_snapshot.py drill2_after
```

**Output:**

```text
# drill2_after   2026-11-30 07:17:07 UTC

Flink jobs: klines-stream=RUNNING

## reconcile_layers.py (exit code 0)
LAYER                                 EVENTS  DISTINCT  EXTRA COPIES  MISSING
Kafka topic (all messages)              5461                                -
  keyed BTCUSDT                         5459      5459             0        -
  other symbols or unkeyed                 2                                -
Dead-letter topic                          1                                -
Bronze (source=flink)                   5459      5459             0        0
Quarantine (flink)                         0                                -
Late events (parked)                       0                                -
Silver (all sources)                    5458      5458             0        0
Gold hourly (sum of candles)            5460        91             0        0
Archive (MinIO Parquet)                 5460      5460             0        0
  archive covers offsets 0..5459; Kafka ends at 5460; 1 newest messages not yet flushed (flush every 5 minutes)

Missing (bronze) = keys in Kafka that are in none of bronze, quarantine, late events or dead-letter.
Missing (silver) = bronze keys older than the newest silver candle that silver lacks (run dbt first).
Missing (gold) = silver candles in complete hours minus candles counted in gold (run dbt first).
RESULT: no events missing and no duplicates in silver, gold or the archive

## check_windows.py (exit code 0)
5-minute windows for BTCUSDT, 11-26 12:20 to 11-30 07:05 UTC
  compared: 1089
  bronze window without a rollup: 0   rollup without bronze candles: 0
  candle count differs: 0   values differ: 0
RESULT: all rollups match bronze
```

**Post-recovery observations:**

- Flink remained in the `RUNNING` state.
- Bronze contained 5,459 distinct BTCUSDT events.
- No missing events were reported.
- No duplicate copies were reported.
- Quarantine and late-event counts remained zero.
- Silver contained 5,458 distinct events.
- Gold hourly contained 5,460 candles across 91 windows.
- The MinIO archive contained 5,460 distinct events.
- One newest Kafka message had not yet been flushed to the archive, which is expected because the archive flushes every five minutes.
- All 1,089 compared 5-minute windows matched Bronze.
- No missing rollups, extra rollups, candle-count differences, or value differences were detected.

---

## 7. Pipeline Monitor and Discord alert evidence

The Pipeline Monitor also generated freshness and candle-count notifications during this period. These messages provide additional evidence of the monitoring system detecting and reporting pipeline conditions.

**12:24 PM — WARN**

- The monitor reported one missing candle minute in the last six hours.
- Bronze live freshness was reported as 8.0 minutes.

**12:34 PM — ERROR followed by recovery notifications**

- The live-candles check reported 45 distinct candles in the last hour.
- A recovery notification subsequently reported Bronze freshness at 0.9 minutes.
- The live-candles count recovered to 57.
- Candle gaps recovered to 0.

These notifications are supporting monitoring evidence. The producer's restart log, 15 published candles, and post-recovery reconciliation provide the direct evidence for successful backfill and data consistency.

---

## 8. Final result

**Status: SUCCESSFUL**

The producer interruption and backfill recovery drill completed successfully.

The producer was stopped for a planned interruption of approximately 15 minutes. After restarting, it identified where it needed to resume and published 15 missed candles without dead-lettering any messages.

The downstream dbt models completed successfully, and the final reconciliation reported no missing events or duplicate copies.

All 1,089 checked 5-minute windows matched Bronze.

| Validation | Result |
|---|---|
| Baseline pipeline health | Passed |
| Producer stopped successfully | Passed |
| Approximately 15-minute interruption | Consistent with recorded timestamps |
| Producer resumed from the correct candle | Confirmed |
| Missed candles backfilled | 15 published |
| Dead-lettered during backfill | 0 |
| Flink job after recovery | RUNNING |
| dbt crypto models | Passed — 5/5 |
| Missing events after recovery | 0 |
| Duplicate copies | 0 |
| 5-minute rollup consistency | Passed — 1,089 windows |
| Archive reconciliation | Passed |
| Pipeline Monitor recovery notifications | Observed |

### Conclusion

The drill demonstrated that the pipeline can recover from a temporary producer interruption without permanently losing market data.

The producer successfully resumed from its last processed candle and backfilled 15 missed candles after restarting. Kafka and Flink continued processing the recovered data, and the downstream transformations completed successfully.

The final reconciliation and rollup checks confirmed that the recovered pipeline remained consistent across its data layers.

**Final verdict:** Producer recovery and automatic backfill worked successfully, with zero missing events and no detected duplicates.