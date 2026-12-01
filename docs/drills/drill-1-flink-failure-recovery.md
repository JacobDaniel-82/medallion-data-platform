# Drill 1 — Flink TaskManager Failure and Recovery

## Objective

Test the pipeline's ability to recover when the Flink TaskManager is stopped unexpectedly.

The objective is to verify that:

- The Flink streaming job detects the TaskManager failure.
- Kafka retains incoming messages while the TaskManager is unavailable.
- Kafka's log-end offset continues advancing while Flink's processing offset remains unchanged.
- The Flink job recovers after the TaskManager is restarted.
- The pipeline processes the pending messages without losing events.
- Silver, Gold, and the MinIO archive remain consistent with Bronze.
- The 5-minute rollups continue matching the underlying Bronze candles.

**Clock note:** Times are UTC (container clock, about 30 seconds ahead of Binance's); Discord shows local time.

---

## 1. Capture the baseline

**Command:**

```powershell
python scripts\drill_snapshot.py drill1_before
```

**Output:**

```text
# drill1_before   2026-11-30 06:11:43 UTC

Flink jobs: klines-stream=RUNNING

## reconcile_layers.py (exit code 0)
LAYER                                 EVENTS  DISTINCT  EXTRA COPIES  MISSING
Kafka topic (all messages)              5395                                -
  keyed BTCUSDT                         5393      5393             0        -
  other symbols or unkeyed                 2                                -
Dead-letter topic                          1                                -
Bronze (source=flink)                   5393      5393             0        0
Quarantine (flink)                         0                                -
Late events (parked)                       0                                -
Silver (all sources)                    5373      5373             0        0
Gold hourly (sum of candles)            5390        90             0        0
Archive (MinIO Parquet)                 5393      5393             0        0
  archive covers offsets 0..5392; Kafka ends at 5395; 3 newest messages not yet flushed (flush every 5 minutes)

Missing (bronze) = keys in Kafka that are in none of bronze, quarantine, late events or dead-letter.
Missing (silver) = bronze keys older than the newest silver candle that silver lacks (run dbt first).
Missing (gold) = silver candles in complete hours minus candles counted in gold (run dbt first).
RESULT: no events missing and no duplicates in silver, gold or the archive

## check_windows.py (exit code 0)
5-minute windows for BTCUSDT, 11-26 12:20 to 11-30 06:00 UTC
  compared: 1076
  bronze window without a rollup: 0   rollup without bronze candles: 0
  candle count differs: 0   values differ: 0
RESULT: all rollups match bronze
```

**Baseline observations:**

- Flink streaming job was running.
- Bronze contained 5,393 distinct BTCUSDT events.
- No missing events or duplicate copies were detected.
- Silver and Gold reconciliation checks passed.
- The MinIO archive contained 5,393 distinct events.
- All 1,076 compared 5-minute windows matched Bronze.

**Baseline result:** Passed.

---

## 2. Stop the Flink TaskManager

**Command:**

```powershell
docker stop crypto-flink-taskmanager
```

**Output:**

```text
crypto-flink-taskmanager
```

The TaskManager was stopped to simulate a failure in the streaming infrastructure.

---

## 3. Monitor Kafka offsets and Flink status during the interruption

The planned waiting period was four minutes. In the actual execution, I waited approximately seven minutes before restarting the TaskManager.

During the interruption, Kafka's consumer-group offset information was checked twice for additional context about message accumulation.

**Note:** Flink maintains its own source offsets through checkpoints. The Kafka consumer-group membership output is not used to determine whether the Flink job is running. The important evidence is the Flink job state and its task status.

### First Kafka offset check

**Command:**

```powershell
docker exec crypto-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group flink-klines
```

**Output:**

```text
Consumer group 'flink-klines' has no active members.

GROUP           TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
flink-klines    binance.klines.1m 0          5403            5412            9               -               -               -
```

The reported offsets were:

- Current offset: 5403
- Log-end offset: 5412
- Reported lag: 9 messages

These figures provide context for the messages accumulating in Kafka.

### Check Flink job status

**Command:**

```powershell
curl.exe -s http://localhost:8083/jobs/overview
```

**Output:**

```json
{"jobs":[{"jid":"d26ad7d77d5abea7dbfa3135cb728919","name":"klines-stream","start-time":1796017486489,"end-time":-1,"duration":2639923,"state":"RESTARTING","last-modification":1796020123580,"tasks":{"running":0,"canceling":0,"canceled":3,"total":4,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1}}]}
```

**Observation:**

The Flink job entered the `RESTARTING` state. No tasks were running, and one task had failed. This confirmed that the TaskManager interruption affected the streaming job as expected.

### Second Kafka offset check

After allowing more time for the interruption, Kafka's offsets were checked again.

**Command:**

```powershell
docker exec crypto-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group flink-klines
```

**Output:**

```text
Consumer group 'flink-klines' has no active members.

GROUP           TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
flink-klines    binance.klines.1m 0          5403            5413            10              -               -               -
```

The reported offsets were:

- Current offset remained at 5403.
- Log-end offset increased from 5412 to 5413.
- Reported lag increased from 9 to 10 messages.

**Observation:** Kafka's log-end offset continued advancing while the reported processing offset remained unchanged. This supports the conclusion that incoming messages were retained in Kafka during the interruption.

The Flink job's `RESTARTING` state, rather than consumer-group membership, is the evidence that the streaming job was affected.

---

## 4. Restart the TaskManager and verify recovery

**Command:**

```powershell
docker start crypto-flink-taskmanager
```

**Output:**

```text
crypto-flink-taskmanager
```

After restarting the TaskManager, the Flink job status was checked again.

**Command:**

```powershell
curl.exe -s http://localhost:8083/jobs/overview
```

**Output:**

```json
{"jobs":[{"jid":"d26ad7d77d5abea7dbfa3135cb728919","name":"klines-stream","start-time":1796017486489,"end-time":-1,"duration":2859196,"state":"RUNNING","last-modification":1796020202402,"tasks":{"running":4,"canceling":0,"canceled":0,"total":4,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0}}]}
```

**Observation:**

The Flink job successfully returned to the `RUNNING` state.

All four tasks were running, with no failed or canceled tasks. This confirmed that the streaming job recovered after the TaskManager was restarted.

---

## 5. Rebuild Silver and Gold using dbt

After confirming that Flink had recovered, the crypto dbt models were executed to rebuild the downstream layers.

**Command:**

```powershell
python scripts\dbt_env.py run --select path:models/crypto
```

**Output:**

```text
06:32:47  Running with dbt=1.12.6
06:32:48  Registered adapter: clickhouse=1.10.3
06:32:50  Found 13 models, 35 data tests, 2 sources, 547 macros
06:32:50
06:32:50  Concurrency: 1 threads (target='dev')
06:32:50
06:32:52  1 of 5 START sql table model `medallion_warehouse`.`silver_market_candles` ..... [RUN]
06:32:53  1 of 5 OK created sql table model `medallion_warehouse`.`silver_market_candles`  [OK in 0.64s]
06:32:53  2 of 5 START sql table model `medallion_warehouse`.`gold_daily_price_summary` .. [RUN]
06:32:53  2 of 5 OK created sql table model `medallion_warehouse`.`gold_daily_price_summary`  [OK in 0.29s]
06:32:53  3 of 5 START sql table model `medallion_warehouse`.`gold_hourly_market_stats` .. [RUN]
06:32:54  3 of 5 OK created sql table model `medallion_warehouse`.`gold_hourly_market_stats`  [OK in 0.63s]
06:32:54  4 of 5 START sql table model `medallion_warehouse`.`gold_daily_volatility` ..... [RUN]
06:32:54  4 of 5 OK created sql table model `medallion_warehouse`.`gold_daily_volatility`  [OK in 0.38s]
06:32:54  5 of 5 START sql table model `medallion_warehouse`.`gold_daily_volume_profile` . [RUN]
06:32:54  5 of 5 OK created sql table model `medallion_warehouse`.`gold_daily_volume_profile`  [OK in 0.29s]
06:32:54
06:32:54  Finished running 5 table models in 0 hours 0 minutes 4.03 seconds (4.03s).
06:32:54
06:32:54  Completed successfully
06:32:54
06:32:54  Done. PASS=5 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=5
```

**Observation:**

All five selected crypto models completed successfully:

- `silver_market_candles`
- `gold_daily_price_summary`
- `gold_hourly_market_stats`
- `gold_daily_volatility`
- `gold_daily_volume_profile`

dbt completed with **5 PASS, 0 WARN, 0 ERROR**.

---

## 6. Capture the post-recovery snapshot

**Command:**

```powershell
python scripts\drill_snapshot.py drill1_after
```

**Output:**

```text
# drill1_after   2026-11-30 06:33:41 UTC

Flink jobs: klines-stream=RUNNING

## reconcile_layers.py (exit code 0)
LAYER                                 EVENTS  DISTINCT  EXTRA COPIES  MISSING
Kafka topic (all messages)              5417                                -
  keyed BTCUSDT                         5415      5415             0        -
  other symbols or unkeyed                 2                                -
Dead-letter topic                          1                                -
Bronze (source=flink)                   5415      5415             0        0
Quarantine (flink)                         0                                -
Late events (parked)                       0                                -
Silver (all sources)                    5414      5414             0        0
Gold hourly (sum of candles)            5400        90             0        0
Archive (MinIO Parquet)                 5416      5416             0        0
  archive covers offsets 0..5415; Kafka ends at 5417; 2 newest messages not yet flushed (flush every 5 minutes)

Missing (bronze) = keys in Kafka that are in none of bronze, quarantine, late events or dead-letter.
Missing (silver) = bronze keys older than the newest silver candle that silver lacks (run dbt first).
Missing (gold) = silver candles in complete hours minus candles counted in gold (run dbt first).
RESULT: no events missing and no duplicates in silver, gold or the archive

## check_windows.py (exit code 0)
5-minute windows for BTCUSDT, 11-26 12:20 to 11-30 06:20 UTC
  compared: 1080
  bronze window without a rollup: 0   rollup without bronze candles: 0
  candle count differs: 0   values differ: 0
RESULT: all rollups match bronze
```

**Post-recovery observations:**

- Flink was running successfully.
- Bronze contained 5,415 distinct BTCUSDT events.
- No missing events were reported.
- No duplicate copies were reported in Bronze, Silver, Gold, or the archive.
- Quarantine and late-event counts remained zero.
- The archive contained 5,416 distinct events, with the two newest Kafka messages not yet flushed. This is expected because the archive flushes every five minutes.
- All 1,080 compared 5-minute windows matched Bronze.
- No missing rollups, extra rollups, candle-count differences, or value differences were detected.

---

## 7. Pipeline Monitor observations

The monitoring notifications also captured the failure and recovery during the drill.

### 11:14 AM — Recovery notification

```text
Medallion pipeline checks [RECOVERED] crypto/flink_job_running: 1 klines-stream job(s) with all tasks running

Medallion pipeline checks [RECOVERED] crypto/bronze_live_freshness: 1.0 minutes since the latest record
[RECOVERED] crypto/bronze_live_candles_last_hour: 57 distinct live candles in the last hour
[RECOVERED] crypto/candle_gap_minutes_6h: 0 missing candle minutes in the last 6 hours
```

### 11:49 AM — Failure detected

```text
Medallion pipeline checks [ERROR] crypto/flink_job_running: 0 klines-stream job(s) with all tasks running

Medallion pipeline checks [WARN] crypto/bronze_live_freshness: 5.9 minutes since the latest record
[WARN] crypto/candle_gap_minutes_6h: 4 missing candle minutes in the last 6 hours
```

### 11:59 AM — Recovery notification

```text
Medallion pipeline checks [RECOVERED] crypto/flink_job_running: 1 klines-stream job(s) with all tasks running

[ERROR] crypto/bronze_live_candles_last_hour: 47 distinct live candles in the last hour

Medallion pipeline checks [RECOVERED] crypto/bronze_live_freshness: 0.9 minutes since the latest record
[RECOVERED] crypto/bronze_live_candles_last_hour: 57 distinct live candles in the last hour
[RECOVERED] crypto/candle_gap_minutes_6h: 0 missing candle minutes in the last 6 hours
```

**Monitoring observations:**

- The monitoring system detected that no Flink job had all tasks running.
- Live data freshness increased during the interruption.
- Four missing candle minutes were temporarily reported in the six-hour gap check.
- After recovery, the Flink job returned to a healthy state.
- Live freshness and candle-gap checks returned to their recovered state.
- The live candle count briefly generated an error notification during recovery, but subsequently returned to 57 distinct candles.

---

## 8. Final result

**Status: SUCCESSFUL**

The Flink TaskManager failure and recovery drill completed successfully.

| Validation | Result |
|---|---|
| TaskManager stopped successfully | Passed |
| Flink failure detected | Passed — job entered `RESTARTING` |
| Kafka log-end offset advanced during interruption | Confirmed — 5412 to 5413 |
| Reported Kafka lag during interruption | Increased from 9 to 10 |
| TaskManager restarted successfully | Passed |
| Flink job recovered | Passed — 4/4 tasks running |
| dbt crypto models | Passed — 5/5 |
| Missing events after recovery | 0 |
| Duplicate copies in Silver, Gold, and archive | 0 |
| 5-minute rollup consistency | Passed — 1,080 windows |
| Pipeline Monitor failure and recovery notifications | Confirmed |

### Conclusion

The drill demonstrated that the pipeline can tolerate a temporary Flink TaskManager failure while Kafka retains incoming messages.

During the interruption, the Flink job entered the `RESTARTING` state, with zero running tasks and one failed task. Kafka's log-end offset continued advancing while the reported processing offset remained unchanged, providing supporting evidence that messages were accumulating rather than being lost.

After the TaskManager was restarted, the Flink job recovered with all four tasks running.

The downstream dbt models then completed successfully. Post-recovery reconciliation reported no missing events or duplicate copies in Bronze, Silver, Gold, or the archive. All 1,080 checked 5-minute rollup windows matched Bronze.

The Pipeline Monitor also recorded the failure and subsequent recovery through its error, warning, and recovered notifications.

**Final verdict:** The pipeline successfully recovered from the TaskManager interruption, and the post-recovery data consistency checks passed.