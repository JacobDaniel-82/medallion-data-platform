# Drill 4 — Schema-Breaking and Garbage Messages

**Date:** 30 November 2026  
**Status:** PASS

**Clock note:** Times are UTC (container clock, about 30 seconds ahead of Binance's); Discord shows local time.

## 1. Capture the baseline snapshot

**Command:**

```powershell
python scripts\drill_snapshot.py drill4_before
```

**Timestamp:** `2026-11-30 07:33:46 UTC`

**Results:**

- Flink job: `klines-stream=RUNNING`
- Kafka topic: 5,480 messages
- Keyed BTCUSDT: 5,475 distinct; 0 extra copies
- Other symbols or unkeyed: 5
- Dead-letter topic: 1 message
- Bronze (`source=flink`): 5,475 distinct; 0 missing
- Quarantine: 0
- Late events: 0
- Silver: 5,469 distinct; 0 missing
- Gold hourly: 5,460 candles across 91 windows
- Archive: 5,480 distinct messages; 0 extra copies

The archive covered offsets `0..5479`. Kafka ended at offset count `5480`, with one newest message not yet flushed.

**Baseline reconciliation:** No missing events and no duplicates in Silver, Gold, or the archive.

**Baseline window check:** 1,092 windows compared, with:

- Missing rollups: 0
- Extra rollups: 0
- Candle-count differences: 0
- Value differences: 0

## 2. Inject malformed messages

**Commands:**

```powershell
python scripts\inject_events.py bad-schema
python scripts\inject_events.py garbage
```

**Results:**

- `bad-schema`: Sent valid JSON that breaks the schema, with a missing `close_price` and invalid `open_price`.
- `garbage`: Sent a message that is not JSON.

These two inputs were used to test whether the pipeline could reject malformed records without disrupting normal processing.

## 3. Inspect the dead-letter topic

First, check the DLQ message count.

**Command:**

```powershell
docker exec crypto-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic binance.klines.1m.dlq
```

**Output:**

```text
binance.klines.1m.dlq:0:3
```

The DLQ contained 3 messages, up from the baseline count of 1.

Next, inspect the first three messages in the dead-letter topic.

**Command:**

```powershell
docker exec crypto-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic binance.klines.1m.dlq --from-beginning --max-messages 3 --timeout-ms 15000
```

**Observed messages:**

1. An older, pre-existing `BADUSDT` schema-invalid message.
2. The newly injected `BADUSDT` message, rejected because `close_price` was required and `open_price` did not match the numeric pattern.
3. The newly injected garbage message, rejected with `not valid JSON`.

Consumer output ended with:

```text
Processed a total of 3 messages
```

**Observations:**

- The DLQ count increased from 1 to 3.
- The newly injected schema-invalid message was routed to the DLQ.
- The non-JSON message was also routed to the DLQ.
- Neither malformed message was accepted into the normal processing path.

This confirms that both malformed inputs were handled by the dead-letter mechanism.

## 4. Capture the post-injection snapshot

**Command:**

```powershell
python scripts\drill_snapshot.py drill4_after
```

**Timestamp:** `2026-11-30 07:36:07 UTC`

**Results:**

- Flink job: `klines-stream=RUNNING`
- Kafka topic: 5,485 messages
- Keyed BTCUSDT: 5,478 distinct; 0 extra copies
- Other symbols or unkeyed: 7
- Dead-letter topic: 3 messages
- Bronze (`source=flink`): 5,478 distinct; 0 missing
- Quarantine: 0
- Late events: 0
- Silver: 5,469 distinct; 0 missing
- Gold hourly: 5,460 candles across 91 windows
- Archive: 5,480 distinct messages; 0 extra copies

The archive still covered offsets `0..5479`. Kafka ended at offset count `5485`, with five newest messages not yet flushed.

This is consistent with the configured five-minute archive flush interval.

**Post-injection reconciliation:** No missing events and no duplicates in Silver, Gold, or the archive.

**Post-injection window check:** 1,093 windows compared, with:

- Missing rollups: 0
- Extra rollups: 0
- Candle-count differences: 0
- Value differences: 0

## 5. Final result

**Status: PASS**

The pipeline successfully rejected both malformed inputs into the dead-letter topic while preserving the normal BTCUSDT processing path.

The DLQ count increased from 1 to 3, accounting for the two newly injected failures. Flink remained in the `RUNNING` state, Bronze reconciliation reported zero missing events, and all 1,093 checked five-minute windows matched Bronze.

The archive's five newest messages had not yet reached the next flush at snapshot time. This was expected because the archive uses a five-minute flush interval.

| Validation | Result |
|---|---|
| Baseline pipeline health | Passed |
| Schema-breaking message injected | Passed |
| Non-JSON garbage message injected | Passed |
| Schema-invalid message routed to DLQ | Confirmed |
| Garbage message routed to DLQ | Confirmed |
| DLQ count | Increased from 1 to 3 |
| Flink job after injection | RUNNING |
| Missing Bronze events | 0 |
| Duplicate copies | 0 |
| 5-minute rollup consistency | Passed — 1,093 windows |
| Archive reconciliation | Passed |

### Conclusion

The drill demonstrated that malformed messages can be isolated through the dead-letter mechanism without disrupting the normal streaming pipeline.

Both the schema-breaking JSON message and the non-JSON garbage message were routed to the DLQ. The normal BTCUSDT processing path remained healthy, and the post-injection reconciliation and window checks reported no missing events, duplicate copies, or rollup inconsistencies.

**Final verdict:** Schema validation and dead-letter handling worked successfully, with the normal pipeline remaining operational.