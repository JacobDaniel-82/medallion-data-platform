# Runbook

First stop for every alert: the Pipeline Health tab in Superset, or run:

`docker exec crypto-airflow-scheduler python /opt/airflow/scripts/run_checks.py`

## Pipeline and Data Quality Alerts

| Alert | What it means | Check | Fix |
|---|---|---|---|
| `bronze_live_freshness` / `bronze_live_candles_last_hour` | NiFi is not inserting candles | `docker ps`, NiFi UI (group running? funnel queue?) | Start NiFi or the group. Gaps heal with the next daily batch. The volume check stays red up to an hour |
| `bronze_batch_freshness`, `*_last_build` | A daily DAG did not run (laptop off, DAG paused) | Airflow UI, DAG pause state | Unpause and trigger the DAG |
| `[PIPELINE FAILED]` / `[PIPELINE RETRY]` | A task failed | Airflow, task Logs, first Error line | Fix the cause, trigger the DAG again. The previous data is untouched |
| `monitor cannot reach ClickHouse` | Database down | `docker ps`, `docker start crypto-clickhouse` | Start it, and the recovery message follows |
| `live_reject_rate`, `baserow_reject_rate` | Many records failing the contract | Quarantine tables, grouped by `failed_rules` | Fix the source. The loader already rolled back a bad load |
| `bronze_to_silver_*`, `silver_to_gold_*` | Layers disagree | Was dbt run after the last load? | Run the DAG so dbt rebuilds |
| `candle_gap_minutes_6h` | Candles missing | Which minutes (bronze, grouped by minute) | Trigger `crypto_medallion_pipeline`, the batch refills them |
| `price_jumps_over_2pct_24h` | A one-minute move above 2% | Compare with Binance for that minute | Warning only. A real crash needs no action |
| dbt test failure | A model broke a rule | `dbt test`, then look at the failing rows | Fix the model or the source data |

## Streaming Pipeline Alerts (Kafka, Flink and Archive)

| Alert or symptom | Meaning | Response |
|---|---|---|
| `flink_job_running` error | The job is not running, or a task is waiting | `docker exec crypto-flink-jobmanager flink list`. If RESTARTING, start the TaskManager (`docker start crypto-flink-taskmanager`) and do not resubmit. If nothing runs: `docker exec crypto-flink-jobmanager sh -c "tr -d '\r' < /opt/jobs/start_job.sh \| sh"` |
| Consumer lag growing | Flink is slow or down | `kafka-consumer-groups.sh --describe --group flink-klines`, then check the job |
| Dead-letter topic growing | Invalid messages | Read it with `kafka-console-consumer.sh --topic binance.klines.1m.dlq --from-beginning`, fix the source |
| Rows in `late_events` | Events beyond the allowed lateness | Informational. Reload the day from the archive if the data is needed |
| `archive_status.py` not contiguous | Archiver gap | Check `docker logs crypto-archiver`. If the topic was recreated, clear `binance/` in the bucket and restart the archiver |
| A day missing from bronze | Data loss | `python scripts\replay_day.py YYYY-MM-DD`, then `python scripts\dbt_env.py run --select path:models/crypto` |

## Quarantine: Show Rejected Records and Why

```sql
SELECT
    table_name,
    row_id,
    arrayStringConcat(failed_rules, ',') AS reason
FROM medallion_warehouse.quarantine_baserow_rows
ORDER BY quarantined_at DESC
LIMIT 20;
```

## Reset to Green After Testing

Remove test rows, then run both daily DAGs and the checks.

1. Remove Baserow test rows:

   `ALTER TABLE medallion_warehouse.bronze_baserow_rows DELETE WHERE row_id >= 900000`

2. Remove market candle test rows:

   `ALTER TABLE medallion_warehouse.bronze_market_candles DELETE WHERE source = 'smoketest'`

3. Run `crypto_medallion_pipeline`, then `baserow_medallion_pipeline`, then `run_checks.py`.