# Medallion Data Platform

An end-to-end data engineering project that ingests data from three sources into ClickHouse and transforms each with a Medallion Architecture (bronze, silver, gold). It also makes the pipeline trustworthy: data contracts are enforced at ingestion, bad records are quarantined instead of loaded, quality and freshness checks run from bronze to gold, and monitoring sends alerts before a dashboard goes wrong.

| Source | Ingestion | Orchestration | Domain |
|---|---|---|---|
| Binance klines API (history) | Python script | Airflow | Crypto market data |
| Binance klines API (live) | Apache NiFi | NiFi (every 60 seconds) | Crypto market data |
| Baserow REST API | Python script | Airflow | E-commerce (customers, products, orders) |

## Architecture

- **Apache Kafka + Apache Flink (PyFlink):** the live pipeline. A Python producer publishes closed candles to a Kafka topic, and a Flink job validates, deduplicates and windows them into ClickHouse. See "Streaming pipeline: Kafka + Flink" below.
- **MinIO:** object storage for the raw-event Parquet archive, written by a small archiver service.
- **Apache NiFi (legacy):** the original live ingestion. Replaced after a side-by-side comparison. Kept in the `legacy` compose profile as a rollback.
- **Apache Airflow:** Four DAGs:
  - `crypto_medallion_pipeline` (02:00 UTC): load bronze, quality gate, dbt run, dbt test
  - `baserow_medallion_pipeline` (03:00 UTC): load bronze, quality gate, dbt run, dbt test
  - `pipeline_monitor` (every 5 minutes): run all checks and alert
  - `historical_crypto_ingestion`: manual batch load only
- **dbt:** Builds and tests silver and gold models (ELT inside ClickHouse), organized by source domain.
- **ClickHouse:** Stores landing, quarantine, bronze, silver and gold tables, plus the monitoring results.
- **Apache Superset:** Dashboards on silver, gold and pipeline health, using a read-only ClickHouse user.
- **Discord webhook:** Receives alerts (Slack webhooks work the same way).
- **Docker Compose:** Reproducible local environment.
- **GitHub Actions:** Continuous integration. Builds and tests all dbt models against a temporary ClickHouse on every push.

```
Binance REST API (history) -> Airflow + Python -> landing -> contract rules -> bronze | quarantine
Binance REST API (live)    -> NiFi              -> landing -> contract rules -> bronze | quarantine
Baserow REST API           -> Airflow + Python -> landing -> contract rules -> bronze | quarantine
bronze -> quality gate -> dbt -> silver -> dbt -> gold -> Superset
run_checks.py (every 5 min) -> pipeline_check_results -> Discord alerts + Superset health tab
```

![dbt lineage](docs/lineage.png)

![Dashboard](docs/dashboard.jpg)

## Data Contracts

One YAML file per source in `contracts/` describes what a valid record is and what the service levels are. The ingestion rules, the checks and the loaders read their thresholds from these files.

| Contract | Freshness warn / error | Minimum volume | Max reject rate (on breach) |
|---|---|---|---|
| `binance_klines_batch.yaml` | 26 h / 50 h | 40,000 rows per load | 1% (fail the run) |
| `binance_klines_live.yaml` | 5 min / 15 min | 50 candles per hour | 5% (alert) |
| `baserow_ecommerce.yaml` | 26 h / 50 h | 100 customers, 20 products, 1,500 orders | 3% (fail the run) |

Each contract also lists the field rules, the record rules and the warehouse checks, with a severity:
- **error:** the record is rejected, or the pipeline stops and alerts.
- **warn:** the record loads, is counted and is flagged.
- **info:** noted only, such as the overlapping live polls, which silver deduplicates.

## Ingestion Enforcement

Every source writes raw values into a landing table (ClickHouse `Null` engine, which stores nothing). Chained materialized views check each record against the contract:

- **Valid records** go to `bronze_market_candles` or `bronze_baserow_rows`.
- **Invalid records** go to `quarantine_market_candles` or `quarantine_baserow_rows`, with the list of rules they failed, kept for 90 days.

Candle rules: parsable positive prices, non-negative volume, high not below low, high and low covering open and close, a one-minute window, a minute-aligned open time, and a closed candle. Baserow rules: code formats, email format, allowed statuses (case-insensitive), quantity from 1 to 100, plausible dates, discount from 0 to 100, and positive prices.

The batch and Baserow loaders insert first and delete the previous load afterwards. If a load breaches its contract (reject rate or minimum rows), it removes what it just loaded, keeps the previous data and fails, so Airflow alerts. Rules that compare rows (duplicates, orders pointing at missing customers) cannot be checked one record at a time, so dbt tests and the monitoring checks cover them.

## Domain 1: Crypto Market Data

- Market: BTC/USDT, 1-minute candles. Batch history: rolling 30 days. Live: one poll per minute, closed candles only.
- **Bronze** (`bronze_market_candles`): validated candles from both sources, append-only, tagged `batch` or `nifi`. Overlapping polls can create duplicates here by design.
- **Silver** (`silver_market_candles`): sanity-checked, deduplicated to one row per `(symbol, interval, open_time)`, keeping the most recently ingested copy.
- **Gold:** `gold_daily_price_summary`, `gold_hourly_market_stats`, `gold_daily_volatility`, `gold_daily_volume_profile`.

## Domain 2: Baserow E-commerce

Three Baserow tables (`customers`, `products`, `orders`) hold mock data from `scripts/generate_baserow_mock_data.py`, with deliberate quality problems: duplicate customers with different email casing, missing countries, inconsistent status spelling and invalid quantities.

- **Bronze** (`bronze_baserow_rows`): every row as raw JSON. The 19 orders with invalid quantities are quarantined here and never loaded.
- **Silver:** `silver_customers`, `silver_customer_code_map`, `silver_products`, `silver_orders` (typed, cleaned, duplicates merged).
- **Gold:** `gold_order_facts`, `gold_daily_sales`, `gold_customer_summary`, `gold_product_performance`. Revenue counts only Delivered and Shipped orders.

## Quality Checks and Monitoring

- **35 dbt tests:** 13 for crypto, 22 for Baserow (keys, accepted values, referential checks, no lost orders, reconciliation of revenue).
- **21 monitoring checks** in `scripts/run_checks.py`, every result stored in `pipeline_check_results` and summarized in the view `pipeline_health_latest`:
  - Freshness (7): live and batch bronze, Baserow bronze, and the last build of four silver and gold tables
  - Volume (5): live candles per hour, batch rows, and rows per Baserow table
  - Quarantine rates (3): live, batch and Baserow
  - Reconciliation (4): bronze to silver to gold for candles and orders
  - Anomalies (2): one-minute price jumps above 2% (warn only, real crashes must not be rejected) and missing candle minutes
- **Quality gates:** before dbt runs, the daily DAGs run the bronze checks (row counts, reject rates, candle gaps). If one fails, dbt does not run, so silver, gold and the dashboard go stale instead of wrong.
- **Alerts** go to Discord only when a check changes state, plus a recovery message, so a long outage does not spam the channel. Airflow also alerts on every task retry and failure, and the monitor sends one alert if it cannot reach ClickHouse.
- **Superset health tab:** check status, live freshness trend, rejected records per hour and the reasons.

See `docs/runbook.md` for what each alert means and how to respond.

## Failure Rehearsal

| What was broken | What happened |
|---|---|
| NiFi stopped | Freshness warned at 5 minutes and errored at 15, both with Discord alerts, and recovered after restart |
| Four bad Baserow records sent through the landing table | All four quarantined with their rule names (`quantity_range`, `status_allowed`, `discount_range`, `email_format`), the valid record in the same insert loaded, and reconciliation warned until cleanup |
| Load breaching a stricter contract (reject limit 0.5%) | Loader rolled back, bronze stayed unchanged, retry and failure alerts sent, downstream tasks skipped |
| ClickHouse stopped | One alert on the outage and one on recovery |
| Broken dbt model | The broken model failed alone and the others built, so silver and gold stayed intact |
| Impossible candle (high below low) | Quarantined with the failed rule names and never reached bronze |
| Laptop off overnight, repeatedly | Freshness and gap errors on the next start, and recovery messages once the batch reload and NiFi caught up |
| DNS failure and ClickHouse memory limit (before alerting existed) | Airflow retried and failed visibly. These incidents are why task retry and failure alerts were added |

## Known Limitations

- If Docker or Airflow itself is down, nothing can send alerts. An external heartbeat service would cover this.
- NiFi's funnel queue (permanently rejected requests) is not monitored directly, only through the live volume and freshness checks.
- A deleted customer or product is caught by dbt tests only after gold has been rebuilt.
- The contract protects the ingestion path. Direct writes into bronze bypass it, and production would restrict bronze to the pipeline user.
- The live-volume check recovers slowly after an outage, because it counts candles collected in the last hour, and NiFi cannot backfill missed minutes (the daily batch does).
- The stack needs about 4 GB of Docker memory. Keep Superset stopped when not in use.
- Superset uses a local SQLite metadata database, and the data volumes live on one machine.
- The Running Locally steps were verified piece by piece on one machine, not from a clean machine. CI verifies table creation and the dbt models from an empty database.

## Streaming pipeline: Kafka + Flink (replaced NiFi)

```
Binance klines API -> producer (Python) -> Kafka topic binance.klines.1m
  Kafka -> Flink job (PyFlink): validate -> dedupe by candle key -> ClickHouse landing -> bronze | quarantine
                                         -> 5-minute event-time windows -> candles_5m
                                         -> too late -> late_events
                                         -> breaks the schema -> binance.klines.1m.dlq
  Kafka -> archiver (Python) -> Parquet files in MinIO, one folder per UTC day
  MinIO Parquet -> scripts/replay_day.py -> ClickHouse landing (any archived day)
```

NiFi ran side by side with Flink until a values comparison showed no differences (`evidence/nifi_vs_flink.txt`), then it was switched off. It stays in the `legacy` compose profile as a rollback.

### Delivery guarantee: at-least-once, with idempotent writes

Every event reaches ClickHouse and the archive at least once. Duplicates are possible in Kafka and bronze and are removed by key, so silver, gold, the rollups and the archive are exactly-once in effect. I did not claim end-to-end exactly-once because ClickHouse cannot take part in Flink's checkpoint transactions: Flink's own state (Kafka position, seen keys, open windows) is exactly-once, but an insert already done cannot be rolled back when Flink restarts from a checkpoint. The idempotency key is the candle: `(symbol, interval, open_time)`.

### Where duplicates can appear, and what handles them

| Layer | Can it hold duplicates? | Cause | What handles it |
|---|---|---|---|
| Kafka topic | Yes | A message is published twice, for example by hand | The producer is idempotent within a session (`enable.idempotence`, `acks=all`), and restarts resume from the newest candle in Kafka. Flink drops later copies |
| Flink output | Rarely | After a crash, events since the last checkpoint are processed again, and the restored memory does not contain them | Memory of seen keys (restored from the checkpoint) drops resent copies. A replayed event can still pass |
| Bronze | Yes, by design | The replay above, or a restart without a checkpoint | Silver collapses by key. Observed: a crash loop on Nov 26 wrote 35 extra copies of 32 candles, up to 6 of one candle, and silver had 0. Drill 1b: **[confirm]** |
| Silver and gold | No | `limit 1 by` the candle key keeps the latest copy | Checked by `reconcile_layers.py` and `silver_no_duplicate_candles` |
| 5-minute rollups | No | A window that fires again overwrites the old row | `ReplacingMergeTree(version)` and the view `candles_5m_latest` |
| MinIO archive | No | Files are named by Kafka offset range, with a commit marker written last | A restart rewrites the same file names and never leaves a gap or a second copy (restarted several times during development) |
| Dead-letter topic | Yes | A full replay from the start re-parks the same invalid messages | Each message carries its error and timestamp |

Where events could be missed, and what prevents it: producer down (it backfills from the last published candle, drill 2); Flink down (Kafka keeps messages for 7 days and Flink resumes from its checkpoint, drill 1); an outage longer than 7 days (reload the day from the archive, drill 5); late or invalid events (parked in `late_events` or the dead-letter topic, never dropped).

### Failure and replay drills

| Drill | Result | Documentation |
|---|---|---|
| 1. TaskManager stopped mid-stream | The job went RESTARTING and returned to RUNNING (4 of 4 tasks) after restart. 0 missing events and 0 duplicates in silver, gold and the archive. All 1,080 rollup windows matched bronze | [Drill 1](docs/drills/drill-1-flink-failure-recovery.md) |
| 2. Producer stopped for 15 minutes | Alerts fired and cleared. The producer resumed from the last candle and published the 15 missed candles. 0 missing, and all 1,089 windows matched | [Drill 2](docs/drills/drill-2-producer-interruption.md) |
| 3. Old timestamps | A new candle inside the allowed lateness updated its window (1 candle, then 2). An event 180 minutes old went to `late_events` as `too_late` | [Drill 3](docs/drills/drill-3-event-time-handling.md) |
| 4. Message that breaks the schema | Both a schema break and plain garbage went to the dead-letter topic. The job kept running and bronze was unchanged | [Drill 4](docs/drills/drill-4-malformed-messages.md) |
| 5. Reload a past day | 1,440 candles reloaded from the archive, 0 rejected, equal to the archive's count. The 5-minute rollups are not regenerated by a replay | [Drill 5](docs/drills/drill-5-historical-replay.md) |

See the [Failure and Recovery Drills index](docs/drills/README.md) for all five reports.

Evidence files are in `evidence/` and `docs/drills/`. Each drill ran `scripts/reconcile_layers.py` (Kafka, dead-letter topic, bronze, quarantine, late events, silver, gold, archive) and `scripts/check_windows.py` before and after.

### Why these choices

- **Python (PyFlink)** is the team's stack. A feasibility probe passed before building on it. The cost is a heavy image and more memory than a Java job.
- **A separate archiver** keeps writing while Flink is down, and avoids the S3 filesystem plugins inside Flink.
- **The producer drops the newest candle** in each response and does not compare with a local clock. The container clock was 29 seconds ahead of Binance's, which once published unfinished candles. A values comparison against NiFi caught it, and counts alone would not have.
- **The Flink job writes to the existing landing table,** so the Task 4 contract rules and quarantine still apply to streamed data.
- **JSON Schema without a Schema Registry,** to save memory on an 8 GB laptop. Versioning is manual (a `schema_version` field and header).
- **One partition and one broker** keep ordering simple. They also limit scale.
- **Time settings:** 5-minute windows, a 60-second watermark delay and 10 minutes of allowed lateness. The producer retries within a minute or two, and anything older is parked and not loaded.
- **Replay** inserts first, deletes the old rows afterwards, and rolls back if the counts do not match.

### Object storage: MinIO, its risks, and how they are limited

The task asked for MinIO. MinIO stopped publishing official images and archived the community edition, so this project uses a third-party mirror of its last official release (`RELEASE.2025-09-07T16-13-09Z`), pinned by digest.

| Risk | How it is limited |
|---|---|
| No more security fixes | MinIO and the Flink UI listen on localhost only. The data is public market data. The archive is a second copy, since Kafka and Binance are the sources |
| Third-party image that cannot be checked against the official registry | Pinned by digest (`sha256:52dfd5c0...`), so a tag cannot be silently repointed. Building from the tagged source is the alternative |
| Single node, no replication | Parquet is an open format, and the replay path is tested. Production would use a replicated store such as S3 |
| Lock-in | Only the S3 API is used, by boto3 in the archiver and ClickHouse's `s3()`, so another store means changing the endpoint and credentials (designed that way, not tested) |
| Default-style credentials | Set in `.env`, never committed |

### Known limitations

- No high availability: a full Docker stop loses the Flink job. `flink/jobs/start_job.sh` restores it from the latest checkpoint and refuses to start a second copy.
- Candles never update: a resent key is dropped inside the allowed lateness and parked as `too_late_duplicate` beyond it. A candle for a new minute does update its window.
- Replay rebuilds bronze, silver and gold, but not `candles_5m`.
- The archive flushes every 5 minutes, so the newest messages are not archived yet.
- Windows close on event time, so while the producer is down they wait and then catch up.
- The WSL2 clock drifts (29 seconds on Nov 28, **[confirm the new number]**), which affects `candle_is_closed` and the freshness checks.
- Kafka keeps messages for 7 days.

## Dashboard (Apache Superset)

The **Medallion Warehouse Analytics** dashboard has three tabs (Crypto Market, E-commerce, Pipeline Health). Its charts use ClickHouse-specific functions:

- `exponentialTimeDecayedAvg` as a window function for moving averages
- `ASOF JOIN` for 24-hour price change
- `quantilesTDigest`, `histogram()`, `corr`, `argMax`/`argMin`
- `ORDER BY ... WITH FILL` to expose missing hours
- `sparkbar` (built in dbt as `gold_daily_volume_profile`, because Superset's SQL parser rejects parametric aggregates)
- `LIMIT n BY`, `topKWeighted`, `retention()`, and the `-If` combinators

Files: `superset/Dockerfile` (image with the `clickhouse-connect` driver), `superset/dashboard_queries.sql` (the SQL behind the datasets), `superset/dashboard_export/` (importable bundle).

Setup after `docker compose up -d`:

1. Initialize once: `docker exec -it medallion-superset superset db upgrade`, then `superset fab create-admin --username admin --firstname Admin --lastname User --email admin@example.com`, then `superset init`.
2. Create a read-only ClickHouse user: `CREATE USER superset_ro IDENTIFIED BY '<password>'` and `GRANT SELECT ON medallion_warehouse.* TO superset_ro`.
3. In Superset (http://localhost:8088), add a ClickHouse Connect database with host `clickhouse`, port `8123`, database `medallion_warehouse` and that user, then import the bundle from `superset/dashboard_export/`.

## Performance and storage tuning at 50M rows

The tables were small enough that nothing was slow, so tuning started by growing the data. Each change was measured before and after, and only changes the measurements justified were kept. Raw results are in `results/` (one CSV per experiment).

### Scale and method

- `scripts/backfill_history.py` loads Binance public monthly 1m klines (39 symbols, May 2024 to Oct 2026) through the normal ingestion contract with `source = 'backfill'`. It is resumable and retries dropped connections. Bronze holds about 50.5M rows.
- `scripts/measure_queries.py <tag> [silver_table] [gold_table]` runs every dataset in `superset/dashboard_queries.sql` (3 runs, the first one cold), tags each run with `log_comment`, and reads duration, rows read, bytes read and peak memory from `system.query_log`. The old queries are kept in `superset/dashboard_queries_before.sql`.

### Results for the five slowest dashboard queries

| Query | Before | After | Rows read | Bytes read | Change that did it |
|---|---|---|---|---|---|
| `crypto_return_histogram` | 7,120 ms | 10 ms | 50.5M to 949 | 770.8 to 0.9 MiB | daily rollup table |
| `crypto_volume_quantiles` | 1,936 ms | 19 ms | 50.5M to 762 | 770.8 to 0.1 MiB | monthly rollup table |
| `crypto_price_ema` | 261 ms | 148 ms | 842k | 17.9 to 10.4 MiB | gold column types |
| `crypto_change_24h_asof` | 224 ms | 182 ms | 1.68M | 35.8 to 20.9 MiB | gold column types |
| `crypto_hourly_completeness` | 114 ms | 96 ms | 842k | 9.6 to 4.8 MiB | gold column types |

On the last three, the queries were already under 300 ms, so the time differences are within noise. The reduction in bytes read is the evidence. Bytes read can be predicted: rows read (`EXPLAIN ESTIMATE`, marks x 8,192) times the width of the columns the query touches. For `crypto_hourly_completeness`: 841,932 rows x (4 B `hour_start` + 2 B `candle_count`) = 4.8 MiB.

### What was changed

- **Pre-aggregation:** the two slow queries scanned every row. `agg_return_hist_daily` and `agg_volume_q_monthly` (dbt models, `AggregatingMergeTree`) store partial aggregate states, so the dashboard merges under 1,000 rows. A dbt test checks that the histogram total equals the silver row count. Quantiles were within about 0.35% of the exact t-digest result on the hours checked, and histogram bin edges are approximate.
- **Column types and codecs:** `LowCardinality(String)` for symbol, interval and source, `UInt32` for trades (maximum observed 423,773, and the trade sums were identical after conversion), `DoubleDelta` on timestamps, `T64` on trades. Bronze went from 1.47 GiB to 832 MiB. Gold hourly uses the same types through dbt contracts.
- **Storage lifecycle:** a TTL moves bronze parts older than 6 months to the `cold` volume, backed by the MinIO bucket `coldtier` (`clickhouse/config/storage.xml`). About 84% of rows (704 MiB) moved.
- **Partition key:** unchanged (`toYYYYMM(open_time)`). No dashboard query filters by time, so a different key would not reduce rows read. Other keys were not tested.
- **Rebuild without downtime:** a tuned copy of bronze was built next to the old one, caught up, then swapped with `EXCHANGE TABLES`. The materialized views write to the table by name, so ingestion continued (new Flink rows landed after the swap).

### Tried and rejected

- `Gorilla` on prices made the columns about 2.4x bigger than the default codec.
- `ZSTD(1)` and `ZSTD(3)` on prices and volume gave no meaningful gain, so those columns use the default codec.
- A daily volume rollup was replaced by the monthly one (761 rows instead of 22,659, about 20 ms instead of 380 ms).

### Effects on the rest of the pipeline

- **dbt:** 17/17 tests pass. The `unique(trade_date)` test on `gold_daily_volatility` assumed one symbol, so it was replaced by a unique-per-symbol-per-day test.
- **Alerts:** the `bronze_to_silver_candles` reconciliation ran out of memory at this size (server cap about 2 GiB). It now counts per symbol and sums, with a peak of 582 MiB and the same result.
- **Replay:** `replay_day.py 2026-11-28` reloaded 1,440 candles, 0 rejected, result MATCH.

### Setup notes for the tiered storage

1. Create the MinIO bucket `coldtier` **before** starting ClickHouse. Otherwise ClickHouse crash-loops on startup with `NoSuchBucket` while checking the `minio_cold` disk.
2. `docker-compose.yaml` mounts `clickhouse/config/storage.xml` and passes the MinIO credentials to ClickHouse. Adding this to an existing setup needs one ClickHouse restart.
3. The policy and TTL are not in `clickhouse/init/`, because CI has no MinIO. `clickhouse/config/apply_tiering.sql` records the statements for an existing table.
4. dbt contracts compare `data_type` as text, so `CODEC(...)` cannot go in a dbt model. Codecs live in the bronze DDL. dbt silver and gold use `LowCardinality` and small integer types only.

### Known limitations

- MinIO sits on the same disk as ClickHouse, so the TTL shows the lifecycle but frees no real space. A remote store would likely make cold reads slower.
- `crypto_kpis`, the histogram and the quantiles pool all 39 symbols, so those charts are not meaningful per coin.
- The Superset datasets for the histogram and quantiles must be updated to the new SQL in `superset/dashboard_queries.sql`. The bundle in `superset/dashboard_export/` still holds the old queries.
- The 36% disk saving measured on silver used a hand-built table with codecs. The dbt silver has types but no codecs, so its disk size is higher.

## CI/CD

- **CI:** `.github/workflows/dbt-ci.yml` starts a temporary ClickHouse, creates all tables from `clickhouse/init/`, loads synthetic crypto and Baserow data (deliberately messy), then runs `dbt run` and `dbt test`. A broken model or failing test turns the push red.
- **CD:** future work. The stack runs locally, so there is no deployment target.

## Project Structure

- `contracts/`: data contracts (one YAML per source)
- `nifi/flows/`: exported NiFi flow
- `airflow/dags/`: the four DAGs. `airflow/Dockerfile`: Airflow image with dbt in its own virtual environment
- `clickhouse/init/`: table DDL, run automatically on first start (bronze, ingestion contract, Baserow contract, monitoring)
- `dbt/`: models and tests, split into `crypto` and `baserow`
- `scripts/`: loaders, `run_checks.py`, `alert.py`, `make_nifi_insert_url.py`, mock data generator
- `scenarios/`: SQL used to inject bad records for the failure rehearsal
- `superset/`: dashboard image, queries and export
- `producer/`: Kafka producer. `flink/`: Flink image, job and start script. `archiver/`: Kafka to MinIO Parquet archiver.
- `contracts/schemas/`: JSON Schema for the Kafka topic. `scenarios/`: SQL for the earlier failure tests.
- `evidence/`: raw before and after output of every drill. `docs/drills/`: one write-up per drill.
- `docs/`: architecture, runbook, screenshots
- `.github/workflows/`: CI
- `results/`: before and after measurements (one CSV per tuning experiment)
- `clickhouse/config/`: ClickHouse server config (`storage.xml` for the MinIO cold tier) and `apply_tiering.sql`

## Running Locally

1. Copy `.env.example` to `.env` and fill in the passwords (NiFi needs at least 12 characters), the Baserow token and table IDs, `SUPERSET_SECRET_KEY` and `ALERT_WEBHOOK_URL`.
2. Create a Discord (or Slack) webhook in a private channel and put its URL in `ALERT_WEBHOOK_URL`. Keep it out of the repository.
3. Baserow: create a database `ecommerce_demo`, run `python scripts/generate_baserow_mock_data.py`, and import the three CSV files from `data/baserow/` as tables `customers`, `products` and `orders`.
4. Build and start: `docker compose up -d --build`. The scripts in `clickhouse/init/` create all tables on first start.
5. Start everything with `docker compose up -d --build` (Superset starts too, stop it if memory is tight). Then start the Flink job: `docker exec crypto-flink-jobmanager sh -c "tr -d '\r' < /opt/jobs/start_job.sh | sh"`. The job is lost on a full Docker stop, so run this after every restart. NiFi is optional: `docker compose --profile legacy up -d nifi`.
6. Airflow (http://localhost:8082): unpause the DAGs, then trigger `crypto_medallion_pipeline` and, after it finishes, `baserow_medallion_pipeline`. Unpause `pipeline_monitor` to start the checks.
7. Allow about an hour after NiFi starts before the live-volume check turns green.
8. Optional: set up Superset as described above.

## Status

- Crypto, live and Baserow ingestion, silver and gold models: done
- Superset dashboard with ClickHouse-specific analytics: done
- Data contracts, ingestion enforcement and quarantine: done
- Quality checks, monitoring, alerts and the health tab: done
- Failure rehearsal and runbook: done
- CI: done. CD: future work