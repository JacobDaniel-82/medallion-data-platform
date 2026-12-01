# Failure and Recovery Drills

This directory contains the documented failure and recovery drills performed on the crypto medallion pipeline. Each report includes the scenario, commands executed, observed outputs, validation checks, and final result.

| Drill | Scenario | Result | Documentation |
|---|---|---|---|
| 1 | Flink TaskManager failure and recovery | PASS | [View drill](drill-1-flink-failure-recovery.md) |
| 2 | Producer interruption and backfill | PASS | [View drill](drill-2-producer-interruption.md) |
| 3 | Old timestamps and event-time handling | PASS | [View drill](drill-3-event-time-handling.md) |
| 4 | Schema-breaking and garbage messages | PASS | [View drill](drill-4-malformed-messages.md) |
| 5 | Historical day deletion and archive replay | PASS | [View drill](drill-5-historical-replay.md) |

## Drill Summary

- **Drill 1:** Verified Flink job recovery after a TaskManager failure and checked data reconciliation.
- **Drill 2:** Verified producer restart, missed-candle backfill, and downstream consistency.
- **Drill 3:** Tested event-time handling, separate window updates, and rejection of events that exceeded allowed lateness.
- **Drill 4:** Verified that schema-breaking and non-JSON messages were routed to the dead-letter queue without disrupting valid data processing.
- **Drill 5:** Deleted a historical day's Bronze records and successfully restored them from the archived source data.

## Validation

The drills used pipeline reconciliation, window-level comparisons, Flink job status checks, archive comparisons, and dbt model execution to validate recovery and data consistency.

Times recorded in the individual drill reports are UTC (container clock, about 30 seconds ahead of Binance's); Discord shows local time.