# ADR-0004: UTC instants everywhere; exchange-local session dates derived explicitly

* Status: accepted (Milestone 1)

## Context

Vendors encode bar times differently: Yahoo uses exchange-local midnight with an offset,
Alpaca uses UTC. Spark stores `TimestampType` as UTC instants, but converts them to
and from wall-clock time through several different time zones: the SQL session,
the JVM default, and the Python process zone used by `collect()`.

## Decision

* Store `bar_start_utc` (an instant) and derive `session_date` (a calendar date) with
  the bar's own `exchange_timezone`.
* Pin `spark.sql.session.timeZone=UTC`, `-Duser.timezone=UTC` for the driver and
  executor JVMs, `spark.executorEnv.TZ=UTC`, and `TZ=UTC` plus `time.tzset()` in the
  Python driver before the JVM starts (`quantforge.spark.pin_process_timezone_to_utc`).

## Evidence

Before the Python `TZ` pin, an integration test on a New York-time host read a bar
stored at 2024-01-02 05:00 UTC back as `datetime(2024, 1, 2, 0, 0)`. The data was
correct, but the driver-side value was silently shifted.

## Consequences

* Driver-side code, tests, and stored data agree on the instant.
* The process-wide `TZ` change is acceptable because QuantForge Spark jobs are
  dedicated processes. Code that needs local time must convert explicitly.
