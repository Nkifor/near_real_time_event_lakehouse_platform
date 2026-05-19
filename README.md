# Near-Real-Time Event Lakehouse Platform

Near-real-time data engineering project focused on event streaming, Kafka, Kafka Streams, Databricks Structured Streaming, Delta Lake, and infrastructure-as-code.

The project is built incrementally around realistic production data problems:

- variable JSON payloads,
- schema evolution,
- invalid records,
- missing required fields,
- wrong data types,
- duplicate events,
- late events,
- partition skew,
- Kafka lag,
- checkpoint recovery,
- Bronze/Silver/Gold lakehouse design,
- data quality metrics,
- replay and operational recovery.

## Current status

Implemented:

- local Python project structure,
- local `.venv`-based development workflow,
- `pyproject.toml` packaging with editable install,
- local Kafka in KRaft mode through Podman Compose,
- Kafka UI,
- automatic topic creation,
- manual Kafka smoke test,
- Python producer generating `payment_authorized` events,
- controlled dirty event generation through `ErrorInjector`,
- Kafka Streams preprocessor in Kotlin,
- lightweight envelope prevalidation,
- routing from `events.raw` to `events.accepted` and `events.suspicious`,
- suspicious event diagnostic envelope,
- basic unit tests for Python producer components.

Not implemented yet:

- Kafka Streams stateful metrics,
- Databricks Bronze/Silver/Gold,
- Spark Structured Streaming watermarking and deduplication,
- Terraform,
- cloud deployment,
- replay/backfill,
- production security configuration.

## High-level target architecture

```text
Python event simulators
    ↓
Kafka topic: events.raw
    ↓
Kafka Streams Kotlin preprocessor
    ├── events.accepted
    ├── events.suspicious
    └── events.kstream_metrics
    ↓
Databricks Spark Structured Streaming
    ├── Bronze raw Delta tables
    ├── Silver validated/quarantine tables
    ├── Silver typed domain tables
    └── Gold metrics tables
    ↓
Terraform + cloud deployment + operational documentation
```

## Kafka Streams preprocessor

The Kafka Streams preprocessor reads from:

- events.raw

and routes records into: 
- events.accepted
- events.suspicious

Current prevalidation checks:

- valid JSON,
- non-empty `event_id`,
- non-empty `event_type`,
- non-empty `event_time`,
- maximum payload size.

The preprocessor intentionally does not validate:

- payload schema,
- supported `schema_version`,
- duplicate `event_id`,
- late events,
- business-level payload semantics.


Those checks belong to the Databricks Silver layer.

## Suspicious event diagnostics

Records routed to events.suspicious are wrapped into a diagnostic envelope:

```JSON
{
  "validation_status": "SUSPICIOUS",
  "validation_reason": "INVALID_JSON",
  "raw_key": "evt_...",
  "raw_value": "{\"event_id\": \"broken_json\", \"event_type\":",
  "processed_by": "relp-kstream-preprocessor",
  "processed_at": "2026-05-19T16:30:00Z"
}
```

This keeps the original malformed payload while also exposing the technical rejection reason.

The suspicious topic is therefore useful for:

- debugging,
- audit,
- replay preparation,
- data quality analysis,
- future Bronze/Silver quarantine handling.

## Verification example

Example producer run:

Producer finished.
Injected errors:
```JSON
{
  'late_event': 1,
  'missing_event_id': 3,
  'unsupported_schema_version': 2,
  'invalid_json': 3,
  'duplicate_event_id': 3,
  'wrong_amount_type': 4
}
```

Kafka Streams output:

```text
events.raw        = 300
events.accepted   = 292
events.suspicious = 8
```

Important verification rule:
```text
sum(events.raw) =
sum(events.accepted) + sum(events.suspicious)
```

Partition-by-partition counts are not expected to match because output topics are independent Kafka logs with separate partition distribution.
Kafka Streams currently routes:


| Error type | Expected topic |
|---|---|
| **invalid_json** | `events.suspicious` |
| **missing_event_id** | `events.suspicious` |
| **missing_event_time** | `events.suspicious` |
| **wrong_amount_type** | `events.accepted` |
| **unsupported_schema_version** | `events.accepted` |
| **duplicate_event_id** | `events.accepted` |
| **late__event** | `events.accepted` |

The current Kafka Streams stage focuses only on lightweight technical prevalidation, not full semantic validation.