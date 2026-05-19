# Near-Real-Time Event Lakehouse Platform

Near-real-time data engineering project focused on event streaming, Kafka, Kafka Streams, Databricks Structured Streaming, Delta Lake, and infrastructure-as-code.

The project is built incrementally around realistic production data problems:

- variable JSON payloads,
- schema evolution,
- invalid records,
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
- first Python producer sending `payment_authorized` events to `events.raw`,
- basic unit tests for Python producer components.

Not implemented yet:

- error injection,
- Kafka Streams preprocessing,
- Databricks Bronze/Silver/Gold,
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

The Kafka Streams preprocessor reads from `events.raw` and routes records into:

- `events.accepted`
- `events.suspicious`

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
- late events.

Those checks belong to the Databricks Silver layer.

### Verification example

A producer run generated 150 records.

Kafka Streams output:

```text
events.accepted: 144
events.suspicious: 6