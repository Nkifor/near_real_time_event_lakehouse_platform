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
- Kafka Streams stateful 1-minute windowed metrics,
- event-time timestamp extraction from `event_time`,
- internal Kafka Streams repartition and changelog topics,
- `events.kstream_metrics` output topic,
- basic unit tests for Python producer components,
- local Spark Structured Streaming Bronze ingestion,
- local Delta Bronze output paths under `data/bronze`,
- local Spark checkpoint paths under `data/checkpoints/bronze`,
- raw Kafka metadata preservation in Bronze,
- Bronze ingestion for `events.raw`, `events.accepted`, `events.suspicious`, and `events.kstream_metrics`.

Not implemented yet:

- Databricks deployment of Bronze/Silver/Gold,
- Silver validation layer,
- Gold analytical tables,
- Spark Structured Streaming watermarking and deduplication,
- full semantic validation,
- payload schema validation,
- replay/backfill,
- Terraform,
- cloud deployment,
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

## Local development architecture

```text
Local Python producer running in .venv
    ↓
localhost:9092
    ↓
Kafka broker running in Podman
    ↓
events.raw
    ↓
Kafka Streams preprocessor running in Podman
    ├── events.accepted
    ├── events.suspicious
    └── events.kstream_metrics

Spark Bronze ingestion running in Podman consumes:
    ├── events.raw
    ├── events.accepted
    ├── events.suspicious
    └── events.kstream_metrics
            ↓
local Delta Bronze paths under data/bronze
            ↓
local Spark checkpoints under data/checkpoints/bronze
```

Kafka runs locally in KRaft mode. Zookeeper is not used.

The local setup intentionally uses plaintext communication because it is only used for local development without sensitive data.

Cloud deployment will use a different security model, including TLS/SASL, identity-based access where possible, Key Vault or Databricks secret scopes, least-privilege RBAC, and network restrictions.

## Kafka listener model

The local setup uses two Kafka listener addresses.

For applications running on the host machine:

```text
localhost:9092
```

For containers inside the Podman Compose network:

```text
kafka:19092
```

This distinction matters because the Python producer runs locally in `.venv`, while Kafka UI and Kafka Streams run inside the compose network.

## Kafka topics

| Topic | Purpose |
|---|---|
| `events.raw` | Raw events produced by Python simulators |
| `events.accepted` | Events accepted by Kafka Streams lightweight prevalidation |
| `events.suspicious` | Suspicious, malformed, or prevalidation-failed events |
| `events.kstream_metrics` | Stateful technical metrics emitted by Kafka Streams |

Kafka Streams also creates internal topics for stateful processing. These are not business topics and should not be treated as application output.

Example internal topics:

```text
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-repartition
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-changelog
```

## Python setup

Create and activate a local virtual environment:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
```

Install the project in editable mode with development dependencies:

```bash
python -m pip install -e ".[dev]"
```

Run tests:

```bash
python -m pytest -q
```

Run Ruff:

```bash
python -m ruff check .
```

## Local Kafka

Start local Kafka stack:

```bash
podman-compose up -d
```

Check containers:

```bash
podman ps
```

Kafka UI:

```text
http://localhost:8080
```

## Kafka smoke test

Run:

```bash
bash scripts/smoke_test_kafka.sh
```

Read one message from `events.raw`:

```bash
podman exec -it relp-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 \
  --topic events.raw \
  --from-beginning \
  --max-messages 1
```

Describe topic:

```bash
podman exec relp-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:19092 \
  --describe \
  --topic events.raw
```

Get partition end offsets:

```bash
podman exec relp-kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:19092 \
  --topic events.raw
```

Output format:

```text
topic:partition:end_offset
```

Example:

```text
events.raw:0:60
events.raw:1:49
events.raw:2:38
```

Offsets are tracked per partition, not globally for the whole topic.

## Run Python producer

Run producer with local development config:

```bash
relp-producer --config configs/dev.yaml
```

The producer currently sends `payment_authorized` events to:

```text
events.raw
```

Current producer key strategy:

```text
key = event_id
```

This gives a relatively even distribution across raw topic partitions because event IDs are random.

Trade-off:

- good partition distribution,
- no ordering guarantee per business entity such as `order_id` or `payment_id`.

Future experiments may compare:

- `key = event_id`,
- `key = order_id`,
- `key = source`.

## Event envelope

Current event shape:

```json
{
  "event_id": "evt_...",
  "event_type": "payment_authorized",
  "schema_version": "1.0",
  "event_time": "2026-05-20T20:05:03Z",
  "source": "payment_service",
  "correlation_id": "ord_...",
  "producer_id": "producer-dev-01",
  "payload": {
    "payment_id": "pay_...",
    "order_id": "ord_...",
    "amount": 149.99,
    "currency": "PLN",
    "status": "authorized"
  }
}
```

Envelope field responsibilities:

| Field | Purpose |
|---|---|
| `event_id` | Business/event deduplication |
| `event_type` | Routing and parser selection |
| `schema_version` | Schema evolution handling |
| `event_time` | Event-time processing and watermarking |
| `source` | Monitoring and lineage |
| `correlation_id` | Linking events from the same business process |
| `producer_id` | Producer-level observability |
| `payload` | Domain-specific event body |

## Dirty event generation

The Python producer can intentionally inject data quality problems into generated events.

Currently supported injected error types:

| Error type | Description |
|---|---|
| `invalid_json` | Sends syntactically broken JSON |
| `missing_event_id` | Removes the required `event_id` field |
| `missing_event_time` | Removes the required `event_time` field |
| `wrong_amount_type` | Replaces numeric amount with an invalid object value |
| `unsupported_schema_version` | Sets unsupported `schema_version` |
| `duplicate_event_id` | Reuses a previously seen `event_id` |
| `late_event` | Moves `event_time` into the past |

Not every injected error is expected to be caught by Kafka Streams.

Kafka Streams currently performs lightweight envelope prevalidation. Full semantic validation belongs to the future Databricks Silver layer.

## Kafka Streams preprocessor

The Kafka Streams preprocessor reads from:

```text
events.raw
```

and routes records into:

```text
events.accepted
events.suspicious
```

It also emits technical metrics into:

```text
events.kstream_metrics
```

The preprocessor performs lightweight envelope prevalidation only.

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

Records routed to `events.suspicious` are wrapped into a diagnostic envelope:

```json
{
  "validation_status": "SUSPICIOUS",
  "validation_reason": "INVALID_JSON",
  "raw_key": "evt_...",
  "raw_value": "{\"event_id\": \"broken_json\", \"event_type\":",
  "processed_by": "relp-kstream-preprocessor",
  "processed_at": "2026-05-20T20:05:00Z"
}
```

This keeps the original malformed payload while also exposing the technical rejection reason.

The suspicious topic is useful for:

- debugging,
- audit,
- replay preparation,
- data quality analysis,
- future Bronze/Silver quarantine handling.

## Kafka Streams windowed metrics

The Kafka Streams preprocessor also emits stateful technical metrics to:

```text
events.kstream_metrics
```

Current metric:

```text
events_count_1m by source and event_type
```

The metric is calculated for records that pass lightweight envelope prevalidation.

This means the metric counts technically accepted events, not fully business-validated events. Full semantic validation will be implemented later in the Databricks Silver layer.

## Metric source

The metric is calculated inside the Kafka Streams topology from the accepted prevalidated branch.

Logical flow:

```text
events.raw
    ↓
lightweight envelope prevalidation
    ├── invalid records → events.suspicious
    ├── valid records   → events.accepted
    └── valid records   → source/event_type extraction
                          ↓
                          windowed count
                          ↓
                          events.kstream_metrics
```

The metric is not calculated by re-consuming `events.accepted`.

It is calculated from the same internal valid-record branch before the topology emits metric updates.

## Metric dimensions

The aggregation key is:

```text
source|event_type
```

Example:

```text
payment_service|payment_authorized
```

This key is used to count how many technically accepted events of a given type were observed from a given source.

## Windowing

The current metric uses a 1-minute tumbling window.

Example windows:

```text
20:04:00 - 20:05:00
20:05:00 - 20:06:00
20:06:00 - 20:07:00
```

The windows are based on event time extracted from the event field:

```json
{
  "event_time": "2026-05-20T20:05:03Z"
}
```

If `event_time` cannot be parsed, the timestamp extractor falls back to the Kafka record timestamp.

## Grace period and late events

The window uses a 5-minute grace period.

This means Kafka Streams may still update a closed window if a late event arrives within the allowed grace period.

If an event arrives too late, Kafka Streams skips it for that aggregation and logs a warning similar to:

```text
Skipping record for expired window
```

This is expected behavior for event-time windowed aggregation.

Example:

```text
window:       20:00:00 - 20:01:00
grace period: 5 minutes
accepted until approximately: 20:06:00
```

If an event for that window arrives after the window has expired, Kafka Streams will not update the old count.

## Example metric output

Example key:

```text
payment_service|payment_authorized|1779307500000|1779307560000
```

Example value:

```json
{
  "metric_name": "events_count_1m",
  "source": "payment_service",
  "event_type": "payment_authorized",
  "window_start": "2026-05-20T20:05:00Z",
  "window_end": "2026-05-20T20:06:00Z",
  "count": 29,
  "emitted_at": "2026-05-20T20:05:07.176404064Z",
  "processor": "relp-kstream-preprocessor"
}
```

Interpretation:

```text
Kafka Streams has counted 29 technically accepted payment_authorized events
from payment_service in the event-time window 20:05:00-20:06:00 UTC.
```

The metrics topic contains aggregation updates. It does not contain exactly one output record per input event.

For the same key and window, multiple updates may be emitted:

```text
count = 1
count = 2
count = 3
...
count = 29
```

This is normal because Kafka Streams updates the stateful aggregation as records arrive.

## Internal Kafka Streams topics

This stage introduces internal Kafka Streams topics.

Example:

```text
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-repartition
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-changelog
```

These topics are created and managed by Kafka Streams.

They are not business topics and should not be treated as JSON application output.

## Repartition topic

A repartition topic is needed because the input records are keyed by:

```text
event_id
```

but the aggregation groups by:

```text
source|event_type
```

Kafka Streams must physically redistribute records so that all records for the same aggregation key are processed by the same task.

With only one dominant aggregation key, for example:

```text
payment_service|payment_authorized
```

most records may land in a single repartition partition.

This is expected and demonstrates potential partition skew.

## Changelog topic

A changelog topic backs up the local state store used by the windowed count.

The local state store keeps the current count for each:

```text
source|event_type|window
```

The changelog topic allows Kafka Streams to restore this state after a restart.

Messages in the changelog topic may look binary or unreadable in Kafka UI. This is expected because Kafka Streams serializes windowed keys and count values using internal/binary serialization, not JSON.

The human-readable metric output is written to:

```text
events.kstream_metrics
```

## State store

The windowed count uses a local state store:

```text
event-counts-by-source-event-type-1m
```

This store keeps the current aggregation state.

Conceptually, it stores values like:

```text
payment_service|payment_authorized|20:05:00-20:06:00 = 29
```

The state store is local to the Kafka Streams application instance, while the changelog topic is used for fault-tolerant recovery.

## Verification example

Example producer run:

```text
Producer finished.
Injected errors:
{
  'late_event': 1,
  'missing_event_id': 3,
  'unsupported_schema_version': 2,
  'invalid_json': 3,
  'duplicate_event_id': 3,
  'wrong_amount_type': 4
}
```

Kafka Streams routing output:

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
| `invalid_json` | `events.suspicious` |
| `missing_event_id` | `events.suspicious` |
| `missing_event_time` | `events.suspicious` |
| `wrong_amount_type` | `events.accepted` |
| `unsupported_schema_version` | `events.accepted` |
| `duplicate_event_id` | `events.accepted` |
| `late_event` | `events.accepted` |

The current Kafka Streams stage focuses only on lightweight technical prevalidation, not full semantic validation.

## Verify Kafka Streams metrics

Check that the metrics topic receives data:

```bash
podman exec relp-kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:19092 \
  --topic events.kstream_metrics
```

Example output:

```text
events.kstream_metrics:0:0
events.kstream_metrics:1:0
events.kstream_metrics:2:14
events.kstream_metrics:3:47
events.kstream_metrics:4:1
events.kstream_metrics:5:3
```

Read sample metrics:

```bash
podman exec -it relp-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 \
  --topic events.kstream_metrics \
  --property print.key=true \
  --property key.separator=" | " \
  --max-messages 10
```

List internal Kafka Streams topics:

```bash
podman exec relp-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:19092 \
  --list \
| grep relp-kstream-preprocessor
```

Expected internal topics:

```text
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-changelog
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-repartition
```

Check Kafka Streams lag:

```bash
podman exec relp-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:19092 \
  --describe \
  --group relp-kstream-preprocessor
```

Expected state after processing catches up:

```text
LAG = 0
```

The consumer group may show both:

```text
events.raw
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-repartition
```

This is expected because the Kafka Streams topology consumes from the source topic and from its internal repartition topic.


## Local Spark Bronze ingestion

The project includes a local Spark Structured Streaming job that reads Kafka topics and writes raw records to local Delta Bronze paths.

Current Bronze input topics:

```text
events.raw
events.accepted
events.suspicious
events.kstream_metrics
```

## Local Silver validation

The project includes a local Spark job that validates records from the Bronze accepted table and writes Silver Delta outputs.

Current Silver input:

```text
data/bronze/events_accepted
```

Current Silver outputs:

```text
data/silver/events_valid
data/silver/events_quarantine
data/silver/payment_authorized
```

Current validation scope:

- required envelope fields,
- supported event_type,
- supported schema_version,
- valid payment_authorized payload,
- valid amount,
- valid currency,
- valid status

Example local validation results:

bronze_events_accepted = 293
silver_events_valid = 288
silver_events_quarantine = 5
silver_payment_authorized = 288
valid + quarantine = 293
OK: Silver split matches Bronze accepted count.

Example quarantine distribution:
UNSUPPORTED_SCHEMA_VERSION = 3
INVALID_AMOUNT = 2


## Key concepts introduced so far

This project currently demonstrates:

- Kafka topics and partitions,
- producer keys and partition distribution,
- Kafka offsets,
- consumer groups,
- consumer lag,
- local Kafka KRaft mode,
- dirty event simulation,
- lightweight envelope prevalidation,
- suspicious record routing,
- diagnostic envelopes,
- stateless Kafka Streams routing,
- stateful Kafka Streams aggregation,
- event-time timestamp extraction,
- tumbling windows,
- grace period,
- stream-time,
- state store,
- changelog topic,
- repartition topic,
- aggregation updates,
- partition skew caused by low-cardinality keys.
- Spark Structured Streaming,
- micro-batch processing,
- Kafka source in Spark,
- local Delta Bronze tables,
- Delta transaction log,
- Spark checkpointLocation,
- Kafka offset lineage in Bronze,
- schema-on-read,
- raw Bronze storage,
- local Spark runtime through Podman Compose.

## Operational notes

Temporary consumer groups such as:

```text
console-consumer-20993
```

are created by `kafka-console-consumer.sh`.

They may appear in Kafka UI while a console consumer is running and may remain temporarily as `EMPTY` after it exits.

They are not part of the application.

The main application consumer group is:

```text
relp-kstream-preprocessor
```

Internal Kafka Streams topics are expected after adding stateful processing. They should not be deleted while the Kafka Streams application is running.


Local Spark Bronze output and checkpoint directories are runtime artifacts.

They should not be committed to Git.

Expected ignored local paths:

```text
data/bronze
data/checkpoints
```

## Security notes

Local development intentionally uses plaintext Kafka listeners.

This is not a production security model.

Cloud deployment will require:

- TLS/SASL for Kafka-compatible communication,
- identity-based authentication where possible,
- Azure Key Vault / Databricks secret scopes,
- no secrets committed to the repository,
- least-privilege RBAC,
- network restrictions or private endpoints,
- diagnostic logs and monitoring.

## Bronze table shape

Current Bronze columns:

| Column | Purpose |
|---|---|
| `kafka_topic` | Source Kafka topic |
| `kafka_partition` | Source Kafka partition |
| `kafka_offset` | Source Kafka offset |
| `kafka_timestamp` | Kafka record timestamp |
| `kafka_timestamp_type` | Kafka timestamp type |
| `kafka_key` | Kafka record key as string |
| `raw_value` | Kafka value as raw string |
| `raw_size_bytes` | Raw Kafka value size |
| `configured_source_topic` | Topic configured for the streaming query |
| `ingested_at` | Spark ingestion timestamp |
| `processing_date` | Local processing date |

The technical identity of a Kafka record is:

```text
topic + partition + offset
```


## Planned capabilities

The project will be extended through capability-based milestones.

### Milestone 1: Silver validation layer

Build the first Silver layer on top of local Bronze Delta tables.

Silver will add:

- envelope parsing,
- required field validation,
- `schema_version` validation,
- `event_type`-based parsing,
- typed payload parsing,
- validation status,
- validation error list,
- quarantine table,
- separation between valid and invalid business records.

### Milestone 2: Spark event-time processing

Add stateful Spark Structured Streaming logic:

- event-time processing,
- watermarking,
- deduplication by `event_id`,
- late event handling,
- duplicate event quarantine or flagging,
- windowed quality metrics.

### Milestone 3: Gold metrics

Add analytical and technical Gold tables:

- event counts,
- valid/quarantine counts,
- duplicate counts,
- late event counts,
- average ingestion latency,
- Kafka-to-Bronze latency,
- Bronze-to-Silver latency,
- data quality metrics.

### Milestone 4: Replay and backfill

Add controlled replay scenarios:

- replay from Bronze after parser changes,
- replay from selected Kafka offsets,
- backfill into Silver,
- checkpoint reset strategy for local development,
- safe recovery notes for production-like setups.

### Milestone 5: AWS deployment

Move the local architecture to AWS managed services.

Target mapping:

| Local component | AWS target |
|---|---|
| Local Kafka in Podman | Amazon MSK |
| Local Spark container | AWS Glue Streaming or Amazon EMR Serverless |
| Local Delta paths under `data/` | Delta Lake tables on S3 |
| Local runtime environment variables | AWS job parameters and secrets |
| Local logs | CloudWatch Logs |
| Local manual commands | Terraform-managed infrastructure and jobs |

### Milestone 6: Terraform for AWS

Add cloud deployment skeleton and then implementation:

- VPC and networking,
- S3 bucket for Bronze/Silver/Gold Delta tables,
- Amazon MSK cluster or serverless MSK,
- IAM roles and policies,
- AWS Glue Data Catalog database,
- AWS Glue Streaming or EMR Serverless job,
- CloudWatch logs,
- secrets/configuration handling.

### Milestone 7: Operational scenarios

Document and test:

- invalid JSON,
- schema drift,
- duplicate storm,
- late event spike,
- backlog catch-up,
- partition skew,
- Spark checkpoint recovery,
- bad parser replay.

### Milestone 8: Portfolio report

Finalize:

- architecture diagram,
- implementation notes,
- trade-off analysis,
- operational scenarios,
- local and AWS target metrics,
- future improvements.

## Current design decisions

Accepted ADRs:

- `docs/adr/0001-use-kafka-kraft-locally.md`
- `docs/adr/0002-use-bronze-raw-layer.md`
- `docs/adr/0003-validation-in-silver-not-kafka-streams.md`
- `docs/adr/0004-target-aws-cloud-deployment.md`

Future ADRs will be added when the corresponding decisions become active in the implementation, for example:

- deduplication in Spark,
- AWS MSK deployment model,
- AWS Glue vs EMR Serverless Spark runtime,
- Terraform AWS deployment model.

