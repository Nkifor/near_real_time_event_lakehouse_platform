# Operational Scenarios

## Purpose

This document describes production-like failure and recovery scenarios represented by the project.

The goal is to show how the pipeline behaves under realistic data engineering problems:

- malformed events,
- schema drift,
- duplicates,
- late events,
- Kafka lag,
- partition skew,
- Spark checkpoint recovery,
- replay,
- parser bugs,
- cloud migration.

## Current pipeline

```text
Python producer
    ↓
events.raw
    ↓
Kafka Streams preprocessor
    ├── events.accepted
    ├── events.suspicious
    └── events.kstream_metrics
    ↓
Spark Structured Streaming
    ↓
Bronze Delta tables
    ↓
Future Silver validation
    ↓
Future Gold metrics
```

## Scenario 1: Invalid JSON

### Example

The producer sends a malformed JSON payload:

```text
{"event_id": "broken_json", }
```

### Expected behavior

Kafka accepts the message because Kafka does not understand JSON.

Kafka Streams attempts to parse the value.

The record fails technical prevalidation.

Kafka Streams writes a diagnostic record to:

```text
events.suspicious
```

Spark Bronze ingests the suspicious diagnostic record into:

```text
data/bronze/events_suspicious
```

### Why this matters

Malformed records should not crash the whole pipeline.

They should be isolated, preserved, and made inspectable.

### Concept to understand

Kafka is a byte/message log.

Kafka does not validate JSON.

Validation is the responsibility of consumers/processors.

## Scenario 2: Missing required envelope field

### Example

The producer removes:

```text
event_id
```

or:

```text
event_time
```

### Expected behavior

Kafka accepts the message.

Kafka Streams detects the missing required field.

The record is routed to:

```text
events.suspicious
```

Bronze stores the suspicious diagnostic envelope.

### Why this matters

Required envelope fields are needed for:

- deduplication,
- event-time processing,
- lineage,
- routing,
- observability.

### Concept to understand

Technical envelope validation can happen early in Kafka Streams because it is simple and fast.

## Scenario 3: Unsupported schema version

### Example

The producer sends:

```json
{
  "schema_version": "999.0"
}
```

### Expected behavior

Kafka Streams currently accepts the record if the basic envelope is present.

The record goes to:

```text
events.accepted
```

Spark Bronze stores it under:

```text
data/bronze/events_accepted
```

Future Silver validation should reject or quarantine it.

### Why this matters

This scenario demonstrates the difference between:

```text
technically accepted
```

and:

```text
business-valid
```

### Concept to understand

Schema compatibility is a semantic validation concern.

It belongs to Silver, where parser versions, payload schemas, and quarantine logic are easier to manage and replay.

## Scenario 4: Wrong payload type

### Example

The producer sends:

```json
{
  "payload": {
    "amount": {
      "invalid": "amount_should_not_be_object"
    }
  }
}
```

### Expected behavior

Kafka Streams accepts the record because it does not validate payload semantics.

Spark Bronze stores the raw value.

Future Silver should parse the payload and add a validation error such as:

```text
PAYLOAD_AMOUNT_INVALID_TYPE
```

Then Silver should route the record to quarantine.

### Why this matters

Payload type errors are common in real systems with evolving producers.

### Concept to understand

Payload validation should be schema-aware and event-type-aware.

That is easier to do in Spark Silver than in Kafka Streams.

## Scenario 5: Duplicate event ID

### Example

The producer reuses a previous:

```text
event_id
```

### Expected behavior

Kafka accepts both messages.

Kafka Streams accepts both if the envelope is valid.

Bronze stores both records because Bronze is raw and append-only.

Future Silver should detect the duplicate using:

```text
event_id
```

Possible handling strategies:

- keep first record and quarantine duplicates,
- keep latest record and mark superseded records,
- write all records but flag duplicates,
- deduplicate only within a watermark window.

### Why this matters

Distributed producers can retry, crash, or resend records.

Duplicates are normal in event-driven systems.

### Concept to understand

Deduplication in streaming is stateful.

Spark must remember seen `event_id` values for some period of time.

This requires:

- state store,
- checkpointing,
- watermarking or retention strategy.

## Scenario 6: Late event

### Example

The producer sends an event where:

```text
event_time << processing_time
```

### Expected behavior

Kafka accepts the message.

Kafka Streams may accept the record if the envelope is valid.

Kafka Streams metrics may skip the record for an expired window if it is later than the allowed window plus grace period.

Bronze stores the raw record.

Future Silver should decide whether the event is:

- still acceptable,
- late but valid,
- too late and quarantined,
- included in a correction table.

### Why this matters

Late events are common when source systems buffer data, retry, reconnect, or replay older events.

### Concept to understand

Event time and processing time are different.

Watermarking defines how long the system waits for late data.

## Scenario 7: Kafka lag

### Example

The producer writes faster than Kafka Streams or Spark can consume.

### Expected behavior

Kafka topic end offsets increase.

Consumer current offsets lag behind.

Lag becomes greater than zero.

### How to inspect

Kafka Streams lag:

```bash
podman exec relp-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:19092 \
  --describe \
  --group relp-kstream-preprocessor
```

### Why this matters

Lag means the pipeline is falling behind real time.

Possible causes:

- producer burst,
- slow consumer,
- insufficient partitions,
- expensive processing,
- downstream storage bottleneck,
- resource constraints.

### Concept to understand

Lag is an operational signal, not necessarily a data correctness error.

The key question is whether the system catches up within the required SLA.

## Scenario 8: Partition skew

### Example

The Kafka Streams metric aggregation groups by:

```text
source|event_type
```

Currently, most records share:

```text
payment_service|payment_authorized
```

### Expected behavior

Most records for this aggregation may land in one repartition partition.

### Why this matters

Low-cardinality keys can create hot partitions.

A system may have many partitions but still poor parallelism if most data goes to one key.

### Concept to understand

More partitions do not automatically solve skew.

Key cardinality and distribution matter.

## Scenario 9: Spark Bronze checkpoint reset

### Example

Local developer deletes:

```text
data/checkpoints/bronze
```

### Expected behavior

If the Delta output remains but checkpoint is deleted, Spark may re-read Kafka data from the configured starting offsets.

This can create duplicate records in Bronze depending on the configuration and output state.

### Safe local reset

For local development, reset both output and checkpoint when intentionally replaying everything:

```bash
podman rm -f relp-spark-bronze-ingestion
rm -rf data/bronze data/checkpoints/bronze
podman-compose up -d --build spark-bronze-ingestion
```

### Why this matters

Checkpoint deletion is not a harmless cleanup operation.

### Concept to understand

Spark checkpoint stores streaming progress.

It is part of the state of the streaming application.

## Scenario 10: Bad parser in Silver

### Example

A Silver parser incorrectly rejects valid records.

### Expected behavior

Because Bronze preserved raw records, the parser can be fixed and Silver can be replayed from Bronze.

### Why this matters

Parser bugs happen.

Bronze exists so parser bugs do not cause permanent data loss.

### Recovery strategy

1. Identify affected time range or offsets.
2. Fix parser logic.
3. Replay from Bronze into Silver.
4. Validate output counts and quarantine counts.
5. Document the incident.

### Concept to understand

Bronze enables parser recovery.

Without raw Bronze, recovery may require Kafka replay, which depends on retention and offsets.

## Scenario 11: Kafka data expired before Spark consumed it

### Example

Kafka retention deletes older offsets before Spark consumes them.

### Expected behavior

Spark may fail or skip data depending on configuration such as:

```text
failOnDataLoss
```

### Why this matters

Kafka retention must be aligned with downstream recovery requirements.

If Spark can be down for 24 hours, Kafka retention must exceed that or Bronze must already have the data.

### Concept to understand

Kafka is not permanent storage unless configured and operated that way.

Lakehouse Bronze provides longer-term retention.

## Scenario 12: AWS migration

### Local version

```text
Kafka in Podman
Spark in Podman
Delta files under data/
local logs
manual commands
```

### AWS version

```text
Amazon MSK
AWS Glue Streaming or EMR Serverless
Delta tables on S3
Glue Data Catalog
CloudWatch Logs
IAM and Secrets Manager
Terraform
```

### Expected behavior

Core concepts stay the same:

- topics,
- partitions,
- offsets,
- consumer groups,
- checkpointing,
- Delta logs,
- Bronze/Silver/Gold,
- replay,
- quarantine.

Operational mechanisms change:

- local commands become CloudWatch/MSK/Glue/EMR monitoring,
- local file paths become S3 paths,
- local environment variables become job parameters and secrets,
- manual infrastructure becomes Terraform.

### Concept to understand

Cloud migration should not change the data model or processing semantics.

It should change the runtime, storage, security, and observability layer.

## Scenario 13: Suspicious topic growth

### Example

A producer bug causes many invalid JSON records.

### Expected behavior

Kafka Streams routes many records to:

```text
events.suspicious
```

Spark Bronze stores them in:

```text
data/bronze/events_suspicious
```

Future Gold metrics should expose a spike in suspicious/quarantine counts.

### Why this matters

Invalid records are not just bad data.

They are operational signals.

A sudden spike may indicate:

- producer deployment bug,
- schema mismatch,
- corrupted source data,
- serialization issue,
- incompatible contract change.

### Concept to understand

Data quality metrics are part of observability.

## Scenario 14: Metrics topic contains updates, not final facts

### Example

`events.kstream_metrics` contains multiple records for the same window:

```text
count = 1
count = 2
count = 3
...
```

### Expected behavior

This is normal.

Kafka Streams emits aggregation updates as state changes.

### Why this matters

A downstream consumer must understand whether a topic contains:

- raw facts,
- corrections,
- state updates,
- final window results.

### Concept to understand

Stateful streaming output is often an update stream, not a simple append-only fact table.

Silver or Gold may need to keep the latest update per metric key/window.

## Scenario 15: Local runtime is down

### Example

Podman machine is stopped.

### Expected behavior

Local Kafka, Kafka Streams, and Spark containers are unavailable.

Previously written Delta files under `data/` may still exist on the host.

### Recovery

Start Podman:

```bash
podman machine start
```

Start the stack:

```bash
podman-compose up -d
```

Check containers:

```bash
podman ps -a
```

Check Spark logs:

```bash
podman logs --tail=100 relp-spark-bronze-ingestion
```

### Concept to understand

Runtime availability and stored data are separate concerns.

The local containers may be down, but Delta files already written to `data/bronze` can still exist.