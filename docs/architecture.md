# Architecture

## Purpose

This project implements a near-real-time event lakehouse pipeline.

The goal is to understand and demonstrate the core concepts behind production-grade data engineering systems:

- event streaming,
- Kafka topics, partitions, offsets and consumer groups,
- Kafka Streams preprocessing,
- stateful stream processing,
- Spark Structured Streaming,
- Bronze/Silver/Gold lakehouse architecture,
- Delta Lake transaction logs,
- checkpointing and recovery,
- replay and backfill,
- operational failure scenarios,
- AWS cloud mapping.

The project is developed locally first and is designed to be cloud-portable.

The current cloud target is AWS.

## Current local architecture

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

## Current implemented components

### Python producer

The Python producer simulates a payment service.

It currently generates `payment_authorized` events and writes them to:

```text
events.raw
```

The producer can intentionally inject dirty events, including:

- invalid JSON,
- missing `event_id`,
- missing `event_time`,
- wrong payload field types,
- unsupported `schema_version`,
- duplicate `event_id`,
- late events.

This is intentional. The project is not designed around perfect input data. It is designed around realistic production data quality problems.

### Kafka

Kafka is used as the event streaming backbone.

Current local topic set:

| Topic | Purpose |
|---|---|
| `events.raw` | Raw events from producers |
| `events.accepted` | Technically accepted events after Kafka Streams prevalidation |
| `events.suspicious` | Technically malformed or suspicious records |
| `events.kstream_metrics` | Stateful technical metrics emitted by Kafka Streams |

Kafka provides:

- durable event log,
- partitioned scalability,
- offset-based replay,
- decoupling between producers and consumers,
- consumer group-based parallel consumption.

### Kafka Streams preprocessor

Kafka Streams reads from:

```text
events.raw
```

It performs lightweight envelope prevalidation.

Current prevalidation checks:

- valid JSON,
- non-empty `event_id`,
- non-empty `event_type`,
- non-empty `event_time`,
- maximum payload size.

It writes:

```text
events.accepted
events.suspicious
events.kstream_metrics
```

Kafka Streams intentionally does not perform full business validation.

Examples of checks not handled by Kafka Streams:

- supported `schema_version`,
- payload schema validation,
- wrong payload business types,
- duplicate `event_id`,
- late event business rules.

Those responsibilities belong to the Silver layer.

### Kafka Streams metrics

Kafka Streams emits a stateful metric:

```text
events_count_1m by source and event_type
```

The metric uses:

- event-time timestamp extraction from `event_time`,
- 1-minute tumbling windows,
- 5-minute grace period,
- local state store,
- changelog topic,
- repartition topic.

This demonstrates stateful stream processing before Spark.

### Spark Bronze ingestion

Spark Structured Streaming consumes Kafka topics and writes raw records to Delta Bronze paths.

Current Bronze inputs:

```text
events.raw
events.accepted
events.suspicious
events.kstream_metrics
```

Current Bronze outputs:

```text
data/bronze/events_raw
data/bronze/events_accepted
data/bronze/events_suspicious
data/bronze/events_kstream_metrics
```

Current checkpoint paths:

```text
data/checkpoints/bronze/events_raw
data/checkpoints/bronze/events_accepted
data/checkpoints/bronze/events_suspicious
data/checkpoints/bronze/events_kstream_metrics
```

## Bronze layer design

Bronze is the raw ingestion layer.

Bronze stores:

- Kafka metadata,
- Kafka key,
- Kafka value as raw string,
- ingestion timestamp,
- processing date.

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
| `processing_date` | Date derived at Spark processing time |

The technical identity of a Kafka record is:

```text
topic + partition + offset
```

Bronze preserves that identity.

This is important for:

- audit,
- debugging,
- replay,
- backfill,
- comparison with Kafka offsets,
- recovery after parser bugs,
- tracing specific records through the pipeline.

Bronze does not decide whether the event is business-valid.

## Why Bronze does not fully parse JSON

Bronze intentionally stores `raw_value` as a string.

This avoids early data loss.

If the parser is wrong, if the schema changes, or if the payload is malformed, the original record is still available.

Bronze answers:

```text
What exactly arrived?
Where did it come from?
Which Kafka offset did it have?
When was it ingested?
Can it be replayed later?
```

Silver answers:

```text
Is the event valid?
Is schema_version supported?
Is the payload valid for event_type?
Is the event duplicate?
Is the event late?
Should it go to a typed table or quarantine?
```

## Planned Silver architecture

Silver will read from local Bronze Delta tables.

Expected inputs:

```text
data/bronze/events_accepted
data/bronze/events_suspicious
data/bronze/events_kstream_metrics
```

Expected outputs:

```text
data/silver/events_valid
data/silver/events_quarantine
data/silver/payment_authorized
```

Silver will add:

- JSON envelope parsing,
- schema enforcement,
- `schema_version` validation,
- `event_type`-based payload parsing,
- validation error collection,
- quarantine routing,
- deduplication by `event_id`,
- late event handling,
- typed domain tables.

Important distinction:

```text
events.accepted does not mean business-valid.
events.accepted means technically accepted by Kafka Streams.
```

Final business correctness is decided in Silver.

## Planned Gold architecture

Gold will be built on top of Silver.

Expected Gold outputs:

```text
data/gold/event_counts_by_minute
data/gold/data_quality_summary
data/gold/late_event_metrics
data/gold/duplicate_event_metrics
data/gold/pipeline_latency_metrics
```

Gold will answer analytical and operational questions:

- how many valid events arrived per minute?
- how many records were quarantined?
- which validation errors are most common?
- how many duplicates were detected?
- how many late events arrived?
- what is Kafka-to-Bronze latency?
- what is Bronze-to-Silver latency?

## Target AWS architecture

The local architecture maps to AWS managed services.

```text
Application event producers
    ↓
Amazon MSK
    ↓
Kafka Streams preprocessor
    ├── events.accepted
    ├── events.suspicious
    └── events.kstream_metrics
    ↓
AWS Glue Streaming or Amazon EMR Serverless Spark
    ├── Bronze raw Delta tables on S3
    ├── Silver validated/quarantine Delta tables on S3
    ├── Silver typed domain Delta tables on S3
    └── Gold metrics Delta tables on S3
    ↓
AWS Glue Data Catalog
    ↓
Athena / downstream analytics
    ↓
CloudWatch + IAM + Secrets Manager + Terraform
```

## Local-to-AWS mapping

| Local component | AWS target |
|---|---|
| Local Kafka in Podman | Amazon MSK |
| Kafka topics | MSK topics |
| Kafka Streams container | Kafka Streams app deployed on ECS/EKS/EC2 or equivalent runtime |
| Local Spark container | AWS Glue Streaming or Amazon EMR Serverless |
| Local Delta paths under `data/` | Delta Lake tables on S3 |
| Local checkpoints under `data/checkpoints` | Spark checkpoints on S3 |
| Local environment variables | AWS job parameters / Secrets Manager / Parameter Store |
| Local logs | CloudWatch Logs |
| Local manual infrastructure | Terraform-managed AWS infrastructure |
| Local inspection commands | CloudWatch, MSK metrics, Spark job logs, Athena queries |

## AWS runtime decision: Glue Streaming vs EMR Serverless

The project can use either AWS Glue Streaming or Amazon EMR Serverless for Spark workloads.

### AWS Glue Streaming

Advantages:

- serverless,
- AWS-native ETL service,
- integrates with Glue Data Catalog,
- good fit for managed data engineering pipelines,
- less cluster management.

Trade-offs:

- less low-level Spark control,
- dependency and runtime customization may require extra care,
- not always ideal for advanced Spark tuning.

### Amazon EMR Serverless

Advantages:

- Spark-native managed runtime,
- more control over Spark configuration,
- good fit for complex Spark Structured Streaming jobs,
- better when custom dependencies or advanced Spark tuning are important.

Trade-offs:

- more platform/runtime responsibility,
- may require more detailed job configuration,
- slightly less “ETL managed service” feel than Glue.

Current project position:

```text
Local development first.
Silver and Gold logic first.
AWS runtime choice later.
```

The project should not move to AWS before the local Silver and Gold layers are clearly defined.

## Key architecture principles

### 1. Preserve raw data before interpreting it

Raw data should be stored before business interpretation.

This allows replay and recovery.

### 2. Separate technical prevalidation from semantic validation

Kafka Streams performs fast technical checks.

Silver performs full semantic validation.

### 3. Keep Kafka lineage

Bronze preserves:

```text
topic + partition + offset
```

This allows traceability from Delta back to Kafka.

### 4. Use checkpointing deliberately

Spark checkpoints are part of streaming state.

They are not disposable cache.

Deleting a checkpoint changes replay behavior.

### 5. Design for failure

The project intentionally includes bad records, duplicates, late events, and schema drift.

The goal is not to avoid these cases.

The goal is to handle and explain them.