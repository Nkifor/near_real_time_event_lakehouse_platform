# Silver Validation Design

## Purpose

The Silver layer is responsible for turning raw Bronze records into validated, structured, and queryable data.

Bronze stores raw Kafka records and Kafka metadata.

Silver interprets those records.

The main responsibility of Silver is to decide:

```text
Is this event business-valid?
Can it be safely used by downstream analytics?
Should it be written to a typed table or quarantined?
```

Important distinction:

```text
events.accepted != business-valid
```

`events.accepted` means that the record passed lightweight Kafka Streams technical prevalidation.

Silver performs deeper semantic validation.

## Current pipeline position

Current implemented flow:

```text
Python producer
    ↓
Kafka topic: events.raw
    ↓
Kafka Streams preprocessor
    ├── events.accepted
    ├── events.suspicious
    └── events.kstream_metrics
    ↓
Spark Bronze ingestion
    ├── data/bronze/events_raw
    ├── data/bronze/events_accepted
    ├── data/bronze/events_suspicious
    └── data/bronze/events_kstream_metrics
```

Planned Silver flow:

```text
data/bronze/events_accepted
    ↓
Silver validation
    ├── data/silver/events_valid
    ├── data/silver/events_quarantine
    └── data/silver/payment_authorized
```

## Silver input tables

The first Silver implementation will read from:

```text
data/bronze/events_accepted
```

Later Silver jobs may also consume:

```text
data/bronze/events_suspicious
data/bronze/events_kstream_metrics
```

The first implementation focuses on technically accepted event records.

## Bronze input shape

Bronze records contain Kafka metadata and raw payload.

Expected Bronze columns:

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
| `processing_date` | Processing date |

The technical identity of a Kafka record is:

```text
kafka_topic + kafka_partition + kafka_offset
```

Silver must preserve this lineage.

## Expected event envelope

Silver expects `raw_value` to contain an event envelope similar to:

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

## Silver responsibilities

Silver is responsible for:

- parsing JSON from `raw_value`,
- validating required envelope fields,
- validating `schema_version`,
- validating `event_type`,
- parsing payload based on `event_type` and `schema_version`,
- validating business field types,
- preserving Kafka lineage,
- collecting validation errors,
- writing valid records to Silver valid tables,
- writing invalid records to quarantine,
- preparing data for deduplication and watermarking.

## What Silver does not do yet

The first Silver implementation does not need to solve everything at once.

Initial version:

- parse envelope,
- validate required fields,
- validate supported `schema_version`,
- validate supported `event_type`,
- parse `payment_authorized` payload,
- write valid and quarantine outputs.

Later versions will add:

- streaming deduplication,
- watermarking,
- late event handling,
- multiple event types,
- schema evolution support,
- Gold metrics.

## Validation categories

Silver validation errors should be explicit and machine-readable.

Example validation error codes:

| Error code | Meaning |
|---|---|
| `INVALID_JSON` | `raw_value` cannot be parsed as JSON |
| `MISSING_EVENT_ID` | `event_id` is missing |
| `MISSING_EVENT_TYPE` | `event_type` is missing |
| `MISSING_SCHEMA_VERSION` | `schema_version` is missing |
| `MISSING_EVENT_TIME` | `event_time` is missing |
| `INVALID_EVENT_TIME` | `event_time` cannot be parsed as timestamp |
| `UNSUPPORTED_SCHEMA_VERSION` | `schema_version` is not supported |
| `UNSUPPORTED_EVENT_TYPE` | `event_type` is not supported |
| `MISSING_PAYLOAD` | `payload` is missing |
| `INVALID_PAYLOAD` | `payload` cannot be parsed for the event type |
| `MISSING_PAYMENT_ID` | `payment_id` is missing |
| `MISSING_ORDER_ID` | `order_id` is missing |
| `INVALID_AMOUNT` | `amount` is missing or has invalid type |
| `INVALID_CURRENCY` | `currency` is missing or unsupported |
| `INVALID_STATUS` | `status` is missing or unsupported |

## Supported event types

Initial supported event type:

```text
payment_authorized
```

Initial supported schema version:

```text
1.0
```

Future event types may include:

```text
payment_captured
payment_failed
order_created
order_cancelled
refund_created
```

## Payment authorized payload schema

For:

```text
event_type = payment_authorized
schema_version = 1.0
```

Expected payload:

| Field | Type | Required |
|---|---|---|
| `payment_id` | string | yes |
| `order_id` | string | yes |
| `amount` | decimal/double | yes |
| `currency` | string | yes |
| `status` | string | yes |

Allowed values:

```text
currency = PLN
status = authorized
```

Later versions may support more currencies and statuses.

## Silver output tables

### `data/silver/events_valid`

This table contains valid, parsed event envelopes.

Expected columns:

| Column | Purpose |
|---|---|
| `event_id` | Event identifier |
| `event_type` | Event type |
| `schema_version` | Event schema version |
| `event_time` | Parsed event timestamp |
| `source` | Source system |
| `correlation_id` | Business correlation ID |
| `producer_id` | Producer identifier |
| `payload_json` | Payload preserved as JSON/string/struct |
| `kafka_topic` | Source Kafka topic |
| `kafka_partition` | Source Kafka partition |
| `kafka_offset` | Source Kafka offset |
| `bronze_ingested_at` | Bronze ingestion timestamp |
| `silver_processed_at` | Silver processing timestamp |
| `processing_date` | Processing date |

### `data/silver/events_quarantine`

This table contains records that failed Silver validation.

Expected columns:

| Column | Purpose |
|---|---|
| `kafka_topic` | Source Kafka topic |
| `kafka_partition` | Source Kafka partition |
| `kafka_offset` | Source Kafka offset |
| `kafka_key` | Kafka record key |
| `raw_value` | Original raw record |
| `validation_errors` | List of validation error codes |
| `quarantined_at` | Silver quarantine timestamp |
| `bronze_ingested_at` | Bronze ingestion timestamp |
| `processing_date` | Processing date |

### `data/silver/payment_authorized`

This table contains typed valid `payment_authorized` events.

Expected columns:

| Column | Purpose |
|---|---|
| `event_id` | Event identifier |
| `event_time` | Event timestamp |
| `source` | Source system |
| `correlation_id` | Order/correlation ID |
| `producer_id` | Producer identifier |
| `payment_id` | Payment identifier |
| `order_id` | Order identifier |
| `amount` | Payment amount |
| `currency` | Payment currency |
| `status` | Payment status |
| `kafka_topic` | Source Kafka topic |
| `kafka_partition` | Source Kafka partition |
| `kafka_offset` | Source Kafka offset |
| `bronze_ingested_at` | Bronze ingestion timestamp |
| `silver_processed_at` | Silver processing timestamp |

## Quarantine strategy

Quarantine is not a failure of the pipeline.

Quarantine is an intentional output for records that cannot be safely used downstream.

A quarantined record should preserve:

- original raw value,
- Kafka lineage,
- validation error list,
- processing timestamp.

This makes it possible to:

- debug producer issues,
- identify schema drift,
- monitor data quality,
- fix parser logic,
- replay records later.

## Deduplication strategy

Deduplication will be added after the first Silver validation implementation.

Candidate deduplication key:

```text
event_id
```

Initial strategy:

```text
Keep the first valid event_id within the configured watermark horizon.
Mark or quarantine later duplicates.
```

Important concept:

```text
Streaming deduplication is stateful.
```

Spark must remember previously seen `event_id` values.

This requires:

- state store,
- checkpointing,
- watermarking,
- state retention policy.

## Late event strategy

Late event handling will be added after initial validation.

Important distinction:

```text
event_time != processing_time
```

A record may be processed now but represent an event that happened much earlier.

Silver should eventually classify records as:

- on-time,
- late but accepted,
- too late and quarantined,
- duplicate and late.

Watermarking will define how long Spark waits for late events.

## Processing mode

The final Silver implementation should support streaming.

However, the first implementation may be developed in a local batch-style mode against existing Bronze Delta data for easier debugging.

Recommended implementation path:

```text
1. Build parsing and validation functions.
2. Test them locally on static Bronze reads.
3. Convert the job to Structured Streaming.
4. Add checkpointing.
5. Add deduplication and watermarking.
```

## First implementation scope

The first code implementation should do only this:

```text
Read data/bronze/events_accepted.
Parse raw_value as JSON envelope.
Validate required envelope fields.
Validate event_type and schema_version.
Parse payment_authorized payload.
Create validation_errors.
Write valid records to data/silver/events_valid.
Write invalid records to data/silver/events_quarantine.
Write typed payment records to data/silver/payment_authorized.
```

Do not add watermarking and deduplication in the first Silver commit.

Those should be separate commits.

## Future implementation steps

Recommended commit sequence:

```text
1. Add Silver validation design.
2. Add basic Silver parser and validation job.
3. Add Silver quarantine output.
4. Add typed payment_authorized Silver table.
5. Add validation unit tests.
6. Add streaming mode and checkpoints.
7. Add watermarking.
8. Add deduplication.
9. Add late event classification.
10. Add Gold data quality metrics.
```

## AWS mapping

Local Silver paths:

```text
data/silver/events_valid
data/silver/events_quarantine
data/silver/payment_authorized
```

AWS target paths:

```text
s3://<bucket>/silver/events_valid
s3://<bucket>/silver/events_quarantine
s3://<bucket>/silver/payment_authorized
```

Local Spark runtime:

```text
Spark container in Podman
```

AWS runtime options:

```text
AWS Glue Streaming
Amazon EMR Serverless
```

Metadata target:

```text
AWS Glue Data Catalog
```

Monitoring target:

```text
CloudWatch Logs and metrics
```

## Key concepts introduced by Silver

Silver introduces the most important Spark concepts in the project:

- `from_json`,
- `StructType`,
- schema enforcement,
- permissive parsing,
- validation error arrays,
- quarantine tables,
- typed domain tables,
- watermarking,
- stateful deduplication,
- late data handling,
- checkpointed streaming state.

## Open decisions

The following decisions are intentionally left open for later implementation:

- Should duplicates be quarantined or flagged in a valid table?
- What watermark duration should be used?
- Should late-but-valid records be accepted or separated?
- Should unsupported schema versions be quarantined or routed to a dedicated schema evolution table?
- Should Gold metrics use only Silver valid records or also quarantine records?
- Should Silver be implemented first as batch-on-Bronze or streaming-on-Bronze?