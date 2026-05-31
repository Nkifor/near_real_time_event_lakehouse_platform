
# ADR 0003: Perform full validation in Silver, not Kafka Streams

## Status

Accepted

## Context

Kafka Streams is used as a lightweight preprocessing component before Spark/Delta ingestion.

It currently performs fast envelope prevalidation:

- valid JSON,
- non-empty `event_id`,
- non-empty `event_type`,
- non-empty `event_time`,
- maximum payload size.

The project also needs deeper validation:

- supported `schema_version`,
- event-type-specific payload schema,
- correct business field types,
- duplicate `event_id`,
- late event handling,
- quarantine routing,
- typed domain outputs.

These checks require richer schema handling, stateful Spark logic, replay support, and access to Bronze records.

## Decision

Kafka Streams will remain responsible for lightweight technical prevalidation and operational metrics.

Full semantic validation will be implemented in the Silver layer.

Kafka Streams responsibilities:

- route technically malformed records to `events.suspicious`,
- route technically acceptable records to `events.accepted`,
- emit lightweight operational metrics to `events.kstream_metrics`.

Silver responsibilities:

- parse event envelopes,
- validate `schema_version`,
- parse payloads based on `event_type`,
- validate business field types,
- detect duplicates,
- handle late events with Spark watermarks,
- write valid records to typed Silver tables,
- write invalid records to quarantine.

## Consequences

Positive:

- Kafka Streams remains fast and simple.
- Silver validation can be replayed from Bronze after parser fixes.
- Business validation is centralized in Spark/Delta.
- Quarantine logic can preserve rich validation errors.
- More complex stateful logic can use Spark checkpoints and Delta tables.

Trade-offs:

- Some semantically invalid events may pass through `events.accepted`.
- `events.accepted` means technically accepted, not business-valid.
- Consumers must understand that final correctness is determined in Silver.

## Notes

Examples of records that may pass Kafka Streams but fail in Silver:

- unsupported `schema_version`,
- wrong `amount` type,
- duplicated `event_id`,
- late event beyond the allowed watermark,
- payload incompatible with `event_type`.