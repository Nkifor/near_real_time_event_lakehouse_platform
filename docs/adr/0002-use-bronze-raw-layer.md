# ADR 0002: Use a raw Bronze layer

## Status

Accepted

## Context

The pipeline receives variable JSON events from Kafka topics.

Some records may be malformed, incomplete, duplicated, late, or incompatible with the currently supported schema versions. If the first Spark layer tried to fully parse and validate every record immediately, bad parser logic or schema changes could cause data loss or make replay difficult.

The project needs an auditable raw ingestion layer that preserves exactly what arrived from Kafka.

## Decision

Use a raw Bronze layer as the first Spark/Delta storage layer.

Bronze stores Kafka records with technical metadata:

- `kafka_topic`,
- `kafka_partition`,
- `kafka_offset`,
- `kafka_timestamp`,
- `kafka_timestamp_type`,
- `kafka_key`,
- `raw_value`,
- `raw_size_bytes`,
- `configured_source_topic`,
- `ingested_at`,
- `processing_date`.

Bronze does not perform business validation or payload parsing.

## Consequences

Positive:

- Original Kafka records are preserved for audit and debugging.
- Bad parser logic can be fixed later and data can be reprocessed from Bronze.
- Kafka lineage is preserved through `topic + partition + offset`.
- Bronze can support replay, backfill, and validation recovery scenarios.

Trade-offs:

- Bronze contains malformed and semantically invalid records.
- Downstream Silver logic must handle parsing and validation explicitly.
- Storage usage is higher because raw values are retained.

## Notes

Bronze answers:

```text
What exactly arrived?
From which Kafka topic, partition and offset?
When was it ingested?
Can it be replayed or reprocessed later?