# Kafka Concepts Used in This Project

## Purpose

This document explains Kafka and Kafka Streams concepts as they are used in this project.

The goal is not to describe Kafka in abstract terms, but to connect each concept to the actual implementation.

## Topic

A Kafka topic is a named append-only event log.

Current project topics:

| Topic | Purpose |
|---|---|
| `events.raw` | Raw producer output |
| `events.accepted` | Technically accepted records from Kafka Streams |
| `events.suspicious` | Technically malformed records from Kafka Streams |
| `events.kstream_metrics` | Kafka Streams stateful metric output |

A topic stores records in partitions.

## Partition

A partition is an ordered append-only log inside a topic.

Ordering is guaranteed only within a single partition.

There is no global ordering across all partitions of a topic.

In this project, topics use multiple partitions to demonstrate:

- distribution,
- parallelism,
- offsets per partition,
- partition skew,
- producer key effects.

## Offset

An offset is the position of a record inside a partition.

Offsets are scoped to a partition.

Example:

```text
events.raw partition 3 offset 126
```

This identifies one specific Kafka record.

A complete Kafka record identity is:

```text
topic + partition + offset
```

This identity is preserved in Bronze as:

```text
kafka_topic
kafka_partition
kafka_offset
```

## Kafka key

A Kafka key determines partitioning.

The current producer uses:

```text
key = event_id
```

This gives relatively even distribution because event IDs are random.

Trade-off:

- good distribution,
- no ordering guarantee per business entity such as `order_id`.

Alternative keys could be:

```text
key = order_id
key = payment_id
key = source
```

Each choice has trade-offs.

### key = event_id

Advantages:

- good distribution,
- avoids hot partitions in this simulation.

Disadvantages:

- events from the same order may go to different partitions,
- no per-order ordering guarantee.

### key = order_id

Advantages:

- events for the same order go to the same partition,
- ordering per order is easier to reason about.

Disadvantages:

- risk of skew if some orders generate many events,
- lower distribution if key cardinality is low.

### key = source

Advantages:

- simple routing by system source.

Disadvantages:

- very high skew if most events come from one source,
- poor partition utilization.

## Producer

The Python producer writes events to:

```text
events.raw
```

It intentionally creates both clean and dirty events.

Dirty event generation is important because production data pipelines must handle:

- invalid JSON,
- missing fields,
- wrong types,
- unsupported schema versions,
- duplicates,
- late events.

## Consumer group

A Kafka consumer group tracks consumption progress.

Kafka Streams uses the application ID as its consumer group:

```text
relp-kstream-preprocessor
```

The group consumes from:

```text
events.raw
```

and, after adding stateful metrics, also from its internal repartition topic.

Consumer group state includes committed offsets.

## Lag

Lag is the difference between the latest available offset and the current committed consumer offset.

Conceptually:

```text
lag = log_end_offset - current_offset
```

Lag means the consumer is behind.

In this project, lag is checked with:

```bash
podman exec relp-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:19092 \
  --describe \
  --group relp-kstream-preprocessor
```

Expected healthy state after catch-up:

```text
LAG = 0
```

Lag is one of the most important operational metrics in Kafka systems.

## Replay

Kafka allows replay because data remains in topics for a retention period.

A consumer can replay data by:

- using a new consumer group,
- resetting offsets,
- starting from `earliest`,
- consuming from specific offsets.

In this project, replay concepts appear in two places:

1. Kafka-level replay from offsets.
2. Bronze-level replay from raw Delta records.

Bronze replay is often safer for parser fixes because raw records are already stored in Delta.

## Kafka Streams

Kafka Streams is used as a lightweight stream processor before Spark.

Current responsibilities:

- read `events.raw`,
- validate basic envelope quality,
- route valid records to `events.accepted`,
- route suspicious records to `events.suspicious`,
- emit stateful technical metrics to `events.kstream_metrics`.

Kafka Streams is not responsible for full business validation.

## Stateless processing

Stateless processing means each record can be processed independently.

Examples in this project:

- checking whether JSON is syntactically valid,
- checking whether `event_id` exists,
- checking whether `event_type` exists,
- routing a single invalid record to `events.suspicious`.

No previous records are required.

## Stateful processing

Stateful processing means the result depends on multiple records over time.

Example in this project:

```text
count events per source/event_type per 1-minute window
```

To count events, Kafka Streams must remember previous records in the same window.

This requires:

- state store,
- changelog topic,
- checkpoint-like recovery mechanism,
- repartitioning if the grouping key changes.

## Event-time processing

Kafka Streams metrics use event time extracted from:

```text
event_time
```

This is different from processing time.

### Event time

When the event happened according to the producer or source system.

### Processing time

When the processing engine handled the event.

These can differ when records are delayed, replayed, buffered, or late.

## Windowing

The current Kafka Streams metric uses a 1-minute tumbling window.

Example windows:

```text
20:00:00 - 20:01:00
20:01:00 - 20:02:00
20:02:00 - 20:03:00
```

A tumbling window does not overlap with the next window.

## Grace period

The metric uses a 5-minute grace period.

The grace period allows late events to still update a recently closed window.

Example:

```text
window:       20:00:00 - 20:01:00
grace period: 5 minutes
accepted until approximately: 20:06:00
```

After the window and grace period expire, Kafka Streams can skip very late records for that aggregation.

## Stream time

Stream time is Kafka Streams' notion of progress through event time.

It is based on observed record timestamps, not wall-clock time.

This matters because very late records can be skipped when stream time has already advanced beyond the allowed window plus grace period.

## Repartition topic

A repartition topic is created when Kafka Streams needs to regroup records by a new key.

Input records are keyed by:

```text
event_id
```

Metrics are grouped by:

```text
source|event_type
```

Because the grouping key changes, Kafka Streams needs to physically redistribute records so that records for the same aggregation key are processed by the same task.

Example internal topic:

```text
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-repartition
```

## Partition skew

Partition skew happens when one key or a small number of keys receive most records.

In this project, most metric records currently use the same aggregation key:

```text
payment_service|payment_authorized
```

This means most repartitioned records may land in one partition.

That is expected for the current dataset and demonstrates low-cardinality key skew.

Future improvements:

- more event types,
- more sources,
- better aggregation dimensions,
- monitoring per partition,
- scaling based on real cardinality.

## State store

Kafka Streams uses a state store to keep aggregation state.

Current state store:

```text
event-counts-by-source-event-type-1m
```

Conceptually, it stores:

```text
payment_service|payment_authorized|20:05-20:06 = 29
```

The state store is local to the Kafka Streams application instance.

## Changelog topic

A changelog topic backs up the state store.

If the Kafka Streams application restarts, it can restore local state from the changelog topic.

Example internal topic:

```text
relp-kstream-preprocessor-event-counts-by-source-event-type-1m-changelog
```

Messages in this topic may look binary or unreadable because Kafka Streams uses internal serialization for windowed keys and counts.

The human-readable metric output is:

```text
events.kstream_metrics
```

## Accepted vs business-valid

A critical project distinction:

```text
events.accepted != business-valid
```

`events.accepted` means:

```text
The record passed lightweight Kafka Streams technical prevalidation.
```

It does not mean:

```text
The payload schema is valid.
The schema_version is supported.
The event is not duplicated.
The event is not too late.
```

Those checks belong to Silver.

## Why not validate everything in Kafka Streams?

Kafka Streams is used here for fast lightweight preprocessing.

Full validation is placed in Silver because Silver can:

- use Bronze replay,
- preserve rich validation errors,
- write quarantine tables,
- use Spark schemas,
- implement deduplication and watermarking,
- rerun validation after parser fixes.

This keeps Kafka Streams simple and keeps business correctness in Spark/Delta.