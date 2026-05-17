# ADR 0001: Use Kafka KRaft locally

## Status

Accepted

## Context

The project needs a local Kafka environment for development and learning.

Older local Kafka setups commonly used Zookeeper. This project uses Kafka in KRaft mode, where Kafka itself manages cluster metadata through the controller role.

The local environment is intended for development and learning. It is not intended to represent production-grade security or high availability.

## Decision

Use a single Kafka container running in KRaft mode through Podman Compose.

The local Kafka container acts as both:

- broker,
- controller.

Kafka UI is included for inspecting topics, partitions, offsets, and messages.

## Consequences

Positive:

- no separate Zookeeper container,
- simpler local setup,
- closer to modern Kafka architecture,
- easy local development,
- enough for learning topics, partitions, offsets, producers, and consumers.

Trade-offs:

- single broker only,
- no high availability,
- replication factor must be 1,
- plaintext communication is used locally,
- local configuration must not be treated as a production security model.

## Local listener model

Host applications use:

```text
localhost:9092

