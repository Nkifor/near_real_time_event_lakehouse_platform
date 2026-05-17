# ADR 0001: Use Kafka KRaft locally

## Status

Accepted

## Context

The project needs a local Kafka environment for development and learning. Older Kafka setups often used Zookeeper, but this project uses a modern single-node Kafka setup in KRaft mode.

## Decision

Use one Kafka container in KRaft mode through Podman Compose.

## Consequences

Positive:
- no separate Zookeeper container,
- simpler local setup,
- closer to modern Kafka architecture,
- easier development environment.

Trade-offs:
- single broker only,
- no high availability locally,
- replication factor must be 1,
- local setup does not represent production security settings.