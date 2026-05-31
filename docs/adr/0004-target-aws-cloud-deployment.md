# ADR 0004: Target AWS for cloud deployment

## Status

Accepted

## Context

The project was initially planned around an Azure-oriented cloud deployment, including Event Hubs, ADLS Gen2, Databricks, Unity Catalog, Key Vault, and Azure Monitor.

The project is now being aligned with AWS Data Engineering interview preparation and future AWS cloud implementation.

The local implementation already covers the core portable concepts:

- Kafka topics, partitions, offsets, keys, and consumer lag,
- Kafka Streams stateless and stateful processing,
- repartition topics and changelog topics,
- Spark Structured Streaming,
- checkpointing,
- Delta Bronze storage,
- raw Kafka metadata preservation,
- Bronze/Silver/Gold lakehouse design.

These concepts are cloud-portable and can be mapped to AWS managed services.

## Decision

Target AWS for the cloud deployment path.

The intended AWS mapping is:

| Local / conceptual component | AWS target |
|---|---|
| Local Kafka in KRaft mode | Amazon MSK |
| Local Spark container | AWS Glue Streaming or Amazon EMR Serverless |
| Local Delta files | Delta Lake tables on S3 |
| Local metadata assumptions | AWS Glue Data Catalog |
| Local logs | CloudWatch Logs |
| Local secrets/configuration | AWS Secrets Manager / Parameter Store |
| Local manual infrastructure | Terraform-managed AWS infrastructure |

## Consequences

Positive:

- The project becomes directly relevant for AWS Data Engineer interviews.
- Local Kafka/Spark/Delta concepts remain valid.
- The cloud path can demonstrate MSK, S3, Glue/EMR, Glue Catalog, IAM, CloudWatch, and Terraform.
- The project can still be explained as cloud-portable because the core streaming and lakehouse concepts are not Azure-specific.

Trade-offs:

- Existing Azure-oriented documentation must be updated.
- Azure-specific services such as Event Hubs, ADLS Gen2, Key Vault, and Unity Catalog are no longer the primary target.
- A later runtime decision is still required between AWS Glue Streaming and Amazon EMR Serverless.

## Notes

The local implementation remains the primary learning and development environment.

AWS deployment will be added after the local Silver and Gold layers are better defined, so that the cloud work focuses on deployment, security, observability, and operations rather than replacing unfinished pipeline logic.