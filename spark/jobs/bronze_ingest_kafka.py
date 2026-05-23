from __future__ import annotations

import os
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_date, current_timestamp, length, lit


@dataclass(frozen=True)
class BronzeKafkaTopicConfig:
    source_topic: str
    output_name: str


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:19092",
)

BRONZE_BASE_PATH = os.getenv(
    "BRONZE_BASE_PATH",
    "/tmp/relp/bronze",
)

CHECKPOINT_BASE_PATH = os.getenv(
    "CHECKPOINT_BASE_PATH",
    "/tmp/relp/checkpoints/bronze",
)

STARTING_OFFSETS = os.getenv(
    "STARTING_OFFSETS",
    "earliest",
)

TRIGGER_PROCESSING_TIME = os.getenv(
    "TRIGGER_PROCESSING_TIME",
    "10 seconds",
)

TOPICS = [
    BronzeKafkaTopicConfig(
        source_topic="events.raw",
        output_name="events_raw",
    ),
    BronzeKafkaTopicConfig(
        source_topic="events.accepted",
        output_name="events_accepted",
    ),
    BronzeKafkaTopicConfig(
        source_topic="events.suspicious",
        output_name="events_suspicious",
    ),
    BronzeKafkaTopicConfig(
        source_topic="events.kstream_metrics",
        output_name="events_kstream_metrics",
    ),
]


def read_kafka_topic_stream(
    spark: SparkSession,
    topic: str,
) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )


def to_bronze_dataframe(
    kafka_df: DataFrame,
    configured_source_topic: str,
) -> DataFrame:
    return kafka_df.select(
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("timestampType").alias("kafka_timestamp_type"),
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_value"),
        lit(configured_source_topic).alias("configured_source_topic"),
        length(col("value")).alias("raw_size_bytes"),
        current_timestamp().alias("ingested_at"),
        current_date().alias("processing_date"),
    )


def start_bronze_stream(
    spark: SparkSession,
    topic_config: BronzeKafkaTopicConfig,
):
    kafka_df = read_kafka_topic_stream(
        spark=spark,
        topic=topic_config.source_topic,
    )

    bronze_df = to_bronze_dataframe(
        kafka_df=kafka_df,
        configured_source_topic=topic_config.source_topic,
    )

    output_path = f"{BRONZE_BASE_PATH}/{topic_config.output_name}"
    checkpoint_path = f"{CHECKPOINT_BASE_PATH}/{topic_config.output_name}"

    return (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .option("path", output_path)
        .queryName(f"bronze_ingest_{topic_config.output_name}")
        .trigger(processingTime=TRIGGER_PROCESSING_TIME)
        .start()
    )


def main() -> None:
    spark = SparkSession.builder.appName("relp-bronze-kafka-ingestion").getOrCreate()

    queries = [
        start_bronze_stream(
            spark=spark,
            topic_config=topic_config,
        )
        for topic_config in TOPICS
    ]

    for query in queries:
        print(
            "Started query "
            f"name={query.name}, "
            f"id={query.id}, "
            f"runId={query.runId}"
        )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()