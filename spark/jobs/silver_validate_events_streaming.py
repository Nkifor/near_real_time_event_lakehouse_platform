from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from relp_spark.silver_validation import (
    add_validation_errors,
    build_events_quarantine,
    build_events_valid,
    build_payment_authorized,
    deduplicate_by_event_id,
    extract_event_fields,
)


BRONZE_ACCEPTED_PATH = os.getenv(
    "BRONZE_ACCEPTED_PATH",
    "/data/bronze/events_accepted",
)

SILVER_BASE_PATH = os.getenv(
    "SILVER_BASE_PATH",
    "/data/silver",
)

SILVER_CHECKPOINT_BASE_PATH = os.getenv(
    "SILVER_CHECKPOINT_BASE_PATH",
    "/data/checkpoints/silver",
)

TRIGGER_PROCESSING_TIME = os.getenv(
    "TRIGGER_PROCESSING_TIME",
    "10 seconds",
)

DEDUP_WATERMARK_DELAY = os.getenv(
    "DEDUP_WATERMARK_DELAY",
    "10 minutes",
)


def read_bronze_accepted_stream(spark: SparkSession) -> DataFrame:
    return spark.readStream.format("delta").load(BRONZE_ACCEPTED_PATH)


def start_delta_stream(
    df: DataFrame,
    *,
    output_path: str,
    checkpoint_path: str,
    query_name: str,
) -> StreamingQuery:
    return (
        df.writeStream.format("delta")
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .queryName(query_name)
        .trigger(processingTime=TRIGGER_PROCESSING_TIME)
        .start()
    )


def start_silver_streams(spark: SparkSession) -> list[StreamingQuery]:
    bronze_stream_df = read_bronze_accepted_stream(spark)

    validated_stream_df = add_validation_errors(
        extract_event_fields(bronze_stream_df),
    )

    events_valid_df = build_events_valid(validated_stream_df)
    events_quarantine_df = build_events_quarantine(validated_stream_df)
    payment_authorized_df = build_payment_authorized(validated_stream_df)
    events_deduplicated_df = deduplicate_by_event_id(
       events_valid_df,
       watermark_delay=DEDUP_WATERMARK_DELAY,
    )

    payment_authorized_deduplicated_df = deduplicate_by_event_id(
       payment_authorized_df,
       watermark_delay=DEDUP_WATERMARK_DELAY,
    )


    return [
        start_delta_stream(
            events_valid_df,
            output_path=f"{SILVER_BASE_PATH}/events_valid",
            checkpoint_path=f"{SILVER_CHECKPOINT_BASE_PATH}/events_valid",
            query_name="silver_events_valid",
        ),
        start_delta_stream(
            events_quarantine_df,
            output_path=f"{SILVER_BASE_PATH}/events_quarantine",
            checkpoint_path=f"{SILVER_CHECKPOINT_BASE_PATH}/events_quarantine",
            query_name="silver_events_quarantine",
        ),
        start_delta_stream(
            payment_authorized_df,
            output_path=f"{SILVER_BASE_PATH}/payment_authorized",
            checkpoint_path=f"{SILVER_CHECKPOINT_BASE_PATH}/payment_authorized",
            query_name="silver_payment_authorized",
        ),
        start_delta_stream(
            events_deduplicated_df,
            output_path=f"{SILVER_BASE_PATH}/events_deduplicated",
            checkpoint_path=f"{SILVER_CHECKPOINT_BASE_PATH}/events_deduplicated",
            query_name="silver_events_deduplicated",
        ),
        start_delta_stream(
            payment_authorized_deduplicated_df,
            output_path=f"{SILVER_BASE_PATH}/payment_authorized_deduplicated",
            checkpoint_path=(
                f"{SILVER_CHECKPOINT_BASE_PATH}/"
                "payment_authorized_deduplicated"
            ),
            query_name="silver_payment_authorized_deduplicated",
        ),
    ]


def main() -> None:
    spark = (
        SparkSession.builder.appName("relp-silver-validation-streaming")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    queries = start_silver_streams(spark)

    for query in queries:
        print(
            "Started Silver streaming query "
            f"name={query.name}, "
            f"id={query.id}, "
            f"runId={query.runId}"
        )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()