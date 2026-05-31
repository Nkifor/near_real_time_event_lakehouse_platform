from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    array,
    col,
    current_date,
    current_timestamp,
    expr,
    get_json_object,
    length,
    lit,
    size,
    to_timestamp,
    trim,
    when,
)


BRONZE_ACCEPTED_PATH = os.getenv(
    "BRONZE_ACCEPTED_PATH",
    "/data/bronze/events_accepted",
)

SILVER_BASE_PATH = os.getenv(
    "SILVER_BASE_PATH",
    "/data/silver",
)

SILVER_WRITE_MODE = os.getenv(
    "SILVER_WRITE_MODE",
    "overwrite",
)

SUPPORTED_EVENT_TYPE = "payment_authorized"
SUPPORTED_SCHEMA_VERSION = "1.0"
SUPPORTED_CURRENCY = "PLN"
SUPPORTED_STATUS = "authorized"


def read_bronze_accepted(spark: SparkSession) -> DataFrame:
    return spark.read.format("delta").load(BRONZE_ACCEPTED_PATH)


def extract_event_fields(bronze_df: DataFrame) -> DataFrame:
    payload_raw = get_json_object(col("raw_value"), "$.payload")

    return (
        bronze_df.withColumn("json_root", get_json_object(col("raw_value"), "$"))
        .withColumn("event_id", get_json_object(col("raw_value"), "$.event_id"))
        .withColumn("event_type", get_json_object(col("raw_value"), "$.event_type"))
        .withColumn("schema_version", get_json_object(col("raw_value"), "$.schema_version"))
        .withColumn("event_time_raw", get_json_object(col("raw_value"), "$.event_time"))
        .withColumn("event_time", to_timestamp(col("event_time_raw")))
        .withColumn("source", get_json_object(col("raw_value"), "$.source"))
        .withColumn("correlation_id", get_json_object(col("raw_value"), "$.correlation_id"))
        .withColumn("producer_id", get_json_object(col("raw_value"), "$.producer_id"))
        .withColumn("payload_raw", payload_raw)
        .withColumn("payment_id", get_json_object(col("raw_value"), "$.payload.payment_id"))
        .withColumn("order_id", get_json_object(col("raw_value"), "$.payload.order_id"))
        .withColumn("amount_raw", get_json_object(col("raw_value"), "$.payload.amount"))
        .withColumn("amount", col("amount_raw").cast("double"))
        .withColumn("currency", get_json_object(col("raw_value"), "$.payload.currency"))
        .withColumn("status", get_json_object(col("raw_value"), "$.payload.status"))
        .withColumn("silver_processed_at", current_timestamp())
        .withColumn("silver_processing_date", current_date())
    )


def add_validation_errors(events_df: DataFrame) -> DataFrame:
    null_string = lit(None).cast("string")

    is_payment_v1 = (
        (col("event_type") == lit(SUPPORTED_EVENT_TYPE))
        & (col("schema_version") == lit(SUPPORTED_SCHEMA_VERSION))
    )

    validation_error_candidates = array(
        when(col("json_root").isNull(), lit("INVALID_JSON")).otherwise(null_string),
        when(
            col("event_id").isNull() | (trim(col("event_id")) == ""),
            lit("MISSING_EVENT_ID"),
        ).otherwise(null_string),
        when(
            col("event_type").isNull() | (trim(col("event_type")) == ""),
            lit("MISSING_EVENT_TYPE"),
        ).otherwise(null_string),
        when(
            col("schema_version").isNull() | (trim(col("schema_version")) == ""),
            lit("MISSING_SCHEMA_VERSION"),
        ).otherwise(null_string),
        when(
            col("event_time_raw").isNull() | (trim(col("event_time_raw")) == ""),
            lit("MISSING_EVENT_TIME"),
        ).otherwise(null_string),
        when(
            col("event_time_raw").isNotNull() & col("event_time").isNull(),
            lit("INVALID_EVENT_TIME"),
        ).otherwise(null_string),
        when(
            col("schema_version").isNotNull()
            & (col("schema_version") != lit(SUPPORTED_SCHEMA_VERSION)),
            lit("UNSUPPORTED_SCHEMA_VERSION"),
        ).otherwise(null_string),
        when(
            col("event_type").isNotNull()
            & (col("event_type") != lit(SUPPORTED_EVENT_TYPE)),
            lit("UNSUPPORTED_EVENT_TYPE"),
        ).otherwise(null_string),
        when(
            is_payment_v1 & col("payload_raw").isNull(),
            lit("MISSING_PAYLOAD"),
        ).otherwise(null_string),
        when(
            is_payment_v1 & (col("payment_id").isNull() | (trim(col("payment_id")) == "")),
            lit("MISSING_PAYMENT_ID"),
        ).otherwise(null_string),
        when(
            is_payment_v1 & (col("order_id").isNull() | (trim(col("order_id")) == "")),
            lit("MISSING_ORDER_ID"),
        ).otherwise(null_string),
        when(
            is_payment_v1 & (col("amount").isNull() | (col("amount") <= 0)),
            lit("INVALID_AMOUNT"),
        ).otherwise(null_string),
        when(
            is_payment_v1 & (col("currency").isNull() | (col("currency") != lit(SUPPORTED_CURRENCY))),
            lit("INVALID_CURRENCY"),
        ).otherwise(null_string),
        when(
            is_payment_v1 & (col("status").isNull() | (col("status") != lit(SUPPORTED_STATUS))),
            lit("INVALID_STATUS"),
        ).otherwise(null_string),
    )

    return (
        events_df.withColumn("validation_error_candidates", validation_error_candidates)
        .withColumn(
            "validation_errors",
            expr("filter(validation_error_candidates, error -> error is not null)"),
        )
        .withColumn("is_valid", size(col("validation_errors")) == 0)
        .drop("validation_error_candidates")
    )


def build_events_valid(validated_df: DataFrame) -> DataFrame:
    return validated_df.filter(col("is_valid")).select(
        col("event_id"),
        col("event_type"),
        col("schema_version"),
        col("event_time"),
        col("source"),
        col("correlation_id"),
        col("producer_id"),
        col("payload_raw").alias("payload_json"),
        col("kafka_topic"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("kafka_timestamp"),
        col("kafka_key"),
        col("ingested_at").alias("bronze_ingested_at"),
        col("silver_processed_at"),
        col("silver_processing_date").alias("processing_date"),
    )


def build_events_quarantine(validated_df: DataFrame) -> DataFrame:
    return validated_df.filter(~col("is_valid")).select(
        col("kafka_topic"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("kafka_timestamp"),
        col("kafka_key"),
        col("raw_value"),
        length(col("raw_value")).alias("raw_size_bytes"),
        col("validation_errors"),
        col("ingested_at").alias("bronze_ingested_at"),
        col("silver_processed_at").alias("quarantined_at"),
        col("silver_processing_date").alias("processing_date"),
    )


def build_payment_authorized(validated_df: DataFrame) -> DataFrame:
    return (
        validated_df.filter(
            (col("is_valid"))
            & (col("event_type") == lit(SUPPORTED_EVENT_TYPE))
            & (col("schema_version") == lit(SUPPORTED_SCHEMA_VERSION))
        )
        .select(
            col("event_id"),
            col("event_time"),
            col("source"),
            col("correlation_id"),
            col("producer_id"),
            col("payment_id"),
            col("order_id"),
            col("amount"),
            col("currency"),
            col("status"),
            col("kafka_topic"),
            col("kafka_partition"),
            col("kafka_offset"),
            col("kafka_timestamp"),
            col("kafka_key"),
            col("ingested_at").alias("bronze_ingested_at"),
            col("silver_processed_at"),
            col("silver_processing_date").alias("processing_date"),
        )
    )


def write_delta(df: DataFrame, path: str) -> None:
    (
        df.write.format("delta")
        .mode(SILVER_WRITE_MODE)
        .option("overwriteSchema", "true")
        .save(path)
    )


def run_silver_validation(spark: SparkSession) -> None:
    bronze_df = read_bronze_accepted(spark)

    validated_df = add_validation_errors(
        extract_event_fields(bronze_df),
    )

    events_valid_df = build_events_valid(validated_df)
    events_quarantine_df = build_events_quarantine(validated_df)
    payment_authorized_df = build_payment_authorized(validated_df)

    events_valid_path = f"{SILVER_BASE_PATH}/events_valid"
    events_quarantine_path = f"{SILVER_BASE_PATH}/events_quarantine"
    payment_authorized_path = f"{SILVER_BASE_PATH}/payment_authorized"

    write_delta(events_valid_df, events_valid_path)
    write_delta(events_quarantine_df, events_quarantine_path)
    write_delta(payment_authorized_df, payment_authorized_path)

    print("Silver validation finished.")
    print(f"Read Bronze accepted from: {BRONZE_ACCEPTED_PATH}")
    print(f"Wrote valid events to: {events_valid_path}")
    print(f"Wrote quarantined events to: {events_quarantine_path}")
    print(f"Wrote payment_authorized events to: {payment_authorized_path}")


def main() -> None:
    spark = (
        SparkSession.builder.appName("relp-silver-validation")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    run_silver_validation(spark)


if __name__ == "__main__":
    main()