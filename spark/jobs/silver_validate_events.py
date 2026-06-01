from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession

from relp_spark.silver_validation import (
    add_validation_errors,
    build_events_quarantine,
    build_events_valid,
    build_payment_authorized,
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

SILVER_WRITE_MODE = os.getenv(
    "SILVER_WRITE_MODE",
    "overwrite",
)


def read_bronze_accepted(spark: SparkSession) -> DataFrame:
    return spark.read.format("delta").load(BRONZE_ACCEPTED_PATH)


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