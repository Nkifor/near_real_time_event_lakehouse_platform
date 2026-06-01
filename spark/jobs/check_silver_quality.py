from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, size, trim


BRONZE_ACCEPTED_PATH = os.getenv(
    "BRONZE_ACCEPTED_PATH",
    "/data/bronze/events_accepted",
)

SILVER_BASE_PATH = os.getenv(
    "SILVER_BASE_PATH",
    "/data/silver",
)

EVENTS_VALID_PATH = f"{SILVER_BASE_PATH}/events_valid"
EVENTS_QUARANTINE_PATH = f"{SILVER_BASE_PATH}/events_quarantine"
PAYMENT_AUTHORIZED_PATH = f"{SILVER_BASE_PATH}/payment_authorized"
EVENTS_DEDUPLICATED_PATH = f"{SILVER_BASE_PATH}/events_deduplicated"
PAYMENT_AUTHORIZED_DEDUPLICATED_PATH = (
    f"{SILVER_BASE_PATH}/payment_authorized_deduplicated"
)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def count_rows(df: DataFrame) -> int:
    return df.count()


def assert_equal(actual: int, expected: int, message: str) -> None:
    if actual != expected:
        raise AssertionError(f"{message}: actual={actual}, expected={expected}")


def assert_zero(actual: int, message: str) -> None:
    if actual != 0:
        raise AssertionError(f"{message}: actual={actual}, expected=0")


def check_split_counts(
    bronze_df: DataFrame,
    valid_df: DataFrame,
    quarantine_df: DataFrame,
) -> None:
    bronze_count = count_rows(bronze_df)
    valid_count = count_rows(valid_df)
    quarantine_count = count_rows(quarantine_df)

    print(f"bronze_events_accepted = {bronze_count}")
    print(f"silver_events_valid = {valid_count}")
    print(f"silver_events_quarantine = {quarantine_count}")
    print(f"valid + quarantine = {valid_count + quarantine_count}")

    assert_equal(
        actual=valid_count + quarantine_count,
        expected=bronze_count,
        message="Silver split does not match Bronze accepted count",
    )


def check_payment_count(
    valid_df: DataFrame,
    payment_df: DataFrame,
) -> None:
    valid_count = count_rows(valid_df)
    payment_count = count_rows(payment_df)

    print(f"silver_payment_authorized = {payment_count}")

    if payment_count > valid_count:
        raise AssertionError(
            "payment_authorized count cannot be greater than events_valid count: "
            f"payment_authorized={payment_count}, events_valid={valid_count}"
        )


def check_quarantine_has_errors(quarantine_df: DataFrame) -> None:
    quarantined_without_errors = quarantine_df.filter(
        col("validation_errors").isNull() | (size(col("validation_errors")) == 0)
    ).count()

    print(f"quarantined_without_errors = {quarantined_without_errors}")

    assert_zero(
        actual=quarantined_without_errors,
        message="Quarantined records without validation errors found",
    )


def check_valid_event_ids(valid_df: DataFrame) -> None:
    valid_without_event_id = valid_df.filter(
        col("event_id").isNull() | (trim(col("event_id")) == "")
    ).count()

    print(f"valid_without_event_id = {valid_without_event_id}")

    assert_zero(
        actual=valid_without_event_id,
        message="Valid records without event_id found",
    )


def check_payment_authorized_business_fields(payment_df: DataFrame) -> None:
    invalid_payment_rows = payment_df.filter(
        col("payment_id").isNull()
        | (trim(col("payment_id")) == "")
        | col("order_id").isNull()
        | (trim(col("order_id")) == "")
        | col("amount").isNull()
        | (col("amount") <= 0)
        | col("currency").isNull()
        | (col("currency") != "PLN")
        | col("status").isNull()
        | (col("status") != "authorized")
    ).count()

    print(f"invalid_payment_authorized_rows = {invalid_payment_rows}")

    assert_zero(
        actual=invalid_payment_rows,
        message="Invalid rows found in payment_authorized Silver table",
    )


def check_no_duplicate_kafka_identity(
    valid_df: DataFrame,
    quarantine_df: DataFrame,
) -> None:
    valid_identity_df = valid_df.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
    )

    quarantine_identity_df = quarantine_df.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
    )

    duplicate_identity_count = (
        valid_identity_df.unionByName(quarantine_identity_df)
        .groupBy(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
        )
        .agg(count("*").alias("record_count"))
        .filter(col("record_count") > 1)
        .count()
    )

    print(f"duplicate_kafka_identity_count = {duplicate_identity_count}")

    assert_zero(
        actual=duplicate_identity_count,
        message="Duplicate Kafka identity found across Silver outputs",
    )


def show_quarantine_error_distribution(quarantine_df: DataFrame) -> None:
    print("Quarantine error distribution:")

    if quarantine_df.count() == 0:
        print("No quarantined records.")
        return

    (
        quarantine_df.selectExpr("explode(validation_errors) as validation_error")
        .groupBy("validation_error")
        .count()
        .orderBy(col("count").desc())
        .show(truncate=False)
    )


def run_quality_checks(spark: SparkSession) -> None:
    bronze_df = read_delta(spark, BRONZE_ACCEPTED_PATH)
    valid_df = read_delta(spark, EVENTS_VALID_PATH)
    quarantine_df = read_delta(spark, EVENTS_QUARANTINE_PATH)
    payment_df = read_delta(spark, PAYMENT_AUTHORIZED_PATH)
    events_deduplicated_df = read_delta(spark, EVENTS_DEDUPLICATED_PATH)
    payment_deduplicated_df = read_delta(
        spark,    
        PAYMENT_AUTHORIZED_DEDUPLICATED_PATH,
    )

    check_split_counts(
        bronze_df=bronze_df,
        valid_df=valid_df,
        quarantine_df=quarantine_df,
    )
    check_payment_count(
        valid_df=valid_df,
        payment_df=payment_df,
    )
    check_quarantine_has_errors(quarantine_df)
    check_valid_event_ids(valid_df)
    check_payment_authorized_business_fields(payment_df)
    check_no_duplicate_kafka_identity(
        valid_df=valid_df,
        quarantine_df=quarantine_df,
    )
    check_deduplicated_counts(
        valid_df=valid_df,
        events_deduplicated_df=events_deduplicated_df,
        payment_df=payment_df,
        payment_deduplicated_df=payment_deduplicated_df,
    )

    check_no_duplicate_event_ids(
        events_deduplicated_df,
        table_name="events_deduplicated",
    )

    check_no_duplicate_event_ids(
        payment_deduplicated_df,
        table_name="payment_authorized_deduplicated",
    )
    show_quarantine_error_distribution(quarantine_df)

    print("OK: all Silver quality checks passed.")

def check_deduplicated_counts(
    valid_df: DataFrame,
    events_deduplicated_df: DataFrame,
    payment_df: DataFrame,
    payment_deduplicated_df: DataFrame,
) -> None:
    valid_count = count_rows(valid_df)
    events_deduplicated_count = count_rows(events_deduplicated_df)
    payment_count = count_rows(payment_df)
    payment_deduplicated_count = count_rows(payment_deduplicated_df)

    print(f"silver_events_deduplicated = {events_deduplicated_count}")
    print(
        "silver_payment_authorized_deduplicated = "
        f"{payment_deduplicated_count}"
    )

    if events_deduplicated_count > valid_count:
        raise AssertionError(
            "events_deduplicated count cannot be greater than events_valid count: "
            f"events_deduplicated={events_deduplicated_count}, "
            f"events_valid={valid_count}"
        )

    if payment_deduplicated_count > payment_count:
        raise AssertionError(
            "payment_authorized_deduplicated count cannot be greater than "
            "payment_authorized count: "
            f"payment_authorized_deduplicated={payment_deduplicated_count}, "
            f"payment_authorized={payment_count}"
        )

def check_no_duplicate_event_ids(
    df: DataFrame,
    *,
    table_name: str,
) -> None:
    duplicate_event_id_count = (
        df.groupBy("event_id")
        .agg(count("*").alias("record_count"))
        .filter(col("record_count") > 1)
        .count()
    )

    print(f"{table_name}_duplicate_event_id_count = {duplicate_event_id_count}")

    assert_zero(
        actual=duplicate_event_id_count,
        message=f"Duplicate event_id found in {table_name}",
    )

def main() -> None:
    spark = (
        SparkSession.builder.appName("relp-silver-quality-check")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    run_quality_checks(spark)


if __name__ == "__main__":
    main()