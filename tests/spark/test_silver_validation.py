import json
from typing import Any

import pytest
from pyspark.sql import SparkSession

from relp_spark.silver_validation import (
    add_validation_errors,
    build_events_quarantine,
    build_events_valid,
    build_payment_authorized,
    extract_event_fields,
)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-silver-validation")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    yield session

    session.stop()


def build_event(
    *,
    event_id: str = "evt_test_1",
    event_type: str = "payment_authorized",
    schema_version: str = "1.0",
    event_time: str = "2026-05-22T21:24:01.000+00:00",
    source: str = "payment_service",
    correlation_id: str = "ord_test_1",
    producer_id: str = "producer-dev-01",
    payload: dict[str, Any] | None = None,
) -> str:
    if payload is None:
        payload = {
            "payment_id": "pay_test_1",
            "order_id": "ord_test_1",
            "amount": 100.50,
            "currency": "PLN",
            "status": "authorized",
        }

    return json.dumps(
        {
            "event_id": event_id,
            "event_type": event_type,
            "schema_version": schema_version,
            "event_time": event_time,
            "source": source,
            "correlation_id": correlation_id,
            "producer_id": producer_id,
            "payload": payload,
        }
    )


def build_bronze_record(
    *,
    raw_value: str,
    kafka_partition: int = 0,
    kafka_offset: int = 0,
) -> dict[str, Any]:
    return {
        "kafka_topic": "events.accepted",
        "kafka_partition": kafka_partition,
        "kafka_offset": kafka_offset,
        "kafka_timestamp": "2026-05-22T21:24:02.000+00:00",
        "kafka_timestamp_type": 0,
        "kafka_key": "evt_test_1",
        "raw_value": raw_value,
        "raw_size_bytes": len(raw_value.encode("utf-8")),
        "configured_source_topic": "events.accepted",
        "ingested_at": "2026-05-22T21:24:03.000+00:00",
        "processing_date": "2026-05-22",
    }


def validate_raw_values(spark: SparkSession, raw_values: list[str]):
    records = [
        build_bronze_record(
            raw_value=raw_value,
            kafka_partition=index % 2,
            kafka_offset=index,
        )
        for index, raw_value in enumerate(raw_values)
    ]

    bronze_df = spark.createDataFrame(records)

    return add_validation_errors(
        extract_event_fields(bronze_df),
    )


@pytest.mark.spark
def test_valid_payment_authorized_has_no_validation_errors(spark: SparkSession) -> None:
    validated_df = validate_raw_values(
        spark,
        [
            build_event(),
        ],
    )

    row = validated_df.select("is_valid", "validation_errors").collect()[0]

    assert row["is_valid"] is True
    assert row["validation_errors"] == []


@pytest.mark.spark
def test_unsupported_schema_version_is_quarantined(spark: SparkSession) -> None:
    validated_df = validate_raw_values(
        spark,
        [
            build_event(schema_version="999.0"),
        ],
    )

    row = validated_df.select("is_valid", "validation_errors").collect()[0]

    assert row["is_valid"] is False
    assert row["validation_errors"] == ["UNSUPPORTED_SCHEMA_VERSION"]


@pytest.mark.spark
def test_amount_object_is_invalid_amount(spark: SparkSession) -> None:
    invalid_payload = {
        "payment_id": "pay_test_1",
        "order_id": "ord_test_1",
        "amount": {"invalid": "amount_should_not_be_object"},
        "currency": "PLN",
        "status": "authorized",
    }

    validated_df = validate_raw_values(
        spark,
        [
            build_event(payload=invalid_payload),
        ],
    )

    row = validated_df.select("is_valid", "validation_errors").collect()[0]

    assert row["is_valid"] is False
    assert row["validation_errors"] == ["INVALID_AMOUNT"]


@pytest.mark.spark
def test_missing_payment_id_is_validation_error(spark: SparkSession) -> None:
    invalid_payload = {
        "order_id": "ord_test_1",
        "amount": 100.50,
        "currency": "PLN",
        "status": "authorized",
    }

    validated_df = validate_raw_values(
        spark,
        [
            build_event(payload=invalid_payload),
        ],
    )

    row = validated_df.select("is_valid", "validation_errors").collect()[0]

    assert row["is_valid"] is False
    assert row["validation_errors"] == ["MISSING_PAYMENT_ID"]


@pytest.mark.spark
def test_unsupported_event_type_is_validation_error(spark: SparkSession) -> None:
    validated_df = validate_raw_values(
        spark,
        [
            build_event(event_type="refund_created"),
        ],
    )

    row = validated_df.select("is_valid", "validation_errors").collect()[0]

    assert row["is_valid"] is False
    assert row["validation_errors"] == ["UNSUPPORTED_EVENT_TYPE"]


@pytest.mark.spark
def test_output_builders_split_valid_quarantine_and_payment_table(
    spark: SparkSession,
) -> None:
    valid_event = build_event(event_id="evt_valid")
    unsupported_schema_event = build_event(
        event_id="evt_bad_schema",
        schema_version="999.0",
    )
    invalid_amount_event = build_event(
        event_id="evt_bad_amount",
        payload={
            "payment_id": "pay_test_2",
            "order_id": "ord_test_2",
            "amount": {"invalid": "amount_should_not_be_object"},
            "currency": "PLN",
            "status": "authorized",
        },
    )

    validated_df = validate_raw_values(
        spark,
        [
            valid_event,
            unsupported_schema_event,
            invalid_amount_event,
        ],
    )

    events_valid_df = build_events_valid(validated_df)
    events_quarantine_df = build_events_quarantine(validated_df)
    payment_authorized_df = build_payment_authorized(validated_df)

    assert events_valid_df.count() == 1
    assert events_quarantine_df.count() == 2
    assert payment_authorized_df.count() == 1

    valid_row = events_valid_df.select("event_id", "schema_version").collect()[0]
    assert valid_row["event_id"] == "evt_valid"
    assert valid_row["schema_version"] == "1.0"

    quarantine_errors = [
        row["validation_errors"]
        for row in events_quarantine_df.select("validation_errors").collect()
    ]

    assert ["UNSUPPORTED_SCHEMA_VERSION"] in quarantine_errors
    assert ["INVALID_AMOUNT"] in quarantine_errors


@pytest.mark.spark
def test_invalid_json_is_validation_error(spark: SparkSession) -> None:
    validated_df = validate_raw_values(
        spark,
        [
            '{"event_id": "broken_json", "event_type": ',
        ],
    )

    row = validated_df.select("is_valid", "validation_errors").collect()[0]

    assert row["is_valid"] is False
    assert "INVALID_JSON" in row["validation_errors"]