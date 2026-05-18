import orjson

from relp_producers.config import ErrorInjectionConfig
from relp_producers.error_injector import ErrorInjector


def sample_event() -> dict:
    return {
        "event_id": "evt_123",
        "event_type": "payment_authorized",
        "schema_version": "1.0",
        "event_time": "2026-05-17T12:00:00+00:00",
        "source": "payment_service",
        "correlation_id": "ord_123",
        "producer_id": "producer-test-01",
        "payload": {
            "payment_id": "pay_123",
            "order_id": "ord_123",
            "amount": 149.99,
            "currency": "PLN",
            "status": "authorized",
        },
    }


def test_error_injector_returns_clean_event_when_disabled() -> None:
    injector = ErrorInjector(ErrorInjectionConfig(enabled=False))

    prepared = injector.prepare_event(sample_event())
    decoded = orjson.loads(prepared.value)

    assert prepared.key == "evt_123"
    assert prepared.applied_error is None
    assert decoded["event_id"] == "evt_123"
    assert decoded["payload"]["amount"] == 149.99


def test_error_injector_can_create_invalid_json() -> None:
    config = ErrorInjectionConfig(
        enabled=True,
        invalid_json_rate=1.0,
    )
    injector = ErrorInjector(config)

    prepared = injector.prepare_event(sample_event())

    assert prepared.key == "evt_123"
    assert prepared.applied_error == "invalid_json"

    try:
        orjson.loads(prepared.value)
        assert False, "Expected invalid JSON to fail parsing"
    except orjson.JSONDecodeError:
        pass


def test_error_injector_can_remove_event_id() -> None:
    config = ErrorInjectionConfig(
        enabled=True,
        missing_event_id_rate=1.0,
    )
    injector = ErrorInjector(config)

    prepared = injector.prepare_event(sample_event())
    decoded = orjson.loads(prepared.value)

    assert prepared.applied_error == "missing_event_id"
    assert "event_id" not in decoded


def test_error_injector_can_remove_event_time() -> None:
    config = ErrorInjectionConfig(
        enabled=True,
        missing_event_time_rate=1.0,
    )
    injector = ErrorInjector(config)

    prepared = injector.prepare_event(sample_event())
    decoded = orjson.loads(prepared.value)

    assert prepared.applied_error == "missing_event_time"
    assert "event_time" not in decoded


def test_error_injector_can_create_wrong_amount_type() -> None:
    config = ErrorInjectionConfig(
        enabled=True,
        wrong_amount_type_rate=1.0,
    )
    injector = ErrorInjector(config)

    prepared = injector.prepare_event(sample_event())
    decoded = orjson.loads(prepared.value)

    assert prepared.applied_error == "wrong_amount_type"
    assert decoded["payload"]["amount"] == {"invalid": "amount_should_not_be_object"}


def test_error_injector_can_create_unsupported_schema_version() -> None:
    config = ErrorInjectionConfig(
        enabled=True,
        unsupported_schema_version_rate=1.0,
    )
    injector = ErrorInjector(config)

    prepared = injector.prepare_event(sample_event())
    decoded = orjson.loads(prepared.value)

    assert prepared.applied_error == "unsupported_schema_version"
    assert decoded["schema_version"] == "999.0"


def test_error_injector_can_create_late_event() -> None:
    config = ErrorInjectionConfig(
        enabled=True,
        late_event_rate=1.0,
        late_event_max_delay_seconds=60,
    )
    injector = ErrorInjector(config)

    prepared = injector.prepare_event(sample_event())
    decoded = orjson.loads(prepared.value)

    assert prepared.applied_error == "late_event"
    assert decoded["event_time"] != "2026-05-17T12:00:00+00:00"


def test_error_injector_rejects_total_rate_above_one() -> None:
    try:
        ErrorInjectionConfig(
            enabled=True,
            invalid_json_rate=0.8,
            missing_event_id_rate=0.8,
        )
        assert False, "Expected config validation to fail"
    except ValueError:
        pass