from relp_producers.event_factory import EventFactory


def test_event_factory_creates_required_envelope_fields() -> None:
    factory = EventFactory(
        producer_id="producer-test-01",
        source="payment_service",
    )

    event = factory.create_envelope(
        event_type="payment_authorized",
        schema_version="1.0",
        correlation_id="ord_123",
        payload={"amount": 149.99},
    )

    assert event["event_id"].startswith("evt_")
    assert event["event_type"] == "payment_authorized"
    assert event["schema_version"] == "1.0"
    assert event["source"] == "payment_service"
    assert event["producer_id"] == "producer-test-01"
    assert event["correlation_id"] == "ord_123"
    assert event["payload"] == {"amount": 149.99}
    assert "event_time" in event