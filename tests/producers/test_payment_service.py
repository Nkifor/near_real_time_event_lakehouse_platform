from relp_producers.services.payment_service import PaymentServiceSimulator


def test_payment_service_creates_payment_authorized_payload() -> None:
    service = PaymentServiceSimulator()

    correlation_id, payload = service.create_payment_authorized_payload()

    assert correlation_id.startswith("ord_")
    assert payload["payment_id"].startswith("pay_")
    assert payload["order_id"] == correlation_id
    assert payload["currency"] == "PLN"
    assert payload["status"] == "authorized"
    assert isinstance(payload["amount"], float)