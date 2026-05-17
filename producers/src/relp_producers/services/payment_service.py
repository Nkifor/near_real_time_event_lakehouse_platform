import random
from uuid import uuid4


class PaymentServiceSimulator:
    def create_payment_authorized_payload(self) -> tuple[str, dict]:
        order_id = f"ord_{uuid4().hex[:12]}"
        payment_id = f"pay_{uuid4().hex[:12]}"

        amount = round(random.uniform(10.0, 999.99), 2)

        payload = {
            "payment_id": payment_id,
            "order_id": order_id,
            "amount": amount,
            "currency": "PLN",
            "status": "authorized",
        }

        return order_id, payload