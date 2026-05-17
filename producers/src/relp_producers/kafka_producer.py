from collections.abc import Callable
from typing import Any

import orjson
from confluent_kafka import Producer


class KafkaProducerClient:
    def __init__(self, bootstrap_servers: str) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "relp-python-producer",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 10,
                "batch.num.messages": 1000,
            }
        )

    def send_json(
        self,
        topic: str,
        key: str,
        value: dict[str, Any],
        on_delivery: Callable | None = None,
    ) -> None:
        payload = orjson.dumps(value)

        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload,
            callback=on_delivery,
        )

        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush()