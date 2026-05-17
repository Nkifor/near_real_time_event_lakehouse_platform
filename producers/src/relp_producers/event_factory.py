from datetime import UTC, datetime
from typing import Any
from uuid import uuid4


class EventFactory:
    def __init__(self, producer_id: str, source: str) -> None:
        self.producer_id = producer_id
        self.source = source

    def create_envelope(
        self,
        event_type: str,
        schema_version: str,
        correlation_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        event_id = f"evt_{uuid4().hex}"
        event_time = datetime.now(UTC).isoformat()

        return {
            "event_id": event_id,
            "event_type": event_type,
            "schema_version": schema_version,
            "event_time": event_time,
            "source": self.source,
            "correlation_id": correlation_id,
            "producer_id": self.producer_id,
            "payload": payload,
        }