from __future__ import annotations

import random
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import orjson

from relp_producers.config import ErrorInjectionConfig


@dataclass(frozen=True)
class PreparedEvent:
    key: str
    value: bytes
    applied_error: str | None


class ErrorInjector:
    def __init__(self, config: ErrorInjectionConfig) -> None:
        self.config = config
        self._seen_event_ids: list[str] = []

    def prepare_event(self, event: dict[str, Any]) -> PreparedEvent:
        event_copy = deepcopy(event)

        original_event_id = str(event_copy["event_id"])
        error_type = self._choose_error_type()

        if error_type is None:
            self._remember_event_id(original_event_id)
            return self._serialize_event(event_copy, applied_error=None)

        if error_type == "invalid_json":
            self._remember_event_id(original_event_id)
            return PreparedEvent(
                key=original_event_id,
                value=b'{"event_id": "broken_json", "event_type": ',
                applied_error="invalid_json",
            )

        if error_type == "missing_event_id":
            event_copy.pop("event_id", None)
            self._remember_event_id(original_event_id)
            return self._serialize_event(
                event_copy,
                key=original_event_id,
                applied_error="missing_event_id",
            )

        if error_type == "missing_event_time":
            event_copy.pop("event_time", None)
            self._remember_event_id(original_event_id)
            return self._serialize_event(event_copy, applied_error="missing_event_time")

        if error_type == "wrong_amount_type":
            payload = event_copy.get("payload", {})
            if isinstance(payload, dict):
                payload["amount"] = {"invalid": "amount_should_not_be_object"}
            self._remember_event_id(original_event_id)
            return self._serialize_event(event_copy, applied_error="wrong_amount_type")

        if error_type == "unsupported_schema_version":
            event_copy["schema_version"] = "999.0"
            self._remember_event_id(original_event_id)
            return self._serialize_event(event_copy, applied_error="unsupported_schema_version")

        if error_type == "duplicate_event_id":
            duplicate_id = self._get_duplicate_event_id(fallback=original_event_id)
            event_copy["event_id"] = duplicate_id
            self._remember_event_id(duplicate_id)
            return self._serialize_event(
                event_copy,
                key=duplicate_id,
                applied_error="duplicate_event_id",
            )

        if error_type == "late_event":
            delay_seconds = random.randint(1, self.config.late_event_max_delay_seconds)
            late_time = datetime.now(UTC) - timedelta(seconds=delay_seconds)
            event_copy["event_time"] = late_time.isoformat()
            self._remember_event_id(original_event_id)
            return self._serialize_event(event_copy, applied_error="late_event")

        self._remember_event_id(original_event_id)
        return self._serialize_event(event_copy, applied_error=None)

    def _choose_error_type(self) -> str | None:
        if not self.config.enabled:
            return None

        random_value = random.random()
        cumulative = 0.0

        error_rates = [
            ("invalid_json", self.config.invalid_json_rate),
            ("missing_event_id", self.config.missing_event_id_rate),
            ("missing_event_time", self.config.missing_event_time_rate),
            ("wrong_amount_type", self.config.wrong_amount_type_rate),
            ("unsupported_schema_version", self.config.unsupported_schema_version_rate),
            ("duplicate_event_id", self.config.duplicate_event_id_rate),
            ("late_event", self.config.late_event_rate),
        ]

        for error_type, rate in error_rates:
            cumulative += rate
            if random_value < cumulative:
                return error_type

        return None

    def _serialize_event(
        self,
        event: dict[str, Any],
        applied_error: str | None,
        key: str | None = None,
    ) -> PreparedEvent:
        event_key = key or str(event.get("event_id", "missing_event_id"))
        return PreparedEvent(
            key=event_key,
            value=orjson.dumps(event),
            applied_error=applied_error,
        )

    def _remember_event_id(self, event_id: str) -> None:
        self._seen_event_ids.append(event_id)

        if len(self._seen_event_ids) > 10_000:
            self._seen_event_ids = self._seen_event_ids[-10_000:]

    def _get_duplicate_event_id(self, fallback: str) -> str:
        if not self._seen_event_ids:
            return fallback

        return random.choice(self._seen_event_ids)