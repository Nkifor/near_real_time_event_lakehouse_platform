from pathlib import Path

import yaml
from pydantic import BaseModel, Field, model_validator


class KafkaConfig(BaseModel):
    bootstrap_servers: str
    raw_topic: str


class ProducerConfig(BaseModel):
    producer_id: str
    source: str
    events_per_second: int = Field(gt=0)
    duration_seconds: int = Field(gt=0)


class EventGenerationConfig(BaseModel):
    default_event_type: str
    default_schema_version: str

class ErrorInjectionConfig(BaseModel):
    enabled: bool = False

    invalid_json_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    missing_event_id_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    missing_event_time_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    wrong_amount_type_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    unsupported_schema_version_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    duplicate_event_id_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    late_event_rate: float = Field(default=0.0, ge=0.0, le=1.0)

    late_event_max_delay_seconds: int = Field(default=1800, gt=0)

    @model_validator(mode="after")
    def validate_total_error_rate(self) -> "ErrorInjectionConfig":
        total_rate = (
            self.invalid_json_rate
            + self.missing_event_id_rate
            + self.missing_event_time_rate
            + self.wrong_amount_type_rate
            + self.unsupported_schema_version_rate
            + self.duplicate_event_id_rate
            + self.late_event_rate
        )

        if total_rate > 1.0:
            raise ValueError(f"Total error injection rate cannot exceed 1.0, got {total_rate}")

        return self


class AppConfig(BaseModel):
    kafka: KafkaConfig
    producer: ProducerConfig
    event_generation: EventGenerationConfig
    error_injection: ErrorInjectionConfig = ErrorInjectionConfig()


def load_config(path: str | Path) -> AppConfig:
    config_path = Path(path)

    if not config_path.exists():
        raise FileNotFoundError(f"Config file does not exist: {config_path}")

    with config_path.open("r", encoding="utf-8") as file:
        raw_config = yaml.safe_load(file)

    return AppConfig.model_validate(raw_config)