from pathlib import Path

import yaml
from pydantic import BaseModel, Field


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


class AppConfig(BaseModel):
    kafka: KafkaConfig
    producer: ProducerConfig
    event_generation: EventGenerationConfig


def load_config(path: str | Path) -> AppConfig:
    config_path = Path(path)

    if not config_path.exists():
        raise FileNotFoundError(f"Config file does not exist: {config_path}")

    with config_path.open("r", encoding="utf-8") as file:
        raw_config = yaml.safe_load(file)

    return AppConfig.model_validate(raw_config)