from relp_producers.config import load_config


def test_load_dev_config() -> None:
    config = load_config("configs/dev.yaml")

    assert config.kafka.bootstrap_servers == "localhost:9092"
    assert config.kafka.raw_topic == "events.raw"
    assert config.producer.producer_id == "producer-dev-01"
    assert config.producer.events_per_second > 0