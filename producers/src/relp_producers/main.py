import argparse
import time

from relp_producers.config import load_config
from relp_producers.event_factory import EventFactory
from relp_producers.kafka_producer import KafkaProducerClient
from relp_producers.services.payment_service import PaymentServiceSimulator


from collections.abc import Sequence


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Near-Real-Time Event Lakehouse Python producer")
    parser.add_argument(
        "--config",
        default="configs/dev.yaml",
        help="Path to YAML config file",
    )
    return parser.parse_args(argv)


def delivery_report(error, message) -> None:
    if error is not None:
        print(f"Delivery failed: {error}")
        return

    print(
        "Delivered event "
        f"topic={message.topic()} "
        f"partition={message.partition()} "
        f"offset={message.offset()}"
    )


def main() -> None:
    args = parse_args()
    config = load_config(args.config)

    event_factory = EventFactory(
        producer_id=config.producer.producer_id,
        source=config.producer.source,
    )

    payment_service = PaymentServiceSimulator()
    kafka_producer = KafkaProducerClient(
        bootstrap_servers=config.kafka.bootstrap_servers,
    )

    total_events = config.producer.events_per_second * config.producer.duration_seconds
    sleep_seconds = 1 / config.producer.events_per_second

    print(
        f"Starting producer: events={total_events}, "
        f"topic={config.kafka.raw_topic}, "
        f"bootstrap_servers={config.kafka.bootstrap_servers}"
    )

    for _ in range(total_events):
        correlation_id, payload = payment_service.create_payment_authorized_payload()

        event = event_factory.create_envelope(
            event_type=config.event_generation.default_event_type,
            schema_version=config.event_generation.default_schema_version,
            correlation_id=correlation_id,
            payload=payload,
        )

        kafka_producer.send_json(
            topic=config.kafka.raw_topic,
            key=event["event_id"],
            value=event,
            on_delivery=delivery_report,
        )

        time.sleep(sleep_seconds)

    kafka_producer.flush()
    print("Producer finished.")


if __name__ == "__main__":
    main()