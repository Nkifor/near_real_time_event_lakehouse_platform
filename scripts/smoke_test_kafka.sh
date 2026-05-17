set -euo pipefail

TOPIC="events.raw"
BOOTSTRAP_SERVER="localhost:19092"

MESSAGE='{"event_id":"evt_smoke_001","event_type":"payment_authorized","schema_version":"1.0","event_time":"2026-05-17T12:00:00Z","source":"payment_service","correlation_id":"ord_smoke_001","producer_id":"manual-smoke-test","payload":{"payment_id":"pay_smoke_001","order_id":"ord_smoke_001","amount":149.99,"currency":"PLN","status":"authorized"}}'

echo "Sending smoke test message to ${TOPIC}"

echo "${MESSAGE}" | podman exec -i relp-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --topic "${TOPIC}"

echo "Message sent."
echo
echo "Read it with:"
echo "podman exec -it relp-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server ${BOOTSTRAP_SERVER} --topic ${TOPIC} --from-beginning --max-messages 1"