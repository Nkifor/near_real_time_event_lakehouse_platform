package timestamp

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.streams.processor.TimestampExtractor
import java.time.Instant
import java.time.OffsetDateTime

class EventTimeTimestampExtractor : TimestampExtractor {
    private val objectMapper = ObjectMapper()

    override fun extract(
        record: ConsumerRecord<Any, Any>,
        partitionTime: Long,
    ): Long {
        val fallbackTimestamp = when {
            record.timestamp() >= 0 -> record.timestamp()
            partitionTime >= 0 -> partitionTime
            else -> Instant.now().toEpochMilli()
        }

        val rawValue = record.value() as? String ?: return fallbackTimestamp

        return try {
            val root = objectMapper.readTree(rawValue)
            val eventTime = root.get("event_time")

            if (eventTime != null && eventTime.isTextual && eventTime.asText().isNotBlank()) {
                OffsetDateTime.parse(eventTime.asText()).toInstant().toEpochMilli()
            } else {
                fallbackTimestamp
            }
        } catch (exception: Exception) {
            fallbackTimestamp
        }
    }
}