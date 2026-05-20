package metrics

import com.fasterxml.jackson.databind.ObjectMapper
import model.EventCountMetric
import java.time.Instant

class EventCountMetricFormatter(
    private val processorId: String,
) {
    private val objectMapper = ObjectMapper()

    fun outputKey(
        metricKey: String,
        windowStartMs: Long,
        windowEndMs: Long,
    ): String {
        return "$metricKey|$windowStartMs|$windowEndMs"
    }

    fun format(
        metricKey: String,
        windowStartMs: Long,
        windowEndMs: Long,
        count: Long,
    ): String {
        val keyParts = metricKey.split("|", limit = 2)

        val source = keyParts.getOrElse(0) { "unknown_source" }
        val eventType = keyParts.getOrElse(1) { "unknown_event_type" }

        val metric = EventCountMetric(
            metric_name = "events_count_1m",
            source = source,
            event_type = eventType,
            window_start = Instant.ofEpochMilli(windowStartMs).toString(),
            window_end = Instant.ofEpochMilli(windowEndMs).toString(),
            count = count,
            emitted_at = Instant.now().toString(),
            processor = processorId,
        )

        return objectMapper.writeValueAsString(metric)
    }
}