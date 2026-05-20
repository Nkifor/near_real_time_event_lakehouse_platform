package metrics

import com.fasterxml.jackson.databind.ObjectMapper
import model.MetricDimension

class MetricDimensionExtractor {
    private val objectMapper = ObjectMapper()

    fun extract(rawValue: String?): MetricDimension? {
        if (rawValue == null) {
            return null
        }

        val root = try {
            objectMapper.readTree(rawValue)
        } catch (exception: Exception) {
            return null
        }

        val eventType = root.get("event_type")
            ?.takeIf { it.isTextual }
            ?.asText()
            ?.takeIf { it.isNotBlank() }
            ?: return null

        val source = root.get("source")
            ?.takeIf { it.isTextual }
            ?.asText()
            ?.takeIf { it.isNotBlank() }
            ?: "unknown_source"

        return MetricDimension(
            source = source,
            eventType = eventType,
        )
    }
}