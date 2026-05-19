package formatting

import com.fasterxml.jackson.databind.ObjectMapper
import model.PrevalidatedEvent
import model.SuspiciousEvent
import java.time.Instant

class SuspiciousEventFormatter(
    private val processedBy: String,
) {
    private val objectMapper = ObjectMapper()

    fun format(event: PrevalidatedEvent): String {
        val suspiciousEvent = SuspiciousEvent(
            validation_status = "SUSPICIOUS",
            validation_reason = event.validationResult.reason ?: "UNKNOWN",
            raw_key = event.rawKey,
            raw_value = event.rawValue,
            processed_by = processedBy,
            processed_at = Instant.now().toString(),
        )

        return objectMapper.writeValueAsString(suspiciousEvent)
    }
}