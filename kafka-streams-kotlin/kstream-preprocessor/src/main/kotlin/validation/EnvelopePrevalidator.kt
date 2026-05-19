package validation

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import model.ValidationResult

class EnvelopePrevalidator(
    private val maxPayloadBytes: Int,
) {
    private val objectMapper = ObjectMapper()

    fun validate(rawValue: String?): ValidationResult {
        if (rawValue == null) {
            return ValidationResult(
                isValid = false,
                reason = "NULL_VALUE",
            )
        }

        val payloadSize = rawValue.toByteArray(Charsets.UTF_8).size

        if (payloadSize > maxPayloadBytes) {
            return ValidationResult(
                isValid = false,
                reason = "PAYLOAD_TOO_LARGE",
            )
        }

        val root = try {
            objectMapper.readTree(rawValue)
        } catch (exception: Exception) {
            return ValidationResult(
                isValid = false,
                reason = "INVALID_JSON",
            )
        }

        if (!root.isObject) {
            return ValidationResult(
                isValid = false,
                reason = "JSON_ROOT_IS_NOT_OBJECT",
            )
        }

        val requiredFields = listOf(
            "event_id",
            "event_type",
            "event_time",
        )

        for (field in requiredFields) {
            val validationError = validateRequiredTextField(root, field)
            if (validationError != null) {
                return validationError
            }
        }

        return ValidationResult(isValid = true)
    }

    private fun validateRequiredTextField(root: JsonNode, fieldName: String): ValidationResult? {
        val field = root.get(fieldName)

        if (field == null || field.isNull) {
            return ValidationResult(
                isValid = false,
                reason = "MISSING_${fieldName.uppercase()}",
            )
        }

        if (!field.isTextual) {
            return ValidationResult(
                isValid = false,
                reason = "NON_TEXT_${fieldName.uppercase()}",
            )
        }

        if (field.asText().isBlank()) {
            return ValidationResult(
                isValid = false,
                reason = "BLANK_${fieldName.uppercase()}",
            )
        }

        return null
    }
}