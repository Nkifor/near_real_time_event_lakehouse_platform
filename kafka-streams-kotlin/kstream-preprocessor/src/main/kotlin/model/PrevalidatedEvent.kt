package model

data class PrevalidatedEvent(
    val rawKey: String?,
    val rawValue: String?,
    val validationResult: ValidationResult,
)