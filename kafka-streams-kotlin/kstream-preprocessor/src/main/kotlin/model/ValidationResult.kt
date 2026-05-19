package model

data class ValidationResult(
    val isValid: Boolean,
    val reason: String? = null,
)