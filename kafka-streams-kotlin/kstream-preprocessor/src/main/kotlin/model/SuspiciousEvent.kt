package model

data class SuspiciousEvent(
    val validation_status: String,
    val validation_reason: String,
    val raw_key: String?,
    val raw_value: String?,
    val processed_by: String,
    val processed_at: String,
)