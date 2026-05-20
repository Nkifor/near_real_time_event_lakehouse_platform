package model

data class EventCountMetric(
    val metric_name: String,
    val source: String,
    val event_type: String,
    val window_start: String,
    val window_end: String,
    val count: Long,
    val emitted_at: String,
    val processor: String,
)