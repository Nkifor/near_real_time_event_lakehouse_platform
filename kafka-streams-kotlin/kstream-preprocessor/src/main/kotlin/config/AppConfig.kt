package config

data class AppConfig(
    val bootstrapServers: String,
    val applicationId: String,
    val inputTopic: String,
    val acceptedTopic: String,
    val suspiciousTopic: String,
    val metricsTopic: String,
    val maxPayloadBytes: Int,
) {
    companion object {
        fun fromEnv(): AppConfig {
            return AppConfig(
                bootstrapServers = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"),
                applicationId = env("KAFKA_STREAMS_APPLICATION_ID", "relp-kstream-preprocessor"),
                inputTopic = env("INPUT_TOPIC", "events.raw"),
                acceptedTopic = env("ACCEPTED_TOPIC", "events.accepted"),
                suspiciousTopic = env("SUSPICIOUS_TOPIC", "events.suspicious"),
                metricsTopic = env("METRICS_TOPIC", "events.kstream_metrics"),
                maxPayloadBytes = env("MAX_PAYLOAD_BYTES", "1048576").toInt(),
            )
        }

        private fun env(name: String, defaultValue: String): String {
            return System.getenv(name) ?: defaultValue
        }
    }
}