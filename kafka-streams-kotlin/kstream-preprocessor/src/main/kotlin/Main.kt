import config.AppConfig
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import topology.EventPreprocessorTopology
import java.time.Duration
import java.util.Properties
import java.util.concurrent.CountDownLatch

fun main() {
    val appConfig = AppConfig.fromEnv()

    val streamsProperties = Properties().apply {
        put(StreamsConfig.APPLICATION_ID_CONFIG, appConfig.applicationId)
        put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, appConfig.bootstrapServers)
        put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String()::class.java.name)
        put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String()::class.java.name)
        put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1_000)
        put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1)
        put(StreamsConfig.consumerPrefix("auto.offset.reset"), "earliest")
    }

    val topology = EventPreprocessorTopology(appConfig).build()

    println("Starting Kafka Streams preprocessor")
    println("bootstrapServers=${appConfig.bootstrapServers}")
    println("applicationId=${appConfig.applicationId}")
    println("inputTopic=${appConfig.inputTopic}")
    println("acceptedTopic=${appConfig.acceptedTopic}")
    println("suspiciousTopic=${appConfig.suspiciousTopic}")
    println("metricsTopic=${appConfig.metricsTopic}")
    println("maxPayloadBytes=${appConfig.maxPayloadBytes}")
    println(topology.describe())

    val streams = KafkaStreams(topology, streamsProperties)
    val latch = CountDownLatch(1)

    streams.setUncaughtExceptionHandler { exception ->
        println("Uncaught Kafka Streams exception: ${exception.message}")

        StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION
    }

    Runtime.getRuntime().addShutdownHook(
        Thread {
            println("Shutting down Kafka Streams preprocessor")
            streams.close(Duration.ofSeconds(10))
            latch.countDown()
        },
    )

    streams.start()
    latch.await()
}