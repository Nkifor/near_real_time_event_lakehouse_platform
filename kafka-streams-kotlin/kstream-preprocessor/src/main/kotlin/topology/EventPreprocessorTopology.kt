package topology

import config.AppConfig
import formatting.SuspiciousEventFormatter
import metrics.EventCountMetricFormatter
import metrics.MetricDimensionExtractor
import model.PrevalidatedEvent
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Grouped
import org.apache.kafka.streams.kstream.Materialized
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.TimeWindows
import org.apache.kafka.streams.state.WindowStore
import timestamp.EventTimeTimestampExtractor
import validation.EnvelopePrevalidator
import java.time.Duration

class EventPreprocessorTopology(
    private val config: AppConfig,
) {
    fun build(): Topology {
        val builder = StreamsBuilder()
        val stringSerde = Serdes.String()

        val validator = EnvelopePrevalidator(config.maxPayloadBytes)
        val suspiciousEventFormatter = SuspiciousEventFormatter(
            processedBy = config.applicationId,
        )
        val metricDimensionExtractor = MetricDimensionExtractor()
        val eventCountMetricFormatter = EventCountMetricFormatter(
            processorId = config.applicationId,
        )

        val rawEvents = builder.stream(
            config.inputTopic,
            Consumed.with(stringSerde, stringSerde)
                .withTimestampExtractor(EventTimeTimestampExtractor()),
        )

        val prevalidatedEvents = rawEvents.mapValues { readOnlyKey, rawValue ->
            PrevalidatedEvent(
                rawKey = readOnlyKey,
                rawValue = rawValue,
                validationResult = validator.validate(rawValue),
            )
        }

        val acceptedPrevalidatedEvents = prevalidatedEvents
            .filter { _, event -> event.validationResult.isValid }

        val acceptedEvents = acceptedPrevalidatedEvents
            .mapValues { event -> event.rawValue ?: "" }

        val suspiciousEvents = prevalidatedEvents
            .filter { _, event -> !event.validationResult.isValid }
            .mapValues { event -> suspiciousEventFormatter.format(event) }

        acceptedEvents.to(
            config.acceptedTopic,
            Produced.with(stringSerde, stringSerde),
        )

        suspiciousEvents.to(
            config.suspiciousTopic,
            Produced.with(stringSerde, stringSerde),
        )

        val metricInputEvents = acceptedPrevalidatedEvents
            .mapValues { event -> metricDimensionExtractor.extract(event.rawValue) }
            .filter { _, metricDimension -> metricDimension != null }
            .selectKey { _, metricDimension ->
                "${metricDimension!!.source}|${metricDimension.eventType}"
            }
            .mapValues { _ -> "1" }

        val windowedCounts = metricInputEvents
            .groupByKey(Grouped.with(stringSerde, stringSerde))
            .windowedBy(
                TimeWindows.ofSizeAndGrace(
                    Duration.ofMinutes(1),
                    Duration.ofMinutes(5),
                ),
            )
            .count(
                Materialized.`as`<String, Long, WindowStore<Bytes, ByteArray>>(
                    "event-counts-by-source-event-type-1m",
                )
                    .withKeySerde(stringSerde)
                    .withValueSerde(Serdes.Long()),
            )

        val metricEvents = windowedCounts
            .toStream()
            .map { windowedKey, count ->
                val metricKey = windowedKey.key()
                val windowStartMs = windowedKey.window().start()
                val windowEndMs = windowedKey.window().end()

                KeyValue(
                    eventCountMetricFormatter.outputKey(
                        metricKey = metricKey,
                        windowStartMs = windowStartMs,
                        windowEndMs = windowEndMs,
                    ),
                    eventCountMetricFormatter.format(
                        metricKey = metricKey,
                        windowStartMs = windowStartMs,
                        windowEndMs = windowEndMs,
                        count = count,
                    ),
                )
            }

        metricEvents.to(
            config.metricsTopic,
            Produced.with(stringSerde, stringSerde),
        )

        return builder.build()
    }
}