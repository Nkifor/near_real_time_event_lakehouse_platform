package topology

import config.AppConfig
import formatting.SuspiciousEventFormatter
import model.PrevalidatedEvent
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Produced
import validation.EnvelopePrevalidator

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

        val rawEvents = builder.stream(
            config.inputTopic,
            Consumed.with(stringSerde, stringSerde),
        )

        val prevalidatedEvents = rawEvents.mapValues { readOnlyKey, rawValue ->
            PrevalidatedEvent(
                rawKey = readOnlyKey,
                rawValue = rawValue,
                validationResult = validator.validate(rawValue),
            )
        }

        val acceptedEvents = prevalidatedEvents
            .filter { _, event -> event.validationResult.isValid }
            .mapValues { event -> event.rawValue }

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

        return builder.build()
    }
}