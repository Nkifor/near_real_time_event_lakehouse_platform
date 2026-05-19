package topology

import config.AppConfig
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

        val rawEvents = builder.stream(
            config.inputTopic,
            Consumed.with(stringSerde, stringSerde),
        )

        val acceptedEvents = rawEvents.filter { _, value ->
            validator.validate(value).isValid
        }

        val suspiciousEvents = rawEvents.filter { _, value ->
            !validator.validate(value).isValid
        }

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