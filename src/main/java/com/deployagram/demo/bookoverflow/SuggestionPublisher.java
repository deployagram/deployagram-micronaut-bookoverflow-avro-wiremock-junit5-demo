package com.deployagram.demo.bookoverflow;

import io.micronaut.configuration.kafka.annotation.KafkaClient;
import io.micronaut.configuration.kafka.annotation.KafkaKey;
import io.micronaut.configuration.kafka.annotation.Topic;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

/** Publishes a suggestion, and returns once the broker has acknowledged it. */
@KafkaClient
interface SuggestionPublisher {

    @Topic("SuppliedSuggestionsTopic")
    RecordMetadata publish(@KafkaKey String email, GenericRecord suggestion);
}
