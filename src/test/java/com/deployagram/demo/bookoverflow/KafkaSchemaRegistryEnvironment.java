package com.deployagram.demo.bookoverflow;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.UUID;

/**
 * Starts a Kafka broker and a Schema Registry on a shared Docker network. BookOverflow publishes Avro messages to the
 * broker, and the test reads them back through the registry.
 */
final class KafkaSchemaRegistryEnvironment {

    private static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("confluentinc/cp-kafka:7.6.1");
    private static final DockerImageName SCHEMA_REGISTRY_IMAGE = DockerImageName.parse("confluentinc/cp-schema-registry:7.6.1");
    private static final int KAFKA_INTERNAL_PORT = 19092;
    private static final int SCHEMA_REGISTRY_PORT = 8081;

    private final Network network = Network.newNetwork();
    private final String kafkaAlias = "bookoverflow-kafka-" + UUID.randomUUID().toString().substring(0, 8);

    private ConfluentKafkaContainer kafka;
    private GenericContainer<?> schemaRegistry;

    void start() {
        kafka = new ConfluentKafkaContainer(KAFKA_IMAGE)
                .withNetwork(network)
                .withNetworkAliases(kafkaAlias)
                .withListener(kafkaAlias + ":" + KAFKA_INTERNAL_PORT);
        schemaRegistry = new GenericContainer<>(SCHEMA_REGISTRY_IMAGE)
                .withNetwork(network)
                .withExposedPorts(SCHEMA_REGISTRY_PORT)
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:" + SCHEMA_REGISTRY_PORT)
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://" + kafkaAlias + ":" + KAFKA_INTERNAL_PORT)
                .waitingFor(Wait.forHttp("/subjects").forStatusCode(200).withStartupTimeout(Duration.ofSeconds(30)));

        kafka.start();
        schemaRegistry.start();
    }

    void stop() {
        if (schemaRegistry != null) {
            schemaRegistry.stop();
        }
        if (kafka != null) {
            kafka.stop();
        }
        network.close();
    }

    String bootstrapServers() {
        return kafka.getBootstrapServers();
    }

    String schemaRegistryUrl() {
        return "http://" + schemaRegistry.getHost() + ":" + schemaRegistry.getMappedPort(SCHEMA_REGISTRY_PORT);
    }
}
