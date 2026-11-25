package com.deployagram.demo.bookoverflow;

import com.deployagram.living.environment.DeployagramEnvironment;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

/**
 * Starts a Kafka broker and a Schema Registry on the shared "deployagram" Docker network, and registers both with the
 * Deployagram Collector, so the Collector can read the Avro messages the producer interceptor reports.
 */
final class KafkaSchemaRegistryEnvironment {

    private static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("confluentinc/cp-kafka:7.6.1");
    private static final DockerImageName SCHEMA_REGISTRY_IMAGE = DockerImageName.parse("confluentinc/cp-schema-registry:7.6.1");
    private static final String DEPLOYAGRAM_NETWORK = "deployagram";
    private static final int KAFKA_COLLECTOR_PORT = 19092;
    private static final int SCHEMA_REGISTRY_PORT = 8081;

    private final String suffix = UUID.randomUUID().toString().substring(0, 8);
    private final String kafkaContainerName = "bookoverflow-kafka-" + suffix;
    private final String schemaRegistryContainerName = "bookoverflow-schema-registry-" + suffix;

    private ConfluentKafkaContainer kafka;
    private GenericContainer<?> schemaRegistry;

    void start() {
        kafka = new ConfluentKafkaContainer(KAFKA_IMAGE)
                .withNetworkMode(DEPLOYAGRAM_NETWORK)
                .withCreateContainerCmdModifier(command -> command.withName(kafkaContainerName))
                .withListener(kafkaContainerName + ":" + KAFKA_COLLECTOR_PORT);
        schemaRegistry = new GenericContainer<>(SCHEMA_REGISTRY_IMAGE)
                .withNetworkMode(DEPLOYAGRAM_NETWORK)
                .withCreateContainerCmdModifier(command -> command.withName(schemaRegistryContainerName))
                .withExposedPorts(SCHEMA_REGISTRY_PORT)
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:" + SCHEMA_REGISTRY_PORT)
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", kafkaBootstrapServersForCollector())
                .waitingFor(Wait.forHttp("/subjects").forStatusCode(200).withStartupTimeout(Duration.ofSeconds(30)));

        kafka.start();
        schemaRegistry.start();

        registerKafkaWithCollector();
        registerSchemaRegistryWithCollector();
    }

    void stop() {
        if (schemaRegistry != null) {
            schemaRegistry.stop();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    String bootstrapServers() {
        return kafka.getBootstrapServers();
    }

    String schemaRegistryUrl() {
        return "http://" + schemaRegistry.getHost() + ":" + schemaRegistry.getMappedPort(SCHEMA_REGISTRY_PORT);
    }

    private void registerKafkaWithCollector() {
        putToCollector("/kafka/configuration", Map.of("bootstrapServers", kafkaBootstrapServersForCollector()));
    }

    private void registerSchemaRegistryWithCollector() {
        putToCollector("/schemaRegistry/configuration", Map.of("url", schemaRegistryUrlForCollector()));
    }

    private String kafkaBootstrapServersForCollector() {
        return "PLAINTEXT://" + kafkaContainerName + ":" + KAFKA_COLLECTOR_PORT;
    }

    private String schemaRegistryUrlForCollector() {
        return "http://" + schemaRegistryContainerName + ":" + SCHEMA_REGISTRY_PORT;
    }

    /** A shared Collector configured by an earlier run answers 409, which is fine. Only a fresh one needs configuring. */
    private static void putToCollector(String path, Map<String, String> body) {
        int port = DeployagramEnvironment.getMappedPortForLoggerIfRunning()
                .orElseThrow(() -> new IllegalStateException("The Deployagram Collector is not running"));
        try {
            HttpURLConnection connection = (HttpURLConnection) new URL("http://localhost:" + port + path).openConnection();
            connection.setRequestMethod("PUT");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setDoOutput(true);
            try (OutputStream out = connection.getOutputStream()) {
                out.write(toJson(body).getBytes(StandardCharsets.UTF_8));
            }
            int status = connection.getResponseCode();
            connection.disconnect();
            if (status != 204 && status != 409) {
                throw new IllegalStateException("The Deployagram Collector refused " + path + " with HTTP " + status);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Could not register with the Deployagram Collector at " + path, e);
        }
    }

    private static String toJson(Map<String, String> body) {
        StringBuilder json = new StringBuilder("{");
        body.forEach((key, value) -> {
            if (json.length() > 1) {
                json.append(',');
            }
            json.append('"').append(key).append("\":\"").append(value).append('"');
        });
        return json.append('}').toString();
    }
}
