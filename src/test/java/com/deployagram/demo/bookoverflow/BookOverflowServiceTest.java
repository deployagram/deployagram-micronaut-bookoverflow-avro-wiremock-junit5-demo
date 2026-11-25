package com.deployagram.demo.bookoverflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.deployagram.docs.living.logger.jdk.rest.client.DiagramLoggerClient;
import com.deployagram.living.environment.DeployagramEnvironment;
import com.deployagram.wiremock.DeployagramWireMockRecorder;
import com.github.deployagram.annotations.junit5.Deployagram;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import io.micronaut.test.support.TestPropertyProvider;
import jakarta.inject.Inject;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static com.deployagram.demo.bookoverflow.BookOverflowEndpoints.BOOK_OVERFLOW_SUGGESTION_PATH;
import static com.deployagram.demo.bookoverflow.BookOverflowEndpoints.CLASSIC_BOOKS_PORT;
import static com.deployagram.demo.bookoverflow.BookOverflowEndpoints.CLASSIC_BOOKS_RANDOM_PATH;
import static com.deployagram.demo.bookoverflow.BookOverflowEndpoints.SUGGESTIONS_TOPIC;
import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@MicronautTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Deployagram(startEnvironment = true, startProxy = false)
class BookOverflowServiceTest implements TestPropertyProvider {

    private static final String EMAIL_ADDRESS = "test@deployagram.com";

    private static final String CLASSIC_BOOK = """
            {
              "name": "Refactoring",
              "edition": "1st",
              "format": "paperback",
              "authors": [
                "Fowler Martin",
                "Beck Kent"
              ]
            }
            """;

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final KafkaSchemaRegistryEnvironment kafka = new KafkaSchemaRegistryEnvironment();
    private static WireMockServer classicBooks;

    @Inject
    @Client("/")
    HttpClient bookOverflow;

    private HttpResponse<?> response;

    @Override
    public Map<String, String> getProperties() {
        int collectorPort = DeployagramEnvironment.getMappedPortForLoggerIfRunning()
                .orElseThrow(() -> new IllegalStateException("The Deployagram Collector is not running"));
        kafka.start();
        classicBooks = new WireMockServer(options().port(CLASSIC_BOOKS_PORT));
        classicBooks.start();
        // The recorder writes each call BookOverflow makes to ClassicBooks, and the answer, to the Collector.
        classicBooks.addMockServiceRequestListener(new DeployagramWireMockRecorder(
                new DiagramLoggerClient("localhost", collectorPort), "BookOverflow", "ClassicBooks"));
        // The producer interceptor reports each suggestion to the Collector. The Collector may be on a port other than
        // the one in application.properties, so the interceptor is pointed at the one this environment is using.
        return Map.ofEntries(
                Map.entry("classicbooks.url", "http://localhost:" + CLASSIC_BOOKS_PORT),
                Map.entry("kafka.bootstrap.servers", kafka.bootstrapServers()),
                Map.entry("kafka.producers.default.schema.registry.url", kafka.schemaRegistryUrl()),
                Map.entry("kafka.producers.default.interceptor.classes", "com.deployagram.kafka.interceptors.SchemaAwareProducerInterceptor"),
                Map.entry("kafka.producers.default.logger.hostname", "localhost"),
                Map.entry("kafka.producers.default.logger.port", String.valueOf(collectorPort)),
                Map.entry("kafka.producers.default.producing.app.name.SuppliedSuggestionsTopic", "BookOverflow")
        );
    }

    @AfterAll
    static void stopClassicBooksAndKafka() {
        classicBooks.stop();
        kafka.stop();
    }

    @Test
    void suggestsTheBookFromClassicBooksAndPublishesIt() throws Exception {
        givenClassicBooksHasABookToSuggest();

        whenTheSuggestionIsRequestedForAnEmailAddress();

        thenTheBookIsReturned();
        thenTheSuggestionIsPublished();
        thenClassicBooksWasCalledOnceAndNothingElse();
    }

    @Test
    void rejectsARequestWithoutAnEmailAddress() {
        whenTheSuggestionIsRequestedWithoutAnEmailAddress();

        thenTheRequestIsRejectedAsBadRequest();
        thenClassicBooksWasNotCalled();
    }

    private void givenClassicBooksHasABookToSuggest() {
        classicBooks.stubFor(WireMock.get(urlEqualTo(CLASSIC_BOOKS_RANDOM_PATH))
                .withHeader("Accept", equalTo("application/json"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(CLASSIC_BOOK)));
    }

    private void whenTheSuggestionIsRequestedForAnEmailAddress() {
        call(BOOK_OVERFLOW_SUGGESTION_PATH + "?email=" + EMAIL_ADDRESS);
    }

    private void whenTheSuggestionIsRequestedWithoutAnEmailAddress() {
        call(BOOK_OVERFLOW_SUGGESTION_PATH);
    }

    private void thenTheBookIsReturned() throws Exception {
        assertEquals(HttpStatus.OK, response.getStatus());
        assertEquals(JSON.readTree(CLASSIC_BOOK), JSON.readTree(bodyOf(response)));
    }

    private void thenTheSuggestionIsPublished() {
        AtomicReference<GenericRecord> published = new AtomicReference<>();
        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> {
                    Optional<GenericRecord> found = suggestionFor(EMAIL_ADDRESS);
                    assertTrue(found.isPresent(), "No suggestion was published to " + SUGGESTIONS_TOPIC);
                    published.set(found.get());
                });

        GenericRecord suggestion = (GenericRecord) published.get().get("suggestion");
        assertEquals("Refactoring", suggestion.get("name").toString());
        assertEquals("1st", suggestion.get("edition").toString());
        assertEquals("paperback", suggestion.get("format").toString());
        assertEquals(List.of("Fowler Martin", "Beck Kent"),
                ((List<?>) suggestion.get("authors")).stream().map(Object::toString).toList());
    }

    /** BookOverflow calls ClassicBooks exactly once, and nothing else on the double is called. */
    private void thenClassicBooksWasCalledOnceAndNothingElse() {
        classicBooks.verify(1, WireMock.getRequestedFor(urlEqualTo(CLASSIC_BOOKS_RANDOM_PATH)));
        thenClassicBooksWasNotCalledUnexpectedly();
    }

    /** A rejected request never reaches ClassicBooks. */
    private void thenClassicBooksWasNotCalled() {
        classicBooks.verify(0, WireMock.getRequestedFor(urlEqualTo(CLASSIC_BOOKS_RANDOM_PATH)));
        thenClassicBooksWasNotCalledUnexpectedly();
    }

    /** A call that matches no stub is a mistake in the test or the application, so the test fails on it. */
    private void thenClassicBooksWasNotCalledUnexpectedly() {
        List<LoggedRequest> unmatched = classicBooks.findAllUnmatchedRequests();
        assertTrue(unmatched.isEmpty(), "ClassicBooks was called without a matching stub: " + unmatched);
    }

    private void thenTheRequestIsRejectedAsBadRequest() {
        assertEquals(HttpStatus.BAD_REQUEST, response.getStatus());
    }

    /** Reads the topic from the start, and returns the suggestion published for the email address, if there is one. */
    private Optional<GenericRecord> suggestionFor(String email) {
        try (KafkaConsumer<String, GenericRecord> consumer = new KafkaConsumer<>(consumerProperties())) {
            consumer.subscribe(List.of(SUGGESTIONS_TOPIC));
            for (ConsumerRecord<String, GenericRecord> record : consumer.poll(Duration.ofSeconds(2))) {
                if (email.equals(record.value().get("email").toString())) {
                    return Optional.of(record.value());
                }
            }
            return Optional.empty();
        }
    }

    private Properties consumerProperties() {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.bootstrapServers());
        properties.put("group.id", "bookoverflow-test-" + UUID.randomUUID());
        properties.put("auto.offset.reset", "earliest");
        properties.put("key.deserializer", StringDeserializer.class.getName());
        properties.put("value.deserializer", "io.confluent.kafka.serializers.KafkaAvroDeserializer");
        properties.put("schema.registry.url", kafka.schemaRegistryUrl());
        return properties;
    }

    private void call(String pathAndQuery) {
        try {
            response = bookOverflow.toBlocking().exchange(
                    HttpRequest.GET(pathAndQuery).accept(MediaType.APPLICATION_JSON), String.class);
        } catch (HttpClientResponseException e) {
            response = e.getResponse();
        }
        InboundCalls.recorder().recordResponse("GET", response.getStatus().getCode(),
                response.getHeaders().asMap(), response.getBody().map(Object::toString).orElse(null));
    }

    private static String bodyOf(HttpResponse<?> response) {
        return response.getBody().map(Object::toString).orElse("");
    }
}
