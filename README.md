# Deployagram Micronaut BookOverflow demo (JUnit 5, WireMock, Kafka Avro)

A Micronaut version of BookOverflow. It suggests a book for a reader, publishes the suggestion to Kafka as an Avro message,
and returns the book. Its service test stubs ClassicBooks with WireMock, and [Deployagram](https://deployagram.com) records
the calls. There is no Deployagram HTTP Proxy in this demo.

It is the WireMock counterpart of the Micronaut and Quarkus BookOverflow demos, which route the same calls through the Proxy.

## What it does

`GET /BookOverflow/suggestion?email=...` does three things:

```
GET {classicbooks.url}/ClassicBooks/random -> a random classic book (the book's name, edition, format and authors)
publish to SuppliedSuggestionsTopic (Avro DontForgetMessage, key = email)
200 with the book as JSON
```

A request with no `email` is rejected with `400`, and nothing is published.

The ClassicBooks base URL is `classicbooks.url`, which is `http://localhost:9001` by default. The test points it at WireMock.

## What it is for

* test an HTTP service that calls another HTTP service and publishes to Kafka, with **WireMock** standing in for the other
  service;
* record each call the application makes, and the answer the double gives, with **Deployagram**, without a Proxy;
* write the tests in **JUnit 5**, with **given / when / then** steps.

## Tech

* Java 25, Micronaut 5.1.5, Gradle (checked-in wrapper)
* Micronaut Kafka, Confluent Avro serializer, Schema Registry
* Testcontainers with `confluentinc/cp-kafka:7.6.1` and `confluentinc/cp-schema-registry:7.6.1`
* JUnit 5, WireMock 2.35.1, Awaitility
* Deployagram: `deployagram-annotations-junit5` 1.2.0, `deployagram-wiremock` 1.0.0, `deployagram-call-recorder` 1.0.0 (local, unreleased), `deployagram-kafka-interceptors` 1.1.0

## Project layout

```
src/main/java/com/deployagram/demo/bookoverflow/
    Application.java                 the Micronaut application
    BookOverflowController.java      GET /BookOverflow/suggestion
    BookOverflowService.java         asks ClassicBooks, publishes, returns the book
    ClassicBooksClient.java          GET /ClassicBooks/random
    SuggestionPublisher.java         publishes to SuppliedSuggestionsTopic
    DontForgetMessages.java          builds the Avro message
    BookSuggestion.java              the book, as ClassicBooks and BookOverflow send it
src/main/resources/application.properties        the ClassicBooks URL and the Kafka settings
src/main/resources/avro/dont_forget_message.avsc the message schema
src/test/java/com/deployagram/demo/bookoverflow/
    BookOverflowServiceTest.java          the service tests, with the ClassicBooks double
    BookOverflowEndpoints.java            the ports, paths and topic the tests share
    KafkaSchemaRegistryEnvironment.java   the Kafka broker and Schema Registry, on the deployagram network
    InboundCallFilter.java                records each request to BookOverflow when it arrives
    InboundCalls.java                     the CallRecorder for the test's calls to BookOverflow
```

## Run the tests

You need Java 25, Docker running, and the Deployagram images pulled.

Java 25 is set by the `.sdkmanrc` file in this folder. Run `sdk env` here, or turn on SDKMAN's auto-env, before you build. Shells that don't load SDKMAN, such as IDE run configurations and CI, need `JAVA_HOME` set to a Java 25 JDK instead.

Create two files in this folder. Both are listed in `.gitignore`. **Never commit them.**

`.env`

```
DEPLOYAGRAM_LICENSE_KEY=<your licence key>
DEPLOYAGRAM_CLOUD_USERNAME=<your Deployagram Cloud username>
DEPLOYAGRAM_CLOUD_PASSWORD=<your Deployagram Cloud password>
DEPLOYAGRAM_CLIENT_ID=<your Deployagram client ID>
```

`.deployagram` contains your licence file (the `-----BEGIN LICENSE FILE-----` block).

Before the first run, install the call recorder locally, so Gradle can find `deployagram-call-recorder`. It is not released
yet:

```bash
cd ../../../LANGUAGES/junit/deployagram-jvm/packages/call-recorder && mvn install
```

Then, from the command line, the `set -a` line exports the variables in `.env` for the Gradle run:

```bash
sdk env
set -a; source .env; set +a
./gradlew test
```

From IntelliJ IDEA, the run configuration does not read `.env`. Add the same variables to the run configuration's
environment variables, or use the EnvFile plugin pointed at `.env`.

The `@Deployagram` annotation starts the Collector if one is not already running. It does not start an HTTP Proxy.

### What the tests check

`suggestsTheBookFromClassicBooksAndPublishesIt` has three steps:

* **given** ClassicBooks has a book to suggest, as a WireMock stub;
* **when** a suggestion is requested for `test@deployagram.com`;
* **then** BookOverflow returns the book, and the suggestion for that email is on `SuppliedSuggestionsTopic`.

`rejectsARequestWithoutAnEmailAddress` requests a suggestion with no email, and expects `400 Bad Request`.

## Deployagram instrumentation

* `@Deployagram(startEnvironment = true, startProxy = false)` starts the Collector, and no Proxy.
* `DeployagramWireMockRecorder` is attached to the ClassicBooks double. It records each request BookOverflow sends to
  ClassicBooks, and the response, under the callers `BookOverflow` and `ClassicBooks`.
* `CallRecorder` (from `deployagram-call-recorder`) records the test's own calls to BookOverflow, under the caller `AppA`.
  Nothing else sees these calls, because the test calls the application directly. `InboundCallFilter` records the request
  when it arrives, and the test records the response, from the response it received.
* `SchemaAwareProducerInterceptor` (from `deployagram-kafka-interceptors`) reports each suggestion BookOverflow publishes,
  under `BookOverflow`. The test points the interceptor at the Collector that the environment is using, and registers the
  Kafka broker and the Schema Registry with the Collector.

```
  test ──► BookOverflow (Micronaut) ──► ClassicBooks double (WireMock) ──► DeployagramWireMockRecorder
   │              │                                                                  │
   │              ▼                                                                  ▼
   │       Kafka (SuppliedSuggestionsTopic) ◄── SchemaAwareProducerInterceptor        │
   │                                                                                 │
   └── InboundCallFilter / InboundCalls ─────────────► Collector (localhost) ◄────────┘
```

## Decisions

- **No Proxy.** BookOverflow calls ClassicBooks directly, and WireMock is the ClassicBooks double. The recorder sits inside
  WireMock, so there is no Proxy to route the calls through.
- **The recorder is `CallRecorder`, from `deployagram-call-recorder`.** It writes the entries in the Proxy's format. Until it
  is released, the demo uses the copy installed locally with `mvn install`, which is why `build.gradle` lists `mavenLocal()`.
- **The inbound calls are recorded by the test.** Without a Proxy, nothing else sees the test's call to BookOverflow. The
  request is recorded by a server filter, and the response by the test, because Micronaut answers a request with no email
  before a server filter sees the response.
- **The Kafka broker is on the `deployagram` network.** The Collector reads from it, so it is registered with the Collector
  under an internal listener, as the other Java demos do.
- **The message is Avro, on the same topic as the other demos.** `SuppliedSuggestionsTopic` carries the `DontForgetMessage`
  schema, through Confluent Schema Registry, as the Quarkus and Java 8 BookOverflow demos publish it.

## History

The commits go in this order:

* **Add tests for the BookOverflow application, with JUnit 5 and WireMock.** The service tests, with no Deployagram code.
  They fail until the application exists.
* **Add the BookOverflow application, to make the service tests pass.** The controller, the service, the ClassicBooks
  client and the Kafka publisher.
* **Instrument the BookOverflow tests with Deployagram, recording WireMock without a proxy.** The annotation, the recorder,
  the inbound recording, the Kafka registration and the pipeline.

## Pipeline

`.github/workflows/prod-release.yml` runs the tests and checks the contracts through Deployagram before a Prod release.
It needs the repository secrets listed at the top of the workflow.

## [License](./LICENSE)
