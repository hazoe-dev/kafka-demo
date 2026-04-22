# Kafka Order Demo

A Spring Boot application demonstrating asynchronous order processing with Apache Kafka.
When a client submits an order via REST, the producer publishes it to a Kafka topic and the consumer processes it independently.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Framework | Spring Boot 4.0.5 |
| Messaging | Apache Kafka 4.1.2 (KRaft mode) |
| Language | Java 25 |
| Build | Maven |
| Local broker | Docker Compose |

---

## Project Structure

```
src/main/java/dev/hazoe/kafkademo/
├── KafkaDemoApplication.java
├── config/
│   ├── KafkaConfig.java           # Producer/Consumer factories with custom ObjectMapper
│   └── KafkaTopicProperties.java  # @ConfigurationProperties for kafka.topic.*
├── controller/
│   └── OrderController.java       # POST /api/orders
├── model/
│   ├── Order.java
│   └── OrderStatus.java
├── producer/
│   └── OrderProducer.java
└── consumer/
    └── OrderConsumer.java
```

---

## How to Run

### Prerequisites

- Docker Desktop running
- JDK 25
- Maven (or use the included `./mvnw`)

### Step 1 — Start Kafka

```bash
docker compose up -d
```

Verify it is up:

```bash
docker compose logs kafka
# Look for: Kafka Server started
```

### Step 2 — Start the Application

```bash
./mvnw spring-boot:run
```

Or build and run the jar:

```bash
./mvnw clean package -DskipTests
java -jar target/kafka-demo-0.0.1-SNAPSHOT.jar
```

App runs at `http://localhost:8080`.

### Step 3 — Create an Order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-1","product":"Laptop","quantity":2,"unitPrice":999.99}'
```

Expected response (`202 Accepted`):

```json
{
  "orderId": "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
  "message": "Order submitted for processing"
}
```

In the application console you will see both producer and consumer logs:

```
[Producer] Order sent: id=xxx, partition=1, offset=0
[Consumer] Received order: id=xxx, partition=1, offset=0
[Consumer] Processing order xxx for customer cust-1: Laptop x2
[Consumer] Order xxx confirmed. Total: $1999.98
```

### Step 4 — Stop

```bash
docker compose down
```

---

## Spring Boot 3.x vs 4.x — Breaking Changes

When migrating from Spring Boot 3 to Spring Boot 4, two Kafka-related breaking changes need attention.

### 1. Package renamed

The Kafka auto-configuration classes moved to a dedicated module (`spring-boot-kafka`).

| | Spring Boot 3.x | Spring Boot 4.x |
|---|---|---|
| Import | `org.springframework.boot.autoconfigure.kafka.KafkaProperties` | `org.springframework.boot.kafka.autoconfigure.KafkaProperties` |

Update any import that references the old package.

### 2. Method signature changed

`buildProducerProperties` and `buildConsumerProperties` no longer accept a `SslBundles` parameter.

```java
// Spring Boot 3.x
kafkaProperties.buildProducerProperties(null)
kafkaProperties.buildConsumerProperties(null)

// Spring Boot 4.x
kafkaProperties.buildProducerProperties()
kafkaProperties.buildConsumerProperties()
```

### 3. Starter artifact renamed

| | Spring Boot 3.x | Spring Boot 4.x |
|---|---|---|
| Kafka starter | `spring-boot-starter-kafka` | `spring-boot-starter-kafka` (same) |
| Test support | `spring-kafka-test` (groupId `org.springframework.kafka`) | `spring-boot-starter-kafka-test` (groupId `org.springframework.boot`) |

---

## Why `@ConfigurationProperties` instead of `@Value`

Custom properties like `kafka.topic.orders` can be bound in two ways.

### The `@Value` approach (avoid)

```java
@Value("${kafka.topic.orders}")
private String ordersTopic;
```

Problems with this:
- **No type safety** — the value is always injected as a `String`; typos in the key fail silently at startup or only at call time
- **No IDE support** — the IDE cannot autocomplete or validate the property key; it shows an "unknown property" warning
- **Scattered binding** — the same key may be duplicated across multiple classes with no single source of truth
- **Hard to refactor** — renaming a property requires a text search across all `@Value` strings

### The `@ConfigurationProperties` approach (preferred)

```java
@ConfigurationProperties(prefix = "kafka.topic")
public record KafkaTopicProperties(String orders) {}
```

Benefits:
- **Type safe** — bound to a typed record; a missing or mistyped property fails fast at startup with a clear message
- **IDE autocomplete** — Spring processes the annotation at compile time and generates metadata; the IDE resolves `kafka.topic.orders` and shows no warnings
- **Single source of truth** — all `kafka.topic.*` properties are grouped in one place
- **Easy to refactor** — rename the record field and the IDE updates all usages

To enable it, annotate the main class:

```java
@EnableConfigurationProperties(KafkaTopicProperties.class)
```

Then inject the record where needed instead of repeating `@Value`:

```java
public OrderProducer(KafkaTemplate<String, Order> kafkaTemplate, KafkaTopicProperties topicProperties) {
    this.ordersTopic = topicProperties.orders();
}
```

---

## Why `KafkaConfig` Defines Custom Factories

By default, Spring Kafka's `JsonSerializer` creates its own `ObjectMapper` that does **not** include `JavaTimeModule`. This causes the following error when the `Order` model contains `LocalDateTime`:

```
InvalidDefinitionException: Java 8 date/time type `java.time.LocalDateTime` not supported by default
```

The fix is to explicitly pass Spring Boot's auto-configured `ObjectMapper` (which already registers `JavaTimeModule`) into the serializer and deserializer:

```java
@Bean
public ProducerFactory<String, Order> producerFactory(KafkaProperties props, ObjectMapper objectMapper) {
    JsonSerializer<Order> serializer = new JsonSerializer<>(objectMapper);
    return new DefaultKafkaProducerFactory<>(props.buildProducerProperties(), new StringSerializer(), serializer);
}

@Bean
public ConsumerFactory<String, Order> consumerFactory(KafkaProperties props, ObjectMapper objectMapper) {
    JsonDeserializer<Order> deserializer = new JsonDeserializer<>(Order.class, objectMapper);
    deserializer.addTrustedPackages("dev.hazoe.kafkademo.model");
    return new DefaultKafkaConsumerFactory<>(props.buildConsumerProperties(), new StringDeserializer(), deserializer);
}
```

This replaces the serializer/deserializer config that would normally go in `application.yml`.
