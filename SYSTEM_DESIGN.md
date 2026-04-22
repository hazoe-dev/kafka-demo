# Kafka Order Demo — System Design

## Overview

A Spring Boot application demonstrating asynchronous order processing using Apache Kafka.
A REST client submits an order; the producer publishes it to a Kafka topic; the consumer picks it up and processes it independently.

---

## Use Case Diagram

```mermaid
graph TD
    Customer([Customer])
    Admin([Admin])

    UC1[Create Order]
    UC2[View Order Status]
    UC3[Process Order]
    UC4[Confirm Order]
    UC5[Monitor Topic]

    Customer --> UC1
    Customer --> UC2
    Admin --> UC5

    UC1 --> UC3
    UC3 --> UC4

    style Customer fill:#dae8fc,stroke:#6c8ebf
    style Admin fill:#d5e8d4,stroke:#82b366
```

---

## Class Diagram

```mermaid
classDiagram
    direction TB

    class Order {
        -String orderId
        -String customerId
        -String product
        -int quantity
        -BigDecimal totalPrice
        -OrderStatus status
        -LocalDateTime createdAt
        +Order()
        +Order(orderId, customerId, product, quantity, totalPrice)
        +getOrderId() String
        +getCustomerId() String
        +getProduct() String
        +getQuantity() int
        +getTotalPrice() BigDecimal
        +getStatus() OrderStatus
        +setStatus(OrderStatus) void
    }

    class OrderStatus {
        <<enumeration>>
        PENDING
        CONFIRMED
        PROCESSING
        SHIPPED
        CANCELLED
    }

    class CreateOrderRequest {
        <<record>>
        +String customerId
        +String product
        +int quantity
        +BigDecimal unitPrice
    }

    class OrderController {
        -OrderProducer orderProducer
        +createOrder(CreateOrderRequest) ResponseEntity
    }

    class OrderProducer {
        -KafkaTemplate kafkaTemplate
        -String ordersTopic
        +sendOrder(Order) void
    }

    class OrderConsumer {
        +consumeOrder(Order, int partition, long offset) void
        -processOrder(Order) void
    }

    class KafkaConfig {
        -String ordersTopic
        +ordersTopic() NewTopic
    }

    Order --> OrderStatus : has
    OrderController --> OrderProducer : uses
    OrderController ..> CreateOrderRequest : receives
    OrderController ..> Order : creates
    OrderProducer ..> Order : publishes
    OrderConsumer ..> Order : consumes
    OrderConsumer ..> OrderStatus : updates
```

---

## Component Diagram

```mermaid
graph LR
    subgraph Client
        HTTP["REST Client<br/>curl / Postman"]
    end

    subgraph Spring Boot App
        subgraph REST Layer
            CTRL["OrderController<br/>POST /api/orders"]
        end

        subgraph Messaging Layer
            PROD["OrderProducer<br/>KafkaTemplate"]
            CONS["OrderConsumer<br/>@KafkaListener"]
        end

        subgraph Config
            CFG["KafkaConfig<br/>NewTopic Bean"]
        end
    end

    subgraph Apache Kafka
        TOPIC["Topic: orders<br/>3 partitions"]
    end

    HTTP -->|HTTP POST JSON| CTRL
    CTRL -->|Order object| PROD
    PROD -->|publish, key=orderId| TOPIC
    TOPIC -->|poll| CONS
    CFG -.->|creates topic| TOPIC

    style Client fill:#fff2cc,stroke:#d6b656
    style TOPIC fill:#f8cecc,stroke:#b85450
```

---

## Sequence Diagram — Create Order Flow

```mermaid
sequenceDiagram
    actor Client
    participant Controller as OrderController
    participant Producer as OrderProducer
    participant Kafka as Kafka Topic (orders)
    participant Consumer as OrderConsumer

    Client->>Controller: POST /api/orders {customerId, product, quantity, unitPrice}
    Controller->>Controller: generate orderId (UUID), build Order(status=PENDING)
    Controller->>Producer: sendOrder(order)
    Producer->>Kafka: send(topic, orderId, order)
    Kafka-->>Producer: ack (partition, offset)
    Producer-->>Controller: CompletableFuture resolved
    Controller-->>Client: 202 Accepted {orderId, message}

    Note over Kafka,Consumer: Asynchronous — happens independently

    Kafka->>Consumer: poll record
    Consumer->>Consumer: log received order
    Consumer->>Consumer: processOrder(), set status = CONFIRMED
    Consumer->>Consumer: log order confirmed
```

---

## Data Flow

```mermaid
flowchart LR
    A[HTTP Request<br/>JSON body] --> B[CreateOrderRequest<br/>record]
    B --> C[Order<br/>status=PENDING]
    C --> D[Kafka Message<br/>key: orderId<br/>value: Order JSON]
    D --> E[Kafka Topic: orders<br/>3 partitions]
    E --> F[Order consumed\nstatus=CONFIRMED]
```

---

## Project Structure

```
kafka-demo/
├── docker-compose.yml              # Kafka broker (KRaft, no Zookeeper)
├── pom.xml
└── src/main/
    ├── java/dev/hazoe/kafkademo/
    │   ├── KafkaDemoApplication.java
    │   ├── config/
    │   │   └── KafkaConfig.java    # declares "orders" topic (3 partitions)
    │   ├── controller/
    │   │   └── OrderController.java
    │   ├── model/
    │   │   ├── Order.java
    │   │   └── OrderStatus.java
    │   ├── producer/
    │   │   └── OrderProducer.java
    │   └── consumer/
    │       └── OrderConsumer.java
    └── resources/
        └── application.yml
```

---

## Key Design Decisions

| Decision | Choice | Reason |
|---|---|---|
| Messaging | Apache Kafka | Durable, partitioned, replayable |
| Serialization | JSON (Jackson) | Human-readable, schema-flexible |
| Topic partitions | 3 | Allows up to 3 parallel consumers |
| Message key | `orderId` | Same order always goes to same partition (ordering guarantee) |
| Producer ack | Async (`CompletableFuture`) | Non-blocking — REST responds immediately |
| Kafka mode | KRaft (no Zookeeper) | Simpler local setup with Docker |
