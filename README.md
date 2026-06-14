# Spring Boot RabbitMQ Setup Guide

> Complete setup for **Publisher** and **Consumer** microservices with RabbitMQ on OpenShift.

---

## Table of Contents

- [Project Structure](#project-structure)
- [Dependencies](#dependencies)
- [Shared Constants](#shared-constants)
- [Publisher Service](#publisher-service)
  - [application.yml](#publisher-applicationyml)
  - [RabbitMQ Config](#publisher-rabbitmq-config)
  - [Publisher Service Class](#publisher-service-class)
  - [REST Controller](#rest-controller)
- [Consumer Service](#consumer-service)
  - [application.yml](#consumer-applicationyml)
  - [RabbitMQ Config](#consumer-rabbitmq-config)
  - [Consumer Service Class](#consumer-service-class)
- [Message DTO](#message-dto)
- [OpenShift Deployment](#openshift-deployment)
  - [ConfigMap](#configmap)
  - [Secret](#secret)
  - [Publisher Deployment](#publisher-deployment)
  - [Consumer Deployment + HPA](#consumer-deployment--hpa)
- [Message Flow](#message-flow)
- [Key Concepts](#key-concepts)
- [Configuration Reference](#configuration-reference)

---

## Project Structure

```
rabbitmq-demo/
├── common-lib/              # Shared DTOs & constants
├── publisher-service/       # Producer microservice
└── consumer-service/        # Consumer microservice
```

---

## Dependencies

Add to both `publisher-service` and `consumer-service` `pom.xml`:

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-amqp</artifactId>
</dependency>
<dependency>
    <groupId>com.fasterxml.jackson.core</groupId>
    <artifactId>jackson-databind</artifactId>
</dependency>
```

---

## Shared Constants

Place in `common-lib` shared across both services:

```java
public class RabbitMQConstants {
    public static final String EXCHANGE    = "order.exchange";
    public static final String DLX         = "order.exchange.dlx";
    public static final String QUEUE       = "order.queue";
    public static final String DLQ         = "order.queue.dlq";
    public static final String ROUTING_KEY = "order.routing.key";
}
```

---

## Publisher Service

### Publisher `application.yml`

```yaml
spring:
  application:
    name: publisher-service
  rabbitmq:
    host: ${RABBITMQ_HOST:localhost}
    port: ${RABBITMQ_PORT:5672}
    username: ${RABBITMQ_USER:guest}
    password: ${RABBITMQ_PASS:guest}
    virtual-host: /
    publisher-confirm-type: correlated   # enables ConfirmCallback
    publisher-returns: true              # enables ReturnsCallback
    template:
      retry:
        enabled: true
        max-attempts: 3
        initial-interval: 1000ms
        multiplier: 2.0
        max-interval: 5000ms
```

### Publisher RabbitMQ Config

```java
package kh.com.acledabank.merchantappapi.hotel_command.app.configurations.rabbitmq;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static kh.com.acledabank.events_commons.constants.RabbitMQConstants.*;

@Configuration
@Slf4j
public class PublisherRabbitConfig {

    @Bean
    public DirectExchange orderExchange() {
        return ExchangeBuilder.directExchange(EXCHANGE)
                .durable(true)
                .build();
    }

    @Bean
    public DirectExchange deadLetterExchange() {
        return ExchangeBuilder.directExchange(DLX)
                .durable(true)
                .build();
    }

    @Bean
    public Queue orderQueue() {
        return QueueBuilder.durable(QUEUE)
                .withArgument("x-dead-letter-exchange", DLX)
                .withArgument("x-dead-letter-routing-key", ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(DLQ).build();
    }

    @Bean
    public Binding orderBinding(Queue orderQueue, DirectExchange orderExchange) {
        return BindingBuilder.bind(orderQueue).to(orderExchange).with(ROUTING_KEY);
    }

    @Bean
    public Binding dlqBinding(Queue deadLetterQueue, DirectExchange deadLetterExchange) {
        return BindingBuilder.bind(deadLetterQueue).to(deadLetterExchange).with(ROUTING_KEY);
    }

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(jsonMessageConverter());
        template.setMandatory(true);

        // ✅ delivery_mode=2 (persistent) applied globally to every message
        template.setBeforePublishPostProcessors(message -> {
            message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            return message;
        });

        // Fires when broker ACKs the message
        template.setConfirmCallback((correlationData, ack, cause) -> {
            if (ack) {
                log.info("Message confirmed: {}", correlationData.getId());
            } else {
                log.error("Message NOT confirmed: {} | reason: {}", correlationData.getId(), cause);
            }
        });

        // Fires when message can't be routed to any queue
        template.setReturnsCallback(returned -> {
            log.error("Message returned: {} | replyCode: {} | replyText: {}",
                    returned.getMessage(), returned.getReplyCode(), returned.getReplyText());
        });

        return template;
    }
}
```

### Publisher Service Class

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderPublisher {

    private final RabbitTemplate rabbitTemplate;

    public void publishOrder(OrderMessage order) {
        CorrelationData correlationData = new CorrelationData(order.getOrderId());
        try {
            rabbitTemplate.convertAndSend(
                EXCHANGE,
                ROUTING_KEY,
                order,
                correlationData
            );
            log.info("Published order: {}", order.getOrderId());
        } catch (AmqpException e) {
            log.error("Failed to publish order: {}", order.getOrderId(), e);
            throw new RuntimeException("Failed to send message", e);
        }
    }

    // Publish with extra message properties (TTL, priority, headers)
    public void publishWithProperties(OrderMessage order) {
        rabbitTemplate.convertAndSend(EXCHANGE, ROUTING_KEY, order, message -> {
            MessageProperties props = message.getMessageProperties();
            props.setDeliveryMode(MessageDeliveryMode.PERSISTENT); // delivery_mode=2
            props.setExpiration("30000");                          // TTL 30s
            props.setPriority(5);
            props.setContentType("application/json");
            props.setHeader("source", "publisher-service");
            return message;
        });
    }
}
```

### REST Controller

```java
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderPublisher orderPublisher;

    @PostMapping
    public ResponseEntity<String> createOrder(@RequestBody OrderMessage order) {
        order.setOrderId(UUID.randomUUID().toString());
        order.setCreatedAt(LocalDateTime.now());
        orderPublisher.publishOrder(order);
        return ResponseEntity.ok("Order published: " + order.getOrderId());
    }
}
```

---

## Consumer Service

### Consumer `application.yml`

```yaml
spring:
  application:
    name: consumer-service
  rabbitmq:
    host: ${RABBITMQ_HOST:localhost}
    port: ${RABBITMQ_PORT:5672}
    username: ${RABBITMQ_USER:guest}
    password: ${RABBITMQ_PASS:guest}
    virtual-host: /
    listener:
      simple:
        acknowledge-mode: manual    # manual ACK for reliability
        prefetch: 1                 # 1 unacked message per consumer thread
        concurrency: 1              # min consumer threads (sequential processing)
        max-concurrency: 1          # max consumer threads
        retry:
          enabled: true
          max-attempts: 3
          initial-interval: 2000ms
          multiplier: 2.0
          max-interval: 10000ms
          stateless: false
```

> **Note on `prefetch: 1` and `concurrency: 1`**
> - `prefetch: 1` — sends only 1 message at a time per consumer thread; next message is dispatched only after ACK
> - `concurrency: 1` — single consumer thread; messages processed **sequentially**
> - Combined effect: strictly one message in-flight at any time (guarantees order)

### Consumer RabbitMQ Config

```java
@Configuration
@Slf4j
public class ConsumerRabbitConfig {

    @Bean
    public MessageConverter jsonMessageConverter() {
        Jackson2JsonMessageConverter converter = new Jackson2JsonMessageConverter();
        converter.setAlwaysConvertToInferredType(true);
        return converter;
    }

    @Bean
    public RabbitListenerContainerFactory<SimpleMessageListenerContainer>
           rabbitListenerContainerFactory(ConnectionFactory connectionFactory) {

        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(jsonMessageConverter());
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setPrefetchCount(1);
        factory.setConcurrentConsumers(1);
        factory.setMaxConcurrentConsumers(1);

        factory.setErrorHandler(t ->
            log.error("Unhandled listener error: {}", t.getMessage(), t)
        );

        return factory;
    }
}
```

### Consumer Service Class

```java
@Component
@Slf4j
public class OrderConsumer {

    @RabbitListener(queues = RabbitMQConstants.QUEUE)
    public void consumeOrder(
            OrderMessage order,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag,
            @Header(AmqpHeaders.REDELIVERED) boolean redelivered) throws IOException {
        try {
            log.info("Consuming order: {}", order.getOrderId());

            processOrder(order);

            // ✅ ACK — message processed successfully
            channel.basicAck(deliveryTag, false);
            log.info("Order ACKed: {}", order.getOrderId());

        } catch (RecoverableException e) {
            // ♻️ NACK + requeue — transient error, retry once
            log.warn("Transient error, requeuing: {}", order.getOrderId());
            channel.basicNack(deliveryTag, false, !redelivered);

        } catch (Exception e) {
            // ❌ NACK — poison message, route to DLQ
            log.error("Fatal error, sending to DLQ: {}", order.getOrderId(), e);
            channel.basicNack(deliveryTag, false, false);
        }
    }

    // DLQ consumer — inspect, alert, or archive failed messages
    @RabbitListener(queues = RabbitMQConstants.DLQ)
    public void consumeDeadLetter(
            OrderMessage order,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {
        log.error("Dead letter received for order: {}", order.getOrderId());
        // save to DB, send alert, trigger manual review...
        channel.basicAck(deliveryTag, false);
    }

    private void processOrder(OrderMessage order) {
        log.info("Processing: {} x{}", order.getProduct(), order.getQuantity());
    }
}
```

---

## Message DTO

```java
@Data
@AllArgsConstructor
@NoArgsConstructor
public class OrderMessage {
    private String orderId;
    private String product;
    private int quantity;
    private String status;
    private LocalDateTime createdAt;
}
```

---

## OpenShift Deployment

### ConfigMap

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: rabbitmq-config
data:
  RABBITMQ_HOST: rabbitmq-service
  RABBITMQ_PORT: "5672"
```

### Secret

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: rabbitmq-secret
type: Opaque
stringData:
  RABBITMQ_USER: guest
  RABBITMQ_PASS: guest
```

### Publisher Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: publisher-service
spec:
  replicas: 2
  selector:
    matchLabels:
      app: publisher-service
  template:
    metadata:
      labels:
        app: publisher-service
    spec:
      containers:
      - name: publisher-service
        image: publisher-service:1.0.0
        ports:
        - containerPort: 8080
        envFrom:
        - configMapRef:
            name: rabbitmq-config
        - secretRef:
            name: rabbitmq-secret
        resources:
          requests:
            cpu: "250m"
            memory: "256Mi"
          limits:
            cpu: "500m"
            memory: "512Mi"
        readinessProbe:
          httpGet:
            path: /actuator/health/readiness
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 5
        livenessProbe:
          httpGet:
            path: /actuator/health/liveness
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        securityContext:
          runAsNonRoot: true
          runAsUser: 1001
          readOnlyRootFilesystem: true
          allowPrivilegeEscalation: false
          capabilities:
            drop: ["ALL"]
```

### Consumer Deployment + HPA

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: consumer-service
spec:
  replicas: 2
  selector:
    matchLabels:
      app: consumer-service
  template:
    metadata:
      labels:
        app: consumer-service
    spec:
      containers:
      - name: consumer-service
        image: consumer-service:1.0.0
        envFrom:
        - configMapRef:
            name: rabbitmq-config
        - secretRef:
            name: rabbitmq-secret
        resources:
          requests:
            cpu: "250m"
            memory: "256Mi"
          limits:
            cpu: "500m"
            memory: "512Mi"
        readinessProbe:
          httpGet:
            path: /actuator/health/readiness
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 5
        livenessProbe:
          httpGet:
            path: /actuator/health/liveness
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        securityContext:
          runAsNonRoot: true
          runAsUser: 1001
          readOnlyRootFilesystem: true
          allowPrivilegeEscalation: false
          capabilities:
            drop: ["ALL"]
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: consumer-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: consumer-service
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
```

---

## Message Flow

```
REST Call
   │
   ▼
[Publisher Service]
   │  convertAndSend()
   │  + delivery_mode=2 (persistent)
   │  + ConfirmCallback
   │  + ReturnsCallback
   ▼
[order.exchange] ──routing.key──► [order.queue] (durable)
                                       │
                                  prefetch=1
                                  concurrency=1
                                       │
                                       ▼
                               [Consumer Service]
                                  ✅ ACK    → done
                                  ♻️ NACK   → requeue (transient error)
                                  ❌ NACK   → [order.queue.dlq]
                                                   │
                                                   ▼
                                           DLQ Consumer
                                        (alert / archive)
```

---

## Key Concepts

| Concept | Description |
|---|---|
| **Exchange** | Routes messages to queues by routing key |
| **Queue** | Durable buffer holding messages for consumers |
| **Binding** | Links exchange to queue via routing key |
| **DLQ** | Catches failed/rejected messages |
| **ACK** | Confirms successful message processing |
| **NACK** | Rejects message — requeue or route to DLQ |
| **delivery_mode=2** | Persistent message — survives broker restart |
| **durable=true** | Durable queue — survives broker restart |
| **prefetch=1** | Max 1 unacked message per consumer thread |
| **concurrency=1** | Single consumer thread — sequential processing |

---

## Configuration Reference

### Publisher Settings

| Property | Value | Purpose |
|---|---|---|
| `publisher-confirm-type` | `correlated` | Enables `ConfirmCallback` |
| `publisher-returns` | `true` | Enables `ReturnsCallback` |
| `delivery_mode` | `PERSISTENT (2)` | Message survives restart |
| `mandatory` | `true` | Triggers return if unroutable |

### Consumer Settings

| Property | Value | Purpose |
|---|---|---|
| `acknowledge-mode` | `manual` | ACK only after successful processing |
| `prefetch` | `1` | 1 unacked message per consumer thread |
| `concurrency` | `1` | Sequential processing, preserves order |
| `max-concurrency` | `1` | No parallel scaling |
| `retry.max-attempts` | `3` | Retry up to 3 times before DLQ |

### Prefetch & Concurrency Impact

| Config | Messages In-Flight | Use Case |
|---|---|---|
| `prefetch=1, concurrency=1` | 1 | Sequential, ordered processing |
| `prefetch=10, concurrency=1` | 10 | Buffered, single-threaded |
| `prefetch=1, concurrency=3` | 3 | Parallel, low buffer |
| `prefetch=10, concurrency=3` | 30 | High throughput |

### Durability Rules

| Queue `durable` | `delivery_mode` | Survives Restart? |
|---|---|---|
| `true` | `2` (PERSISTENT) | ✅ Yes — fully safe |
| `true` | `1` (TRANSIENT) | ❌ Queue survives, message lost |
| `false` | `2` (PERSISTENT) | ❌ Message survives, queue lost |
| `false` | `1` (TRANSIENT) | ❌ Everything lost |
