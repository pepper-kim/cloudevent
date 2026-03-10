# DDD + Kafka + CloudEvents Best Practice

Domain Event를 Kafka로 발행할 때 [CloudEvents](https://cloudevents.io/) 스펙을 적용하는 레퍼런스 프로젝트.

## 핵심 원칙

| 원칙 | 설명 |
|------|------|
| **Domain은 인프라를 모른다** | Application 레이어의 `EventPublisher`만 의존하고, Kafka/CloudEvent는 알지 못함 |
| **Envelope과 Payload 분리** | CloudEvent = envelope (메타데이터), Protobuf = payload (도메인 데이터) |
| **Binary if you can** | Kafka에서는 Binary content mode가 기본. 헤더 필터링, 네이티브 직렬화 활용 가능 |

## 아키텍처

```mermaid
graph LR
    subgraph Domain
        OS[OrderService]
    end

    subgraph Application
        EP[EventPublisher]
        EPR[EventPublishRouter]
    end

    subgraph Infrastructure
        CF[CloudEventFactory]
        KPS[KafkaProducerService]
        subgraph Binary Mode
            BP[BinaryProducer]
        end
        subgraph Structured Mode
            SP[StructuredProducer]
        end
    end

    OS -->|publish event| EP
    EP -.->|impl| EPR
    EPR --> KPS
    KPS -.->|impl| BP
    KPS -.->|impl| SP
    BP --> CF
    SP --> CF
```

## 레이어별 역할

### Domain / Application

도메인 서비스는 Protobuf 메시지를 만들고 `EventPublisher`로 발행만 한다.
Kafka topic, CloudEvent 속성 같은 인프라 관심사는 전혀 없다.

```java
// OrderService — 도메인 로직만
eventPublisher.publish(orderId, event);  // key 지정
eventPublisher.publish(event);           // keyless
```

### Infrastructure — CloudEvent 변환

`CloudEventFactory`가 Protobuf 메시지를 CloudEvent로 변환한다.

```java
CloudEvent ce = CloudEventBuilder.v1()
    .withId(UUID.randomUUID().toString())
    .withType(message.getDescriptorForType().getFullName())  // "com.example.OrderEvent"
    .withSource(URI.create("https://orders-service"))
    .withTime(OffsetDateTime.now())
    .withDataContentType("application/protobuf")
    .withData(ProtoCloudEventData.wrap(message))
    .build();
```

### Infrastructure — Kafka 전송

Binary/Structured 두 가지 content mode를 지원한다.

## Binary vs Structured

```mermaid
graph TB
    subgraph "Binary Content Mode"
        direction TB
        BH["Kafka Headers<br/>ce_id, ce_type, ce_source, ce_time, ..."]
        BV["Kafka Value<br/>Protobuf 원본 바이트 (Confluent Serde)"]
    end

    subgraph "Structured Content Mode"
        direction TB
        SV["Kafka Value<br/>CloudEvent Protobuf 전체<br/>(메타데이터 + Any-wrapped payload)"]
    end
```

| | Binary | Structured |
|---|--------|------------|
| **메타데이터 위치** | Kafka 헤더 (`ce_` prefix) | Value 안에 포함 |
| **Payload 직렬화** | Confluent Schema Registry Serde | CloudEvent Protobuf Any wrapping |
| **헤더 기반 필터링** | O | X |
| **Schema Registry 활용** | O (네이티브) | 제한적 |
| **추천 환경** | Kafka, HTTP | SQS, Kinesis 등 헤더 제약 환경 |

> Binary mode는 기존 Kafka 도구(Consumer, KSQL 등)와 자연스럽게 호환된다.
> Structured mode는 메시지 시스템이 헤더를 지원하지 않을 때 사용한다.

## 토픽 라우팅

`EventPublishRouter`가 Protobuf descriptor의 full name으로 토픽을 결정한다.

```
com.example.OrderEvent  →  orders
com.example.UserEvent   →  users
```

새 이벤트 타입 추가 시 `topicMappings`에 엔트리만 추가하면 된다.

## 프로젝트 구조

```
├── README.md
├── docs/                            # 규약 문서
│   ├── cloudevents-primer-summary-ko.md
│   └── cloudevents-implementation-guide.md
└── example/                         # 구현 예제
    ├── build.gradle
    ├── config.yml
    ├── docker-compose.yml
    └── src/main/java/com/example/
        ├── application/
        │   ├── EventPublisher.java          # 발행 인터페이스
        │   ├── EventPublishRouter.java      # 토픽 라우팅 구현
        │   ├── EventHandler.java            # 소비 콜백 인터페이스
        │   ├── EventMetadata.java           # CE 메타데이터 (id, type, source, time)
        │   └── service/
        │       └── OrderService.java        # 도메인 서비스
        ├── infrastructure/
        │   ├── cloudevent/
        │   │   ├── CloudEventFactory.java   # Protobuf → CloudEvent 변환
        │   │   └── CloudEventHeaders.java   # Binary mode 헤더 읽기/쓰기
        │   └── kafka/
        │       ├── KafkaProducerService.java
        │       ├── binary/                  # Binary content mode 구현
        │       └── structured/              # Structured content mode 구현
        ├── resource/
        │   └── OrderResource.java           # REST endpoint
        └── proto/
            └── sample.proto                 # OrderEvent, UserEvent 정의
```

## 실행

```bash
cd example

# 인프라 (Kafka + Schema Registry)
docker compose up -d

# 애플리케이션
./gradlew run --args="server config.yml"

# 테스트
./gradlew test
```

## Tech Stack

- Java 17, Dropwizard 4.0, Guice 7.0
- CloudEvents SDK 4.0 (cloudevents-core, cloudevents-protobuf, cloudevents-kafka)
- Apache Kafka 3.7, Confluent Schema Registry 7.6
- Protocol Buffers 3.25
- JUnit 5, AssertJ, Testcontainers
