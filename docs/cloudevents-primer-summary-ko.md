# CloudEvents Primer 요약

> 이 문서는 [CloudEvents Primer (v1.0.3-wip)](https://github.com/cloudevents/spec/blob/main/cloudevents/primer.md)의 핵심 내용을 Channel.io 팀 맥락에 맞게 요약한 것이다.
> CloudEvents를 처음 접하는 엔지니어가 "이게 뭔지, 왜 필요한지, 어떤 철학을 지니는지, 실제로 어떻게 흐르는지"를 파악하는 것을 목표로 한다.

---

## 1. 목표와 비목표

### CloudEvents란 무엇인가

CloudEvents는 이벤트 데이터를 공통 형식으로 기술하기 위한 명세(specification)다. 서비스, 플랫폼, 시스템 간의 **상호운용성(interoperability)**을 제공하는 것이 핵심 목적이다.

이벤트는 팩트(fact)를 나타낸다. 메시지가 "데이터를 어디로 보내겠다"는 의도(intent)를 전달하는 것과 달리, 이벤트는 "무언가가 발생했다"는 사실만을 기술한다. 따라서 CloudEvents에는 목적지(destination) 정보가 포함되지 않는다.

### 설계 목표

CloudEvents는 시스템 간에 전달되는 이벤트에 대한 메타데이터 집합("컨텍스트 속성")과 그 메타데이터가 메시지에서 어떻게 나타나야 하는지를 정의한다. 이 메타데이터는 요청을 적절한 컴포넌트로 라우팅하고 해당 컴포넌트가 이벤트를 적절히 처리하는 데 필요한 **최소한의 정보 집합**이 되도록 의도되었다.

생산자(producer)는 소비자(consumer)가 수신 대기하기 전에 이벤트를 생성할 수 있고, 소비자는 아직 생산되지 않고 있는 이벤트에 대한 관심을 표현할 수 있다. 양쪽은 독립적으로 개발되고 배포될 수 있다.

### 비목표

다음은 명세의 범위 밖으로 간주되는 항목이다:

- **프로토콜 수준의 라우팅 정보 포함** — 모든 프로토콜(HTTP, MQTT, Kafka 등)은 이미 자체적으로 라우팅 시맨틱을 정의하고 있다. 라우팅 정보는 중복일 뿐만 아니라 오히려 해가 된다. 이벤트 형식에서 라우팅을 금지함으로써, CloudEvents를 새로운 액션으로 재전달하거나 데드 레터 큐를 통해 전달하는 등 유연한 라우팅이 가능해진다.
- **이벤트 영속화(persistence) 프로세스** — 이벤트를 저장하면 전송 중에만 존재하는 컨텍스트(생산자의 신원, 무결성 검증 메커니즘, 기밀성 보호 등)가 사라진다.
- **인가(Authorization), 데이터 무결성 및 기밀성 메커니즘** — 명세는 기존 보안 메커니즘(예: HTTP 사용 시 TLS)의 활용을 권장하며, 새로운 보안 메커니즘을 발명하지 않는다.
- 함수 빌드 및 호출 프로세스
- 언어별 런타임 API
- 단일 신원/접근 제어 시스템 선택

---

## 2. 4계층 아키텍처

CloudEvents 명세는 계층적 아키텍처 모델을 형성하는 **네 가지 종류의 프로토콜 요소**를 정의한다.

### 각 계층 설명

| 계층 | 이름 | 역할 | 비유 |
|------|------|------|------|
| Layer 1 | **기본 명세 (Base Specification)** | 컨텍스트 속성(키-값 쌍)과 관련 규칙으로 구성된 추상 정보 모델 | 송장 양식 — 모든 택배에 반드시 있어야 할 기본 정보 항목 |
| Layer 2 | **확장 (Extensions)** | 유스케이스별로 추가되는 확장 속성과 관련 규칙 | 추가 라벨 — 필요에 따라 붙이는 부가 정보 |
| Layer 3 | **이벤트 형식 인코딩 (Event Format Encodings)** | 정보 모델을 특정 인코딩(JSON, Protobuf 등)으로 직렬화하는 방법 | 포장 방법 — 물건을 어떤 형태로 포장할지 |
| Layer 4 | **프로토콜 바인딩 (Protocol Bindings)** | CloudEvent를 전송 프로토콜의 프레임에 바인딩하는 방법 | 운송 수단 — 포장된 물건을 어떤 운송 수단에 실을지 |

### 의존성 방향

의존성은 항상 위에서 아래로 흐른다. 각 계층은 독립적으로 조합 가능하다.

```
Layer 4 (HTTP, Kafka, AMQP ...)  ─depends on→  Layer 3, 2, 1
Layer 3 (JSON, Protobuf ...)     ─depends on→  Layer 2, 1
Layer 2 (tracing, sequence ...)  ─depends on→  Layer 1
Layer 1 (specversion, id ...)    ─depends on→  없음

조합 예시:
  Layer 1 + Layer 2(tracing) + Layer 3(JSON)     + Layer 4(HTTP)
  Layer 1 + Layer 2(tracing) + Layer 3(Protobuf) + Layer 4(Kafka)
  Layer 1                    + Layer 3(JSON)     + Layer 4(AMQP)
```

### 데이터 흐름

```
발생(Occurrence)
  → Layer 1: 핵심 속성 정의 (id, source, type ...)
    → Layer 2: 확장 속성 추가 (traceparent 등)
      → Layer 3: 직렬화 (JSON 인코딩)
        → Layer 4: 프로토콜 바인딩 (HTTP 메시지)
          → 네트워크 전송
```

---

## 3. CloudEvent의 구성 요소 — HTTP 예시로 설명

### 3.1. Core Attributes (Layer 1)

기본 명세에서 정의하는 핵심 속성이다. 필수(REQUIRED)와 선택(OPTIONAL)으로 나뉜다.

**필수 속성:**

| 속성 | 설명 |
|------|------|
| `specversion` | 사용 중인 CloudEvents 명세 버전 |
| `id` | 이벤트의 고유 식별자. 하나의 `source` 내에서 유일해야 한다 |
| `source` | 이벤트가 발생한 컨텍스트를 식별하는 URI |
| `type` | 이벤트 유형. 소비자가 이벤트를 식별/필터링하는 주된 수단 |

**선택 속성:**

| 속성 | 설명 |
|------|------|
| `datacontenttype` | `data`의 콘텐츠 타입 (예: `application/json`) |
| `dataschema` | `data`의 스키마를 가리키는 URI. 정보 제공용 |
| `subject` | 이벤트 소스 내에서의 구체적 대상 (예: 특정 파일명) |
| `time` | 이벤트 발생 시각 |

**id + source로 정의되는 식별성:**

`id`는 하나의 `source` 범위 내에서 고유하다. 즉, 전역 고유성은 `source` + `id` 조합으로 보장된다.

단일 발생이 여러 이벤트를 생성할 수 있다. 예를 들어 DB 항목 생성이 `create` 타입과 `write` 타입의 두 CloudEvent를 만들 수 있으며, 각각은 고유한 `id`를 가진다. 두 이벤트의 상관관계(correlation)가 필요하면 확장 속성이나 `data` 내의 추가 필드를 사용한다.

### 3.2. Extension Attributes (Layer 2)

CloudEvent의 적절한 라우팅과 처리를 보장하는 데 도움이 되는 **추가 메타데이터**다. 핵심 속성만으로 부족한 유스케이스를 지원하기 위해 존재한다.

주요 예시:

| 확장 속성 | 용도 |
|-----------|------|
| `traceparent` | W3C 분산 트레이싱 |
| `tracestate` | 트레이싱 벤더별 상태 |
| `sequence` | 이벤트 순서 |
| `partitionkey` | 파티셔닝 키 |
| `dataref` | 대용량 data를 외부 참조 |

**최상위 수준 직렬화 — 설계 근거:**

JSON 형식에서 확장 속성은 명세 정의 속성과 **형제(sibling) 관계로 직렬화**된다. 즉, JSON 객체의 최상위 수준에 위치하며, `extensions`와 같은 별도의 중첩 객체 안에 넣지 않는다.

```json
{
  "specversion": "1.0",
  "type": "com.channel.order.created",
  "source": "/orders-service",
  "id": "evt-001",
  "traceparent": "00-abc123def456-01",     ← 확장도 최상위에 위치
  "partitionkey": "customer-42",           ← 확장도 최상위에 위치
  "data": { ... }
}
```

이렇게 설계한 이유:

1. **확장이 핵심 속성으로 승격될 때 호환성 유지** — 확장이 별도의 `extensions` 객체 안에 있다가 핵심 속성으로 승격되면, 소비자는 양쪽 위치를 모두 확인해야 하고, 두 곳에 다른 값이 있으면 충돌이 발생한다. 최상위에 통일하면 이 문제가 없다.
2. **미지의 속성 처리가 단순** — 소비자가 모르는 속성이 나타나는 위치가 한 곳뿐이므로, "모르면 무시" 로직이 간결해진다.
3. **HTTP 명세의 최신 흐름과 일치** — HTTP도 확장 헤더에 `X-` 접두사를 붙이도록 권장하던 것을 중단했다.

### 3.3. Binary Mode vs Structured Mode (Layer 3 + Layer 4)

CloudEvent를 프로토콜에 실어 보내는 방식은 두 가지가 있다. HTTP를 예시로 사용하여 동일한 주문 생성 이벤트를 두 모드로 표현해보자.

**Binary Content Mode:**

메타데이터는 프로토콜 헤더에, data는 본문에 분리한다.

```http
POST /events HTTP/1.1                              ── Layer 4: HTTP 바인딩
Host: events.channel.io
Content-Type: application/json                      ── Layer 4: data의 타입

ce-specversion: 1.0                                 ── Layer 1: Core Attribute
ce-type: com.channel.order.created                  ── Layer 1: Core Attribute
ce-source: /orders-service                          ── Layer 1: Core Attribute
ce-id: evt-001                                      ── Layer 1: Core Attribute
ce-time: 2025-03-07T10:00:00Z                       ── Layer 1: Core Attribute
ce-traceparent: 00-abc123def456-789def012345-01      ── Layer 2: Extension Attribute
ce-partitionkey: customer-42                         ── Layer 2: Extension Attribute

{                                                   ── Layer 3: JSON 인코딩
  "orderId": "12345",                                  (data 페이로드)
  "amount": 50000,
  "currency": "KRW"
}
```

미들웨어가 본문(data)을 역직렬화하지 않고도 헤더만으로 라우팅/필터링/트레이싱이 가능하다.

**`ce-` 접두사 규약:**

Binary Mode에서 CloudEvents 속성을 프로토콜 헤더로 전달할 때, Core든 Extension이든 모든 속성 이름 앞에 접두사를 붙인다. 이는 선택이 아닌 각 프로토콜 바인딩 명세의 필수 규칙이다. 접두사는 "이 헤더는 CloudEvents 메타데이터다"라는 네임스페이스 역할을 하여, 프로토콜 고유 헤더(예: HTTP의 `Host`, `Authorization`)나 애플리케이션 커스텀 헤더(예: `X-Request-Id`)와 명확히 구분한다.

프로토콜마다 접두사가 다르다:

| 프로토콜 | 접두사 | 위치 | 예시 |
|----------|--------|------|------|
| HTTP | `ce-` | HTTP 헤더 | `ce-type: order.created` |
| Kafka | `ce_` | Record 헤더 | `ce_type: order.created` |
| AMQP | `cloudEvents:` | Application Properties | `cloudEvents:type: order.created` |

Kafka에서 하이픈(`-`) 대신 언더스코어(`_`)를 쓰는 이유는, 일부 Kafka 클라이언트 라이브러리에서 하이픈이 문제를 일으킬 수 있기 때문이다. Structured Mode에서는 모든 속성이 JSON 본문 안에 있으므로 접두사가 필요 없다.

**Structured Content Mode:**

메타데이터 + data를 하나의 JSON 객체로 본문에 함께 넣는다.

```http
POST /events HTTP/1.1                              ── Layer 4: HTTP 바인딩
Host: events.channel.io
Content-Type: application/cloudevents+json           ── Layer 4: "이건 CloudEvent다"

{                                                   ── Layer 3: JSON 인코딩
  "specversion": "1.0",                             ── Layer 1: Core Attribute
  "type": "com.channel.order.created",              ── Layer 1: Core Attribute
  "source": "/orders-service",                      ── Layer 1: Core Attribute
  "id": "evt-001",                                  ── Layer 1: Core Attribute
  "time": "2025-03-07T10:00:00Z",                   ── Layer 1: Core Attribute
  "traceparent": "00-abc123def456-789def012345-01",  ── Layer 2: Extension Attribute
  "partitionkey": "customer-42",                     ── Layer 2: Extension Attribute
  "datacontenttype": "application/json",
  "data": {                                            (data 페이로드)
    "orderId": "12345",
    "amount": 50000,
    "currency": "KRW"
  }
}
```

메시지 하나로 완결되므로 프로토콜에 독립적이고, 이벤트를 그대로 저장/전달하기 용이하다.

**두 모드의 핵심 차이:**

| | Binary Mode | Structured Mode |
|---|---|---|
| 메타데이터 위치 | 프로토콜 헤더 (`ce-*`) | 본문 JSON 내부 |
| data 위치 | 본문 전체 | 본문 JSON 내 `data` 필드 |
| Content-Type | data의 타입 (예: `application/json`) | `application/cloudevents+json` |
| 미들웨어 라우팅 | 헤더만으로 가능 (본문 파싱 불필요) | 본문 파싱 필요 |
| 저장/전달 편의성 | 메타데이터와 data가 분리됨 | 하나의 객체로 완결 |

---

## 4. 버전 관리

이벤트 내 data의 스키마는 시간이 지남에 따라 변경될 수 있다. CloudEvents 명세는 특정 버전 관리 패턴을 강제하지 않지만, `type`과 `dataschema` 두 속성을 활용한 버전 관리를 권장한다.

핵심 원칙: **`type`은 소비자가 런타임에 이벤트를 식별하는 키**이고, **`dataschema`는 개발자와 도구가 data 구조를 파악하는 참고 정보**다.

### 4.1. 하위호환 변경 — type 유지, dataschema만 변경

기존 소비자 코드가 깨지지 않는 변경(예: 필드 추가)이다.

**변경 전 (v1):**

```json
{
  "specversion": "1.0",
  "type": "com.channel.order.created",
  "source": "/orders-service",
  "id": "evt-001",
  "dataschema": "https://schemas.channel.io/order/created/v1.json",
  "data": {
    "orderId": "12345",
    "amount": 50000,
    "currency": "KRW"
  }
}
```

**변경 후 (v1.1) — `customerTier` 필드 추가:**

```json
{
  "specversion": "1.0",
  "type": "com.channel.order.created",                              ← 동일
  "source": "/orders-service",
  "id": "evt-002",
  "dataschema": "https://schemas.channel.io/order/created/v1.1.json",  ← 변경
  "data": {
    "orderId": "67890",
    "amount": 120000,
    "currency": "KRW",
    "customerTier": "PREMIUM"        ← 새 필드 추가
  }
}
```

- `type`은 바꾸지 않는다 — 소비자가 여전히 동일한 구독으로 이벤트를 수신한다.
- `dataschema`는 바꾼다 — 개발 도구나 스키마 레지스트리가 data 구조 변경을 인지할 수 있다.
- 기존 소비자는 `customerTier` 필드를 모르더라도 정상 동작한다.

### 4.2. 하위비호환 변경 — type과 dataschema 모두 변경

기존 소비자 코드가 깨지는 변경(예: 필드 구조 자체가 달라짐)이다.

**변경 후 (v2) — `amount` + `currency`를 `price` 객체로 합침:**

```json
{
  "specversion": "1.0",
  "type": "com.channel.order.created.v2",                          ← 변경
  "source": "/orders-service",
  "id": "evt-003",
  "dataschema": "https://schemas.channel.io/order/created/v2.json",   ← 변경
  "data": {
    "orderId": "11111",
    "price": {
      "amount": 80000,
      "currency": "KRW",
      "discount": 5000
    },
    "customerTier": "BASIC"
  }
}
```

- `type`을 바꾼다 — 기존 소비자는 `com.channel.order.created`만 구독하므로 이 이벤트를 받지 않아 깨지지 않는다.
- `dataschema`도 바꾼다 — data 구조가 완전히 달라졌으므로.
- 기존 v1 이벤트도 일정 기간(잠재적으로 영구히) 계속 발행하여 소비자에게 마이그레이션 시간을 준다.

**정리:**

| 변경 유형 | `type` | `dataschema` | 기존 소비자 영향 |
|---|---|---|---|
| 하위호환 (필드 추가 등) | 유지 | 변경 | 없음 |
| 하위비호환 (구조 변경) | 변경 | 변경 | 없음 (새 type 구독 안 함) |

### 참고: `dataschema`와 Schema Registry의 관계

Kafka + Protobuf + Schema Registry 환경을 사용할 때, Schema Registry의 `schema ID`와 CloudEvents의 `dataschema`는 **다른 계층의 이야기**다.

```
Schema Registry의 schema ID = 42      ← 프로토콜 수준 (Confluent wire format)
CloudEvents의 dataschema = URI        ← 애플리케이션 수준 (메타데이터)
```

Schema Registry의 schema ID는 `KafkaProtobufDeserializer`가 자동으로 읽어서 역직렬화에 사용하는 값이고, `dataschema`는 사람이나 모니터링 도구가 이벤트의 data 구조를 파악하기 위해 참고하는 URI다. 둘은 같은 스키마를 가리킬 수 있지만 역할과 소비자가 다르다.

---

## 5. CloudEvent의 생성

### 5.1. 이벤트 소스 ≠ CloudEvent 생산자

CloudEvents 명세는 원래의 이벤트 소스가 CloudEvent를 구성하는 동일한 엔티티라고 가정하지 않는다. 실제 이벤트를 발생시킨 서비스가 직접 CloudEvent를 만들 수도 있고, 별도의 컴포넌트가 대신 만들 수도 있다.

```
방식 A: 이벤트 소스 = CloudEvent 생산자 (동일한 엔티티)

  ┌────────────────────────────┐
  │ 주문 서비스 (Order Service) │
  │                            │
  │  1. 주문 생성              │
  │  2. CloudEvent 객체 구성   │  ← 자기가 직접 만듦
  │  3. Kafka에 publish        │
  └────────────────────────────┘


방식 B: 이벤트 소스 ≠ CloudEvent 생산자 (다른 엔티티)

  ┌──────────────────┐         ┌──────────────────────┐
  │ 주문 서비스        │         │ CDC Connector         │
  │                  │         │ (Debezium 등)         │
  │  1. 주문 생성     │         │                      │
  │  2. DB에 INSERT  │────────→│  3. binlog 감지       │
  └──────────────────┘         │  4. CloudEvent 구성   │ ← 대신 만듦
                               │  5. Kafka에 publish   │
                               └──────────────────────┘
```

**핵심 원칙:** 누가 CloudEvent를 만들든, `source`를 비롯한 명세 정의 속성은 **원래 이벤트 소스**를 기술해야 한다.

```json
// ❌ 잘못된 예 — CloudEvent를 만드는 엔티티(Debezium)를 기술
{
  "type": "com.channel.order.created",
  "source": "/debezium/connector-01",
  "id": "debezium-evt-001"
}

// ✅ 올바른 예 — 원래 이벤트 소스(주문 서비스)를 기술
{
  "type": "com.channel.order.created",
  "source": "/orders-service",
  "id": "order-evt-001"
}
```

Debezium은 주문 서비스를 대신하여 CloudEvent를 만들고 있을 뿐이므로, 속성 값은 주문 서비스를 설명해야 한다. 소비자 입장에서 Debezium의 존재는 알 필요가 없다.

단, Debezium이 자체적인 부가 정보를 남기고 싶다면 확장 속성으로 추가할 수 있다. 이는 HTTP 프록시가 원본 헤더는 유지하면서 `X-Forwarded-For` 같은 자체 헤더를 추가하는 것과 동일한 원리다.

```json
{
  "specversion": "1.0",
  "type": "com.channel.order.created",
  "source": "/orders-service",                    ← 원래 이벤트 소스
  "id": "order-evt-001",
  "cdcconnector": "debezium-2.5",                 ← Debezium 자체 정보 (확장 속성)
  "cdcbinlogpos": "mysql-bin.000003:154",         ← Debezium 자체 정보 (확장 속성)
  "data": { ... }
}
```

**예시: 아웃박스 패턴**

아웃박스 패턴에서 주문 서비스는 `outbox` 테이블에 이벤트를 INSERT하고, 별도의 릴레이(Debezium 등)가 이를 읽어 Kafka에 발행한다.

```
주문 서비스                     아웃박스 릴레이
─────────────                 ──────────────
1. 주문 생성                  3. outbox 테이블 polling/CDC
2. outbox 테이블에 INSERT  →  4. 레코드를 CloudEvent로 변환
                              5. Kafka에 publish

                              source = "/orders-service"  ← 주문 서비스를 가리킴
                              (릴레이 자신이 아님)
```

이 경우에도 `source`는 주문 서비스를 가리킨다. 아웃박스 릴레이는 주문 서비스를 대신하여 행동할 뿐이며, 소비자에게 릴레이의 존재는 실질적으로 중요하지 않다.

반대로, 릴레이가 여러 DB 변경을 집계해서 **새로운 의미의 이벤트를 만드는 경우** (예: 여러 주문 변경을 집계하여 "일간 매출 요약" 이벤트 생성), 그때는 릴레이가 독립된 이벤트 소스이므로 `source`도 릴레이를 가리켜야 한다.

---

## 부록

### A. 중첩 CloudEvent

다른 CloudEvent를 포함하는 CloudEvent를 생성해야 하는 특수한 경우가 있을 수 있다. 예를 들어, 이벤트 감사(audit) 시스템이 원본 이벤트를 감싸서 수신/처리 이력을 추적하는 경우다.

명세가 중첩을 명시적으로 정의하지는 않지만, 가능하다. 단, 아래 규칙을 따라야 한다.

**규칙 1: 내부 이벤트는 항상 Structured Mode를 사용해야 한다.**

내부 이벤트가 Binary Mode에 있으면, 내부 이벤트의 메타데이터(`ce-*` 헤더)가 외부 이벤트의 메타데이터와 뒤섞여서 구분이 불가능해진다.

```http
❌ 내부 이벤트가 Binary Mode — 헤더 충돌

POST /events HTTP/1.1
ce-specversion: 1.0
ce-type: audit.event.received      ← 외부? 내부?
ce-source: /audit-service
ce-type: order.created             ← ce-type이 두 개 — 뭘 믿어야?
ce-source: /orders-service
```

```http
✅ 내부 이벤트가 Structured Mode — 깔끔하게 분리

POST /events HTTP/1.1
Content-Type: application/json
ce-specversion: 1.0
ce-type: audit.event.received        ← 외부 이벤트 메타데이터 (헤더)
ce-source: /audit-service
ce-id: audit-001

{                                     ← 외부 이벤트의 data = 내부 이벤트 전체
  "specversion": "1.0",
  "type": "order.created",            ← 내부 이벤트 메타데이터 (본문 내부)
  "source": "/orders-service",
  "id": "order-evt-001",
  "datacontenttype": "application/json",
  "data": {
    "orderId": "12345"
  }
}
```

외부 메타데이터는 헤더에, 내부 메타데이터는 본문 JSON 안에 있어서 절대 섞이지 않는다.

**규칙 2: 외부 이벤트의 `datacontenttype`을 `application/cloudevents+json`으로 설정하면 안 된다.**

만약 외부 이벤트의 `datacontenttype`이 `application/cloudevents+json`이면, 수신자가 두 가지로 해석할 수 있어 모호해진다:

- 해석 A: "이 메시지 자체가 Structured Mode CloudEvent구나"
- 해석 B: "이건 Binary Mode 외부 이벤트인데, data 내에 CloudEvent가 들어있구나"

대신 `application/json`을 사용하면 해석 경로가 하나로 고정된다:

```http
Content-Type: application/json              ← "그냥 JSON이야"
ce-specversion: 1.0                         ← ce-* 헤더가 있으니 Binary Mode
ce-type: audit.event.received
ce-datacontenttype: application/json        ← data가 JSON이라는 뜻

→ 수신자: "Binary Mode 외부 이벤트, 본문을 열어보니 CloudEvent 구조가 있네"
→ 해석이 명확함
```
