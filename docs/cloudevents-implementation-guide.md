# CloudEvents 구현 가이드

> 이 문서는 [CloudEvents Primer 요약](./cloudevents-primer-summary-ko.md)의 후속편으로, "실제로 어떻게 적용하는가"에 초점을 맞춘다.

---

## 용어 정리

```json
{
  "specversion": "1.0",                ──┐
  "id": "evt-001",                      │ Core attributes (Layer 1)
  "source": "/orders-service",          │ 기본 명세에서 정의한 필수/선택 속성
  "type": "com.channel.order.created",  │
  "time": "2025-03-07T10:00:00Z",      ──┘
                                              ┐
  "traceparent": "00-abc123...",              │ Extension attributes (Layer 2)
  "partitionkey": "customer-42",             ┘ 유스케이스별 추가 메타데이터

  "datacontenttype": "application/json",
  "data": {                            ──┐
    "orderId": "12345",                  │ Event data
    "amount": 50000                      │ 이벤트의 실제 페이로드 (context attribute가 아님)
  }                                    ──┘
}
```

- **Context attributes** = Core attributes + Extension attributes. CloudEvents의 모든 메타데이터를 통칭한다.
- **Binary Mode**: context attributes를 프로토콜 헤더에, data를 본문에 분리하여 전송한다.
- **Structured Mode**: 위 JSON처럼 context attributes + data를 하나의 객체로 본문에 함께 전송한다.

---

## 현재 채널 백엔드에서의 제약

CloudEvents 스펙은 `source + id` 조합으로 이벤트의 전역 유일성을 보장해야 한다. 현재 채널 백엔드는 이 유일성 요건을 충족하는 구조가 아니므로, CloudEvents를 그대로 도입할 수 없다. 이 문서는 향후 도입을 위한 기술 레퍼런스로 작성되었다.

---

## 1. Binary vs Structured Mode 선택 기준

### 1.1 원칙

**Binary if you can, Structured if you must.**

- **Binary Mode가 기본 선택이다.** 메타데이터가 헤더에 분리되므로 미들웨어 라우팅이 효율적이고, 페이로드를 그대로 전달할 수 있다.
- **Structured Mode는 프로토콜이 헤더를 지원하지 않을 때 사용한다.** SQS(10개 attribute 제한), Kinesis(헤더 없음) 등이 해당한다.

수신 측은 `Content-Type`을 보고 양쪽 모드를 자동 감지하므로, 모드 선택은 발신 측의 결정이다.

### 1.2 실무 요약

| 시나리오 | 권장 모드 |
|----------|----------|
| HTTP 마이크로서비스 간 직접 통신 | Binary |
| Kafka + Avro/Protobuf 파이프라인 | Binary |
| HTTP → SQS → Lambda | Structured |
| HTTP → Kinesis → Lambda | Structured |
| 이벤트 아카이브 / 감사 로그 저장 | Structured |

---

## 2. 프로토콜별 바인딩 가이드

### 2.1 헤더 지원 프로토콜: HTTP, Kafka

두 프로토콜 모두 메시지 수준의 메타데이터 공간(헤더)을 제공하므로, Binary Mode와 Structured Mode를 자유롭게 선택할 수 있다. "Binary if you can" 원칙에 따라 이 프로토콜들로 통신할 때는 Binary Mode를 사용한다.

| | HTTP | Kafka |
|---|---|---|
| 접두사 | `ce-` | `ce_` |
| `datacontenttype` 매핑 | `Content-Type` 헤더로 직접 매핑 (`ce-` 접두사 없음) | `content-type` 헤더로 직접 매핑 (`ce_` 접두사 없음) |
| Batch Mode | 지원 | 미지원 |
| 헤더 수 제한 | 스펙 제한 없음 (서버 설정에 의존, 통상 8~16KB) | 스펙 제한 없음 (레코드 전체 크기에 포함) |

### 2.2 헤더 제한 프로토콜: SQS, Kinesis

이 프로토콜들은 메시지 수준의 메타데이터 공간이 없거나 극도로 제한적이어서, **Structured Mode가 사실상 유일한 선택**이다.

**SQS — 10개 attribute 하드 리밋:**

SQS는 메시지당 최대 10개의 MessageAttribute만 허용한다. CloudEvents 필수 속성 4개(`specversion`, `id`, `source`, `type`)에 `time`, `datacontenttype`만 추가해도 6개이고, extension을 몇 개만 붙이면 바로 한계에 도달한다.

```
필수 4개 + 선택 2개 + traceparent + tracestate + partitionkey + tenantid = 10개 (한계)
```

공식 CloudEvents SQS 바인딩 스펙은 존재하지 않는다. 실무에서는 SQS MessageBody에 전체 CloudEvent JSON을 넣는 Structured Mode를 사용한다.

```json
// SQS MessageBody:
{
  "specversion": "1.0",
  "type": "com.channel.order.created",
  "source": "/orders-service",
  "id": "evt-001",
  "time": "2025-03-07T10:00:00Z",
  "traceparent": "00-abc123...",
  "partitionkey": "customer-42",
  "datacontenttype": "application/json",
  "data": { "orderId": "12345", "amount": 50000 }
}
// SQS MessageAttributes: 비워두거나 CloudEvents 외 용도로만 사용
```

**Kinesis — 메타데이터 평면 자체가 없음:**

Kinesis 레코드는 `Data`(opaque blob)와 `PartitionKey`(샤드 라우팅용 문자열) 두 필드만 제공한다. 커스텀 헤더나 attribute 개념이 없으므로, **Binary Mode는 아키텍처적으로 불가능**하다.

| 프로토콜 | Binary Mode | Structured Mode | 공식 바인딩 스펙 |
|----------|:-----------:|:---------------:|:----------------:|
| HTTP | O | O | O |
| Kafka (>= 0.11) | O | O | O |
| SQS | X (10개 제한) | O | X |
| Kinesis | X (헤더 없음) | O | X |

---

## 3. 아웃박스 패턴에서 Extension Attributes 전파

### 3.1 문제: async 경계에서 context 소실

아웃박스 패턴에서 이벤트는 트랜잭션 내에 DB에 기록되고, 별도의 relay 프로세스가 이를 읽어 발행한다. 이 경계를 넘으면 **원래 요청의 in-process context(OTel span, HTTP 헤더 등)가 사라진다**.

```
요청 핸들러 (context 존재)          relay 프로세스 (context 없음)
─────────────────────────          ──────────────────────────
traceparent = 00-abc...            traceparent = ???
partitionkey = customer-42         partitionkey = ???
tenantid = acme-corp               tenantid = ???

  INSERT INTO outbox  ──────────→  SELECT FROM outbox
  (트랜잭션 내)                      (별도 프로세스)
```

**명시적으로 저장하지 않은 extension은 소실된다.** 자동으로 전파되는 것은 아무것도 없다.

### 3.2 테이블 스키마 설계

extensions를 저장하는 실용적인 접근은 **JSONB 컬럼**이다. CloudEvents JSON 스펙이 extension을 최상위 flat 구조로 직렬화하는 것과 동일한 형태를 DB에 저장한다.

```sql
CREATE TABLE outbox (
    id            UUID         NOT NULL DEFAULT gen_random_uuid(),
    aggregatetype VARCHAR(255) NOT NULL,  -- 라우팅 키 (Kafka topic 등)
    aggregateid   VARCHAR(255) NOT NULL,  -- 파티션 키 (Kafka record key)
    type          VARCHAR(255) NOT NULL,  -- CloudEvents type
    payload       JSONB,                  -- CloudEvents data

    -- 모든 CE extension을 flat JSON으로 저장
    extensions    JSONB,
    -- 예: {"traceparent":"00-abc...", "partitionkey":"customer-42", "tenantid":"acme"}

    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);
```

relay는 `extensions` JSONB를 읽어 각 key-value를 `event.SetExtension(k, v)`로 설정하면 된다.

개별 컬럼 방식(`traceparent TEXT`, `partitionkey VARCHAR` 등)은 SQL 쿼리와 인덱싱에 유리하지만, extension이 추가될 때마다 마이그레이션이 필요하다. 팀 상황에 맞게 선택하면 된다.

### 3.3 Trace Context 전파

아웃박스 경계에서 trace context(`traceparent`, `tracestate`)도 소실된다. CloudEvents 분산 트레이싱 확장 스펙은 CE extension의 `traceparent`가 **전송의 시작 trace**를 담아야 하며, 각 hop의 trace는 프로토콜 헤더로 전달해야 한다고 정의한다. 즉 CE extension과 프로토콜 헤더에 서로 다른 `traceparent`가 공존한다.

구체적인 relay 구현(span 연결 방식, Debezium 연동 등)은 아웃박스 패턴 도입 시 세부적으로 논의할 예정이다.

---

## 4. 실전 예시: AWS EventBridge

> 참고: [Sending and receiving CloudEvents with Amazon EventBridge](https://aws.amazon.com/ko/blogs/compute/sending-and-receiving-cloudevents-with-amazon-eventbridge/)

EventBridge는 CloudEvents를 네이티브로 지원하지 않지만, 이벤트 봉투(envelope)의 필드가 CloudEvents 속성과 자연스럽게 대응된다.

### 4.1 필드 매핑

| CloudEvents | EventBridge | 비고 |
|---|---|---|
| `source` | `$.source` | |
| `type` | `$.detail-type` | |
| `id` | `$.id` | EventBridge가 자동 생성 |
| `time` | `$.time` | |
| `data` | `$.detail` | |
| `specversion` | — | Input Transformer에서 하드코딩 |
| `datacontenttype` | — | HTTP Content-Type 헤더로만 전달 |
| `subject`, `dataschema` | — | 네이티브 대응 필드 없음. 필요 시 `detail` 안에 포함 |

### 4.2 Input Transformer로 CloudEvent 구성하기

EventBridge가 API Destination으로 이벤트를 보낼 때, Input Transformer를 사용하여 CloudEvents Structured Mode JSON을 만든다.

**Input Path:**

```json
{
  "detail": "$.detail",
  "detail-type": "$.detail-type",
  "id": "$.id",
  "region": "$.region",
  "source": "$.source",
  "time": "$.time"
}
```

**Template:**

```json
{
  "specversion": "1.0",
  "id": <id>,
  "source": <source>,
  "type": <detail-type>,
  "time": <time>,
  "region": <region>,
  "data": <detail>
}
```

주의: `<detail>`에 **따옴표를 쓰면 안 된다**. `"data": "<detail>"`로 쓰면 EventBridge가 JSON 객체를 이스케이프된 문자열로 이중 직렬화한다.

```json
// ❌ "data": "<detail>"  → data가 문자열이 됨
{ "data": "{\"orderId\":\"12345\"}" }

// ✅ "data": <detail>    → data가 JSON 객체 그대로
{ "data": {"orderId": "12345"} }
```

API Destination의 헤더에 `Content-Type: application/cloudevents+json; charset=UTF-8`을 설정해야 한다. 이 커스텀 헤더 기능은 2024년 2월부터 지원된다.

### 4.3 제한사항

| 제한 | 설명 |
|---|---|
| **Structured Mode만 가능** | API Destination 헤더는 static value만 지원. 이벤트별로 `ce-type` 같은 동적 헤더를 설정할 수 없으므로 Binary Mode 불가 |
| **스키마 검증 없음** | EventBridge는 변환 결과가 유효한 CloudEvent인지 검증하지 않음 |
| **`specversion` 하드코딩** | Template에서 직접 `"1.0"`으로 넣어야 함 |

### 4.4 Double-envelope 패턴

EventBridge 네이티브 라우팅과 CloudEvents 준수를 동시에 달성하려면, 이벤트를 이중으로 감싼다:

```
외부 봉투: EventBridge 네이티브 (source, detail-type으로 Rule 라우팅)
내부 본문: CloudEvents JSON (detail 필드 안에 완전한 CE 구조)
```

```typescript
await eventBridge.putEvents({
  Entries: [{
    Source: "myapp.orders",              // EventBridge 라우팅용
    DetailType: "com.channel.order.created", // EventBridge 라우팅용
    Detail: JSON.stringify({
      specversion: "1.0",
      id: "evt-001",
      type: "com.channel.order.created",  // CE 준수용 (중복이지만 필요)
      source: "myapp.orders",
      time: "2025-03-07T10:00:00Z",
      datacontenttype: "application/json",
      data: { orderId: "12345", amount: 50000 }
    })
  }]
});
```

이렇게 하면 EventBridge Rule이 `source`와 `detail-type`으로 라우팅하면서, downstream 소비자는 `detail` 안의 완전한 CloudEvent을 받을 수 있다.
