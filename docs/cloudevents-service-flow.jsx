import { useState } from "react";

const COLORS = {
  bg: "#0a0e17",
  card: "#0d1420",
  border: "#1c2a3a",
  text: "#e0e6ed",
  muted: "#667788",
  dim: "#8899aa",
  accent: "#5dade2",
  domain: { bg: "#1a352018", border: "#2ecc71", text: "#2ecc71", label: "Domain Layer" },
  app: { bg: "#1a527618", border: "#3498db", text: "#3498db", label: "Application Layer" },
  infra: { bg: "#92221b18", border: "#e74c3c", text: "#e74c3c", label: "Infrastructure Layer" },
  core: "#e74c3c",
  ext: "#f1c40f",
  data: "#27ae60",
  proto: "#2980b9",
};

const mono = "'IBM Plex Mono', monospace";
const sans = "'IBM Plex Sans', 'Pretendard', sans-serif";

function Tag({ color, children }) {
  return (
    <span
      style={{
        fontSize: 10,
        padding: "1px 6px",
        borderRadius: 3,
        background: color + "20",
        color: color,
        fontFamily: mono,
        fontWeight: 500,
        whiteSpace: "nowrap",
      }}
    >
      {children}
    </span>
  );
}

function LayerBadge({ layer }) {
  const c = COLORS[layer];
  return (
    <div
      style={{
        fontSize: 10,
        fontWeight: 600,
        color: c.text,
        letterSpacing: 1.5,
        textTransform: "uppercase",
        fontFamily: mono,
        padding: "3px 8px",
        borderRadius: 4,
        background: c.bg,
        border: `1px solid ${c.border}40`,
        display: "inline-block",
      }}
    >
      {c.label}
    </div>
  );
}

function CodeBlock({ children }) {
  return (
    <pre
      style={{
        fontFamily: mono,
        fontSize: 11.5,
        lineHeight: 1.7,
        color: "#c8d6e0",
        margin: 0,
        padding: 12,
        borderRadius: 6,
        background: "#060a12",
        border: `1px solid ${COLORS.border}`,
        overflowX: "auto",
        whiteSpace: "pre",
        marginTop: 8,
      }}
    >
      {children}
    </pre>
  );
}

function ServiceBox({ name, subtitle, layers, isActive, onClick }) {
  return (
    <div
      onClick={onClick}
      style={{
        background: isActive ? `${COLORS.accent}08` : COLORS.card,
        border: `1.5px solid ${isActive ? COLORS.accent + "60" : COLORS.border}`,
        borderRadius: 10,
        padding: "14px 16px",
        cursor: "pointer",
        transition: "all 0.2s",
        minWidth: 160,
        textAlign: "center",
        position: "relative",
      }}
    >
      {isActive && (
        <div
          style={{
            position: "absolute",
            top: 0, left: 0, right: 0, height: 2,
            background: `linear-gradient(90deg, transparent, ${COLORS.accent}, transparent)`,
            borderRadius: "10px 10px 0 0",
          }}
        />
      )}
      <div style={{ fontSize: 14, fontWeight: 600, color: "#fff" }}>{name}</div>
      <div style={{ fontSize: 11, color: COLORS.muted, marginTop: 2 }}>{subtitle}</div>
      <div style={{ display: "flex", gap: 4, justifyContent: "center", marginTop: 8, flexWrap: "wrap" }}>
        {layers.map((l) => (
          <LayerBadge key={l} layer={l} />
        ))}
      </div>
    </div>
  );
}

export default function CloudEventsFlow() {
  const [mode, setMode] = useState("binary");
  const [activeStep, setActiveStep] = useState(null);

  const services = [
    { name: "ch-dropwizard", subtitle: "이벤트 발행 서비스", layers: ["domain", "app", "infra"] },
    { name: "cht-app-store", subtitle: "이벤트 중계/처리", layers: ["infra", "app", "domain"] },
    { name: "cht-front-alf", subtitle: "최종 소비 서비스", layers: ["infra", "app", "domain"] },
  ];

  const steps = [
    {
      service: 0, layer: "domain",
      title: "1. Domain Layer — 비즈니스 로직 실행",
      description: "도메인 레이어는 CloudEvents를 전혀 모른다. 순수한 도메인 이벤트 객체만 생성한다.",
      code: `// domain/order/event.go
// CloudEvents 의존성 없음 — 순수 도메인 모델

type OrderCreatedEvent struct {
    OrderID     string
    CustomerID  string
    Amount      int64
    Currency    string
    OccurredAt  time.Time
}

func NewOrderCreatedEvent(order *Order) OrderCreatedEvent {
    return OrderCreatedEvent{
        OrderID:    order.ID,
        CustomerID: order.CustomerID,
        Amount:     order.Amount,
        Currency:   order.Currency,
        OccurredAt: time.Now(),
    }
}`,
      coupling: "CloudEvents 의존성: 없음",
      couplingColor: COLORS.domain.text,
    },
    {
      service: 0, layer: "app",
      title: "2. Application Layer — 유스케이스 오케스트레이션",
      description: "애플리케이션 레이어는 비즈니스 로직 호출 후 EventPublisher 인터페이스를 통해 이벤트를 발행한다. CloudEvent의 구체적인 구조는 모른다.",
      code: `// application/order/service.go
// EventPublisher 인터페이스에만 의존 — CloudEvents 구현체 모름

type OrderService struct {
    repo      OrderRepository
    publisher EventPublisher   // 인터페이스
}

func (s *OrderService) CreateOrder(ctx context.Context, cmd CreateOrderCmd) error {
    // 1. 도메인 로직 실행
    order := domain.NewOrder(cmd.CustomerID, cmd.Items)
    if err := s.repo.Save(ctx, order); err != nil {
        return err
    }

    // 2. 도메인 이벤트 발행 — 이게 전부
    event := domain.NewOrderCreatedEvent(order)
    return s.publisher.Publish(ctx, event)
}

// application/port.go
// 포트(인터페이스) 정의 — 구현은 인프라 레이어에서

type EventPublisher interface {
    Publish(ctx context.Context, event any) error
}`,
      coupling: "CloudEvents 의존성: 없음 (인터페이스만 의존)",
      couplingColor: COLORS.app.text,
    },
    {
      service: 0, layer: "infra",
      title: "3. Infrastructure Layer — CloudEvent 구성 + HTTP 전송",
      description: "인프라 레이어에서만 CloudEvents를 알고 있다. 도메인 이벤트를 CloudEvent로 변환하고, extension attributes를 추가하며, 프로토콜 바인딩(HTTP)을 수행한다.",
      code: mode === "binary"
        ? `// infra/cloudevents/publisher.go
// 여기서만 CloudEvents SDK에 의존

func (p *HTTPPublisher) Publish(ctx context.Context, event any) error {
    // 도메인 이벤트 → CloudEvent 변환
    ce := cloudevents.NewEvent()

    // Layer 1: Core Attributes
    ce.SetSpecVersion("1.0")
    ce.SetType("com.channel.order.created")
    ce.SetSource("/ch-dropwizard/orders-service")
    ce.SetID(uuid.New().String())
    ce.SetTime(time.Now())

    // Layer 2: Extension Attributes (트레이싱 컨텍스트 전파)
    traceHeaders := map[string]string{}
    otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(traceHeaders))
    ce.SetExtension("traceparent", traceHeaders["traceparent"])
    ce.SetExtension("tracestate", traceHeaders["tracestate"])
    ce.SetExtension("partitionkey", orderEvent.CustomerID)

    // Layer 3: JSON 인코딩 (data 설정)
    ce.SetData(cloudevents.ApplicationJSON, event)

    // Layer 4: HTTP 바인딩 — Binary Mode
    // SDK가 자동으로 ce- 접두사 붙여서 HTTP 헤더에 매핑
    ctx = cloudevents.ContextWithTarget(ctx,
        "https://cht-app-store.internal/events")
    return p.client.Send(cloudevents.WithEncodingBinary(ctx), ce)
}`
        : `// infra/cloudevents/publisher.go
// 여기서만 CloudEvents SDK에 의존

func (p *HTTPPublisher) Publish(ctx context.Context, event any) error {
    ce := cloudevents.NewEvent()

    // Layer 1: Core Attributes
    ce.SetSpecVersion("1.0")
    ce.SetType("com.channel.order.created")
    ce.SetSource("/ch-dropwizard/orders-service")
    ce.SetID(uuid.New().String())
    ce.SetTime(time.Now())

    // Layer 2: Extension Attributes
    traceHeaders := map[string]string{}
    otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(traceHeaders))
    ce.SetExtension("traceparent", traceHeaders["traceparent"])
    ce.SetExtension("tracestate", traceHeaders["tracestate"])
    ce.SetExtension("partitionkey", orderEvent.CustomerID)

    // Layer 3: JSON 인코딩 (data 설정)
    ce.SetData(cloudevents.ApplicationJSON, event)

    // Layer 4: HTTP 바인딩 — Structured Mode
    // SDK가 전체를 하나의 JSON으로 본문에 넣음
    ctx = cloudevents.ContextWithTarget(ctx,
        "https://cht-app-store.internal/events")
    return p.client.Send(cloudevents.WithEncodingStructured(ctx), ce)
}`,
      coupling: "CloudEvents 의존성: 있음 (SDK, HTTP 바인딩)",
      couplingColor: COLORS.infra.text,
    },
    {
      service: "wire", layer: null,
      title: "4. HTTP 요청 — 네트워크 전송",
      description: mode === "binary"
        ? "Binary Mode: CloudEvents 속성은 ce-* HTTP 헤더에, data는 본문에 분리된다."
        : "Structured Mode: 전체가 하나의 JSON으로 본문에 들어간다.",
      code: mode === "binary"
        ? `POST /events HTTP/1.1
Host: cht-app-store.internal
Content-Type: application/json                          ── data의 타입

ce-specversion: 1.0                                     ── Core Attribute
ce-type: com.channel.order.created                      ── Core Attribute
ce-source: /ch-dropwizard/orders-service                ── Core Attribute
ce-id: a1b2c3d4-e5f6-7890-abcd-ef1234567890            ── Core Attribute
ce-time: 2025-03-07T10:00:00Z                           ── Core Attribute
ce-traceparent: 00-4bf92f3577b34da6-00f067aa0ba902b7-01 ── Extension
ce-tracestate: congo=t61rcWkgMzE                        ── Extension
ce-partitionkey: customer-42                             ── Extension

{
  "orderID": "order-12345",
  "customerID": "customer-42",
  "amount": 50000,
  "currency": "KRW",
  "occurredAt": "2025-03-07T10:00:00Z"
}`
        : `POST /events HTTP/1.1
Host: cht-app-store.internal
Content-Type: application/cloudevents+json               ── "이건 CloudEvent다"

{
  "specversion": "1.0",                                  ── Core Attribute
  "type": "com.channel.order.created",                   ── Core Attribute
  "source": "/ch-dropwizard/orders-service",             ── Core Attribute
  "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",         ── Core Attribute
  "time": "2025-03-07T10:00:00Z",                        ── Core Attribute
  "traceparent": "00-4bf92f3577b34da6-00f067aa0ba902b7-01",  ── Extension
  "tracestate": "congo=t61rcWkgMzE",                     ── Extension
  "partitionkey": "customer-42",                          ── Extension
  "datacontenttype": "application/json",
  "data": {
    "orderID": "order-12345",
    "customerID": "customer-42",
    "amount": 50000,
    "currency": "KRW",
    "occurredAt": "2025-03-07T10:00:00Z"
  }
}`,
      coupling: null,
      couplingColor: null,
    },
    {
      service: 1, layer: "infra",
      title: "5. Infrastructure Layer — CloudEvent 수신 + 역직렬화",
      description: "cht-app-store의 인프라 레이어가 HTTP 요청에서 CloudEvent를 파싱하고, 도메인 이벤트로 역변환한다.",
      code: `// infra/cloudevents/handler.go (cht-app-store)
// CloudEvents SDK로 수신 → 도메인 이벤트로 변환

func (h *EventHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
    // SDK가 Binary/Structured 자동 감지하여 파싱
    event, err := cloudevents.NewEventFromHTTPRequest(r)

    // Extension Attributes에서 트레이싱 컨텍스트 복원
    traceparent, _ := event.Extensions()["traceparent"].(string)
    carrier := propagation.MapCarrier{"traceparent": traceparent}
    ctx := otel.GetTextMapPropagator().Extract(r.Context(), carrier)

    // CloudEvent → 도메인 이벤트 역변환
    var orderEvent domain.OrderCreatedEvent
    event.DataAs(&orderEvent)

    // Application Layer로 위임 (도메인 이벤트만 전달)
    h.appService.HandleOrderCreated(ctx, orderEvent)
}`,
      coupling: "CloudEvents 의존성: 있음 (SDK, HTTP 바인딩)",
      couplingColor: COLORS.infra.text,
    },
    {
      service: 1, layer: "app",
      title: "6. Application Layer — 비즈니스 로직 처리 + 재발행",
      description: "CloudEvent를 모른 채 도메인 이벤트만 받아 처리하고, 필요 시 다른 이벤트를 발행한다.",
      code: `// application/appstore/service.go

func (s *AppStoreService) HandleOrderCreated(
    ctx context.Context, event domain.OrderCreatedEvent,
) error {
    // 비즈니스 로직 수행
    notification := domain.NewOrderNotification(event)

    // 다음 서비스로 이벤트 재발행 — 역시 인터페이스만 호출
    return s.publisher.Publish(ctx, notification)
    // → 인프라 레이어가 다시 CloudEvent로 변환하여
    //   cht-front-alf로 HTTP 전송
}`,
      coupling: "CloudEvents 의존성: 없음",
      couplingColor: COLORS.app.text,
    },
    {
      service: 2, layer: "infra",
      title: "7. Infrastructure Layer — 최종 수신",
      description: "cht-front-alf의 인프라 레이어가 CloudEvent를 수신하고 도메인 이벤트로 변환한다.",
      code: `// infra/cloudevents/handler.go (cht-front-alf)

func (h *FrontHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
    event, _ := cloudevents.NewEventFromHTTPRequest(r)

    // 트레이싱 컨텍스트 복원 — 원래 ch-dropwizard의 trace와 연결됨!
    traceparent, _ := event.Extensions()["traceparent"].(string)
    carrier := propagation.MapCarrier{"traceparent": traceparent}
    ctx := otel.GetTextMapPropagator().Extract(r.Context(), carrier)

    var notification domain.OrderNotification
    event.DataAs(&notification)

    h.appService.HandleNotification(ctx, notification)
}`,
      coupling: "CloudEvents 의존성: 있음 (SDK, HTTP 바인딩)",
      couplingColor: COLORS.infra.text,
    },
    {
      service: 2, layer: "domain",
      title: "8. Domain Layer — 최종 처리",
      description: "도메인 레이어는 끝까지 CloudEvents를 모른다. 순수한 도메인 이벤트만 받아서 처리한다.",
      code: `// domain/notification/service.go

func (s *NotificationService) Process(
    notification OrderNotification,
) error {
    // CloudEvents? 그런 거 모름
    // 그냥 도메인 로직만 수행
    return s.sender.SendPush(
        notification.CustomerID,
        fmt.Sprintf("주문 %s이 완료되었습니다", notification.OrderID),
    )
}`,
      coupling: "CloudEvents 의존성: 없음",
      couplingColor: COLORS.domain.text,
    },
  ];

  return (
    <div
      style={{
        minHeight: "100vh",
        background: COLORS.bg,
        color: COLORS.text,
        fontFamily: sans,
        padding: "28px 20px",
        boxSizing: "border-box",
      }}
    >
      <link
        href="https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@300;400;500;600;700&family=IBM+Plex+Mono:wght@400;500&display=swap"
        rel="stylesheet"
      />

      {/* Header */}
      <div style={{ maxWidth: 960, margin: "0 auto 24px" }}>
        <div style={{ fontSize: 11, fontWeight: 600, letterSpacing: 3, color: COLORS.accent, textTransform: "uppercase", marginBottom: 6, fontFamily: mono }}>
          Channel.io CloudEvents
        </div>
        <h1 style={{ fontSize: 24, fontWeight: 700, margin: "0 0 6px", color: "#fff", lineHeight: 1.3 }}>
          실제 서비스 간 데이터 흐름
        </h1>
        <p style={{ fontSize: 13, color: COLORS.dim, margin: 0, lineHeight: 1.6 }}>
          ch-dropwizard → cht-app-store → cht-front-alf로 이벤트가 HTTP를 통해 전달되는 과정.
          각 단계를 클릭하면 코드와 계층별 CloudEvents 의존성을 확인할 수 있다.
        </p>
      </div>

      {/* Mode Toggle */}
      <div style={{ maxWidth: 960, margin: "0 auto 20px", display: "flex", gap: 8 }}>
        {[
          { key: "binary", label: "Binary Mode" },
          { key: "structured", label: "Structured Mode" },
        ].map((m) => (
          <button
            key={m.key}
            onClick={() => { setMode(m.key); setActiveStep(null); }}
            style={{
              padding: "7px 18px",
              borderRadius: 6,
              border: `1px solid ${mode === m.key ? COLORS.accent : COLORS.border}`,
              background: mode === m.key ? COLORS.accent + "10" : "transparent",
              color: mode === m.key ? COLORS.accent : COLORS.muted,
              fontSize: 12,
              fontWeight: 500,
              cursor: "pointer",
              fontFamily: mono,
              transition: "all 0.2s",
            }}
          >
            {m.label}
          </button>
        ))}
      </div>

      {/* Service Flow Diagram */}
      <div style={{ maxWidth: 960, margin: "0 auto 20px" }}>
        <div style={{ display: "flex", alignItems: "center", justifyContent: "center", gap: 0, overflowX: "auto", padding: "4px 0" }}>
          {services.map((svc, i) => (
            <div key={i} style={{ display: "flex", alignItems: "center" }}>
              <ServiceBox
                name={svc.name}
                subtitle={svc.subtitle}
                layers={svc.layers}
                isActive={false}
                onClick={() => {}}
              />
              {i < services.length - 1 && (
                <div style={{ display: "flex", flexDirection: "column", alignItems: "center", padding: "0 10px" }}>
                  <span style={{ fontSize: 10, color: COLORS.muted, fontFamily: mono, marginBottom: 2 }}>HTTP</span>
                  <span style={{ color: "#334455", fontSize: 22 }}>→</span>
                  <span style={{ fontSize: 9, color: COLORS.muted, fontFamily: mono, marginTop: 2 }}>
                    {mode === "binary" ? "ce-* headers" : "cloudevents+json"}
                  </span>
                </div>
              )}
            </div>
          ))}
        </div>
      </div>

      {/* Coupling Legend */}
      <div style={{ maxWidth: 960, margin: "0 auto 20px" }}>
        <div
          style={{
            background: COLORS.card,
            border: `1px solid ${COLORS.border}`,
            borderRadius: 8,
            padding: "10px 16px",
            display: "flex",
            gap: 20,
            alignItems: "center",
            flexWrap: "wrap",
          }}
        >
          <span style={{ fontSize: 11, color: COLORS.muted, fontWeight: 600, fontFamily: mono }}>
            CloudEvents 의존성:
          </span>
          {[
            { c: COLORS.domain.text, t: "Domain — 없음" },
            { c: COLORS.app.text, t: "Application — 없음 (인터페이스만)" },
            { c: COLORS.infra.text, t: "Infrastructure — 있음 (SDK)" },
          ].map((item) => (
            <div key={item.t} style={{ display: "flex", alignItems: "center", gap: 6 }}>
              <div style={{ width: 8, height: 8, borderRadius: 2, background: item.c }} />
              <span style={{ fontSize: 11, color: item.c }}>{item.t}</span>
            </div>
          ))}
        </div>
      </div>

      {/* Step Timeline */}
      <div style={{ maxWidth: 960, margin: "0 auto" }}>
        <div style={{ fontSize: 11, fontWeight: 600, letterSpacing: 2, color: COLORS.accent, textTransform: "uppercase", marginBottom: 12, fontFamily: mono }}>
          단계별 흐름 — 클릭하여 상세 보기
        </div>

        <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
          {steps.map((step, i) => {
            const isActive = activeStep === i;
            const isWire = step.service === "wire";
            const layerColor = isWire ? COLORS.proto : COLORS[step.layer]?.border || COLORS.muted;

            return (
              <div key={i}>
                <div
                  onClick={() => setActiveStep(isActive ? null : i)}
                  style={{
                    background: isActive ? `${layerColor}12` : COLORS.card,
                    border: `1px solid ${isActive ? layerColor + "50" : COLORS.border}`,
                    borderRadius: isActive ? "8px 8px 0 0" : 8,
                    padding: "10px 14px",
                    cursor: "pointer",
                    transition: "all 0.2s",
                    display: "flex",
                    alignItems: "center",
                    gap: 12,
                  }}
                >
                  <div
                    style={{
                      width: 28, height: 28,
                      borderRadius: 6,
                      background: `${layerColor}20`,
                      border: `1px solid ${layerColor}40`,
                      display: "flex", alignItems: "center", justifyContent: "center",
                      fontSize: 12, fontWeight: 600, color: layerColor,
                      fontFamily: mono, flexShrink: 0,
                    }}
                  >
                    {i + 1}
                  </div>

                  <div style={{ flex: 1, minWidth: 0 }}>
                    <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                      <span style={{ fontSize: 13, fontWeight: 600, color: "#fff" }}>{step.title}</span>
                      {!isWire && <LayerBadge layer={step.layer} />}
                      {isWire && <Tag color={COLORS.proto}>{mode === "binary" ? "Binary Mode" : "Structured Mode"}</Tag>}
                      {!isWire && (
                        <Tag color={COLORS.muted}>{services[step.service]?.name}</Tag>
                      )}
                    </div>
                    <div style={{ fontSize: 12, color: COLORS.dim, marginTop: 3, lineHeight: 1.5 }}>
                      {step.description}
                    </div>
                  </div>

                  <div
                    style={{
                      fontSize: 16, color: layerColor,
                      opacity: isActive ? 1 : 0.3,
                      transition: "all 0.2s",
                      transform: isActive ? "rotate(90deg)" : "rotate(0deg)",
                      flexShrink: 0,
                    }}
                  >
                    ▸
                  </div>
                </div>

                {isActive && (
                  <div
                    style={{
                      background: `${layerColor}06`,
                      border: `1px solid ${layerColor}25`,
                      borderTop: "none",
                      borderRadius: "0 0 8px 8px",
                      padding: 16,
                    }}
                  >
                    <CodeBlock>{step.code}</CodeBlock>

                    {step.coupling && (
                      <div
                        style={{
                          marginTop: 12,
                          padding: "8px 12px",
                          background: `${step.couplingColor}10`,
                          border: `1px solid ${step.couplingColor}30`,
                          borderRadius: 6,
                          fontSize: 12,
                          color: step.couplingColor,
                          fontWeight: 500,
                          fontFamily: mono,
                        }}
                      >
                        {step.coupling}
                      </div>
                    )}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      </div>

      {/* Key Insight */}
      <div style={{ maxWidth: 960, margin: "24px auto 0" }}>
        <div
          style={{
            background: COLORS.card,
            border: `1px solid ${COLORS.border}`,
            borderRadius: 10,
            padding: 20,
          }}
        >
          <div style={{ fontSize: 11, fontWeight: 600, letterSpacing: 2, color: COLORS.accent, textTransform: "uppercase", marginBottom: 10, fontFamily: mono }}>
            핵심 설계 원칙
          </div>

          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12 }}>
            <div style={{ padding: 14, background: `${COLORS.domain.border}08`, border: `1px solid ${COLORS.domain.border}20`, borderRadius: 8 }}>
              <div style={{ fontSize: 12, fontWeight: 600, color: COLORS.domain.text, marginBottom: 6 }}>
                Domain Layer — CloudEvents 무관
              </div>
              <div style={{ fontSize: 12, color: COLORS.dim, lineHeight: 1.6 }}>
                순수한 도메인 이벤트 객체만 다룬다. CloudEvents SDK에 대한 의존이 전혀 없으므로, 이벤트 전송 방식이 바뀌어도(HTTP → Kafka 등) 도메인 코드는 변경되지 않는다.
              </div>
            </div>

            <div style={{ padding: 14, background: `${COLORS.app.border}08`, border: `1px solid ${COLORS.app.border}20`, borderRadius: 8 }}>
              <div style={{ fontSize: 12, fontWeight: 600, color: COLORS.app.text, marginBottom: 6 }}>
                Application Layer — 인터페이스만 의존
              </div>
              <div style={{ fontSize: 12, color: COLORS.dim, lineHeight: 1.6 }}>
                EventPublisher 인터페이스의 Publish() 메서드만 호출한다. 구현체가 CloudEvents로 감싸서 HTTP로 보내든, Kafka에 넣든 Application Layer는 모른다.
              </div>
            </div>

            <div style={{ padding: 14, background: `${COLORS.infra.border}08`, border: `1px solid ${COLORS.infra.border}20`, borderRadius: 8, gridColumn: "1 / -1" }}>
              <div style={{ fontSize: 12, fontWeight: 600, color: COLORS.infra.text, marginBottom: 6 }}>
                Infrastructure Layer — CloudEvents의 유일한 거주지
              </div>
              <div style={{ fontSize: 12, color: COLORS.dim, lineHeight: 1.6 }}>
                CloudEvents SDK, HTTP 바인딩, Extension Attributes(traceparent 등) 주입 모두 이 레이어에서만 발생한다. 발행 측은 도메인 이벤트 → CloudEvent 변환을, 수신 측은 CloudEvent → 도메인 이벤트 역변환을 담당한다. Binary/Structured Mode 전환도 이 레이어의 설정만 바꾸면 된다.
              </div>
            </div>
          </div>

          <div style={{ marginTop: 14, padding: "10px 14px", background: "#060a12", border: `1px solid ${COLORS.border}`, borderRadius: 6 }}>
            <pre style={{ fontFamily: mono, fontSize: 11, color: COLORS.dim, margin: 0, lineHeight: 1.7, whiteSpace: "pre" }}>
{`의존성 방향 (모든 서비스 동일):

  Domain Layer         ← 순수 도메인 이벤트 객체
       ↑ 의존 안 함
  Application Layer    ← EventPublisher 인터페이스만 의존
       ↑ 의존 안 함
  Infrastructure Layer ← CloudEvents SDK, HTTP Client, OTel SDK
       ↑
  CloudEvents 의존성은 여기에만 존재`}
            </pre>
          </div>
        </div>
      </div>
    </div>
  );
}
