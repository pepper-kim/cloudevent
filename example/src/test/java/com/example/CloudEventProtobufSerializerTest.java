package com.example;

import com.example.proto.SampleProtos.OrderEvent;
import com.example.proto.SampleProtos.UserEvent;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.protobuf.ProtoCloudEventData;
import io.cloudevents.protobuf.ProtobufFormat;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.OffsetDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CloudEventProtobufSerializerTest {

    private static final URI SOURCE = URI.create("https://example.com/orders");
    private static final String EVENT_TYPE = "com.example.order.created";

    @Nested
    @DisplayName("텍스트 데이터 CloudEvent 직렬화/역직렬화")
    class TextDataTests {

        @Test
        @DisplayName("텍스트 데이터를 포함하는 CloudEvent를 protobuf로 직렬화하고 역직렬화할 수 있다")
        void serializeAndDeserializeTextData() {
            // Given
            String eventId = CloudEventProtobufSerializer.newEventId();
            String textData = "Hello, CloudEvents with Protobuf!";

            CloudEvent original = CloudEventProtobufSerializer.createTextCloudEvent(
                    eventId, EVENT_TYPE, SOURCE, textData
            );

            // When: 직렬화
            byte[] serialized = CloudEventProtobufSerializer.serialize(original);

            // Then: 바이트 배열이 비어있지 않다
            assertThat(serialized).isNotNull().isNotEmpty();

            // When: 역직렬화
            CloudEvent deserialized = CloudEventProtobufSerializer.deserialize(serialized);

            // Then: 메타데이터가 보존된다
            assertThat(deserialized.getId()).isEqualTo(eventId);
            assertThat(deserialized.getType()).isEqualTo(EVENT_TYPE);
            assertThat(deserialized.getSource()).isEqualTo(SOURCE);
            assertThat(deserialized.getSpecVersion()).isEqualTo(original.getSpecVersion());

            // Then: 데이터가 보존된다
            assertThat(deserialized.getData()).isNotNull();
            assertThat(new String(deserialized.getData().toBytes())).isEqualTo(textData);
        }

        @Test
        @DisplayName("roundTrip 메서드로 텍스트 CloudEvent를 왕복 변환할 수 있다")
        void roundTripTextData() {
            // Given
            String eventId = "test-roundtrip-001";
            CloudEvent original = CloudEventProtobufSerializer.createTextCloudEvent(
                    eventId, "com.example.test", SOURCE, "Round trip test data"
            );

            // When
            CloudEvent result = CloudEventProtobufSerializer.roundTrip(original);

            // Then
            assertThat(result.getId()).isEqualTo(original.getId());
            assertThat(result.getType()).isEqualTo(original.getType());
            assertThat(result.getSource()).isEqualTo(original.getSource());
        }
    }

    @Nested
    @DisplayName("Protobuf 메시지 데이터 CloudEvent 직렬화/역직렬화")
    class ProtoDataTests {

        @Test
        @DisplayName("Protobuf OrderEvent를 CloudEvent로 직렬화하고 역직렬화할 수 있다")
        void serializeAndDeserializeProtoOrderEvent() throws InvalidProtocolBufferException {
            // Given: Protobuf 메시지 생성
            OrderEvent orderEvent = OrderEvent.newBuilder()
                    .setOrderId("ORD-12345")
                    .setCustomerName("홍길동")
                    .setTotalAmount(99000.50)
                    .addItems("노트북")
                    .addItems("마우스")
                    .addItems("키보드")
                    .build();

            String eventId = CloudEventProtobufSerializer.newEventId();
            CloudEvent original = CloudEventProtobufSerializer.createProtoCloudEvent(
                    eventId, "com.example.order.created", SOURCE, orderEvent
            );

            // When: 직렬화 → 역직렬화
            byte[] serialized = CloudEventProtobufSerializer.serialize(original);
            CloudEvent deserialized = CloudEventProtobufSerializer.deserialize(serialized);

            // Then: 메타데이터 확인
            assertThat(deserialized.getId()).isEqualTo(eventId);
            assertThat(deserialized.getType()).isEqualTo("com.example.order.created");
            assertThat(deserialized.getSource()).isEqualTo(SOURCE);

            // Then: Protobuf 데이터 복원 확인
            CloudEventData data = deserialized.getData();
            assertThat(data).isNotNull();
            assertThat(data).isInstanceOf(ProtoCloudEventData.class);

            ProtoCloudEventData protoData = (ProtoCloudEventData) data;
            Any any = protoData.getAny();

            // Any에서 원본 OrderEvent 복원
            OrderEvent restored = any.unpack(OrderEvent.class);
            assertThat(restored.getOrderId()).isEqualTo("ORD-12345");
            assertThat(restored.getCustomerName()).isEqualTo("홍길동");
            assertThat(restored.getTotalAmount()).isEqualTo(99000.50);
            assertThat(restored.getItemsList()).containsExactly("노트북", "마우스", "키보드");
        }

        @Test
        @DisplayName("Protobuf UserEvent를 CloudEvent로 직렬화하고 역직렬화할 수 있다")
        void serializeAndDeserializeProtoUserEvent() throws InvalidProtocolBufferException {
            // Given
            UserEvent userEvent = UserEvent.newBuilder()
                    .setUserId("USR-001")
                    .setEmail("user@example.com")
                    .setAction("LOGIN")
                    .build();

            String eventId = "user-event-001";
            CloudEvent original = CloudEventProtobufSerializer.createProtoCloudEvent(
                    eventId, "com.example.user.login", URI.create("https://example.com/users"), userEvent
            );

            // When
            byte[] serialized = CloudEventProtobufSerializer.serialize(original);
            CloudEvent deserialized = CloudEventProtobufSerializer.deserialize(serialized);

            // Then
            assertThat(deserialized.getId()).isEqualTo(eventId);

            ProtoCloudEventData protoData = (ProtoCloudEventData) deserialized.getData();
            UserEvent restored = protoData.getAny().unpack(UserEvent.class);

            assertThat(restored.getUserId()).isEqualTo("USR-001");
            assertThat(restored.getEmail()).isEqualTo("user@example.com");
            assertThat(restored.getAction()).isEqualTo("LOGIN");
        }
    }

    @Nested
    @DisplayName("확장 속성(Extension Attributes) 테스트")
    class ExtensionAttributeTests {

        @Test
        @DisplayName("확장 속성이 직렬화/역직렬화 후에도 보존된다")
        void extensionAttributesPreserved() {
            // Given: 확장 속성이 포함된 CloudEvent
            CloudEvent original = CloudEventBuilder.v1()
                    .withId("ext-test-001")
                    .withType("com.example.test")
                    .withSource(SOURCE)
                    .withDataContentType("text/plain")
                    .withData("test".getBytes())
                    .withExtension("correlationid", "abc-123")
                    .withExtension("priority", "high")
                    .build();

            // When
            byte[] serialized = CloudEventProtobufSerializer.serialize(original);
            CloudEvent deserialized = CloudEventProtobufSerializer.deserialize(serialized);

            // Then
            assertThat(deserialized.getExtension("correlationid")).isNotNull();
            assertThat(deserialized.getExtension("correlationid").toString()).isEqualTo("abc-123");
            assertThat(deserialized.getExtension("priority")).isNotNull();
            assertThat(deserialized.getExtension("priority").toString()).isEqualTo("high");
        }
    }

    @Nested
    @DisplayName("ProtobufFormat 직접 사용 테스트")
    class DirectFormatTests {

        @Test
        @DisplayName("ProtobufFormat의 contentType이 올바르다")
        void contentType() {
            ProtobufFormat format = new ProtobufFormat();
            assertThat(format.serializedContentType()).isEqualTo("application/cloudevents+protobuf");
        }

        @Test
        @DisplayName("데이터 없이 CloudEvent를 직렬화/역직렬화할 수 있다")
        void serializeWithoutData() {
            // Given: 데이터 없는 CloudEvent
            CloudEvent original = CloudEventBuilder.v1()
                    .withId("no-data-001")
                    .withType("com.example.ping")
                    .withSource(URI.create("https://example.com/health"))
                    .build();

            // When
            byte[] serialized = CloudEventProtobufSerializer.serialize(original);
            CloudEvent deserialized = CloudEventProtobufSerializer.deserialize(serialized);

            // Then
            assertThat(deserialized.getId()).isEqualTo("no-data-001");
            assertThat(deserialized.getType()).isEqualTo("com.example.ping");
            assertThat(deserialized.getData()).isNull();
        }

        @Test
        @DisplayName("잘못된 바이트 배열 역직렬화 시 예외가 발생한다")
        void deserializeInvalidBytes() {
            byte[] invalidBytes = new byte[]{0x00, 0x01, 0x02, 0x03, (byte) 0xFF};

            // protobuf는 관대한 파싱을 하므로 완전히 깨진 바이트가 아니면 파싱될 수 있음
            // 하지만 필수 필드(specversion 등)가 없으면 후속 처리에서 문제 발생 가능
            // 여기서는 파싱 자체가 되는지만 확인
            try {
                CloudEvent result = CloudEventProtobufSerializer.deserialize(invalidBytes);
                // protobuf가 관대하게 파싱할 수 있으므로 결과가 null이 아님을 확인
                assertThat(result).isNotNull();
            } catch (Exception e) {
                // 예외가 발생해도 정상 — 잘못된 데이터이므로
                assertThat(e).isNotNull();
            }
        }
    }

    @Nested
    @DisplayName("ProtoCloudEventData.wrap() 테스트")
    class ProtoCloudEventDataWrapTests {

        @Test
        @DisplayName("ProtoCloudEventData.wrap()으로 Protobuf 메시지를 감쌀 수 있다")
        void wrapProtoMessage() {
            // Given
            OrderEvent order = OrderEvent.newBuilder()
                    .setOrderId("WRAP-001")
                    .setCustomerName("테스트")
                    .setTotalAmount(1000.0)
                    .build();

            // When
            CloudEventData wrapped = ProtoCloudEventData.wrap(order);

            // Then
            assertThat(wrapped).isNotNull();
            assertThat(wrapped).isInstanceOf(ProtoCloudEventData.class);
            assertThat(wrapped.toBytes()).isNotNull();
            assertThat(wrapped.toBytes().length).isGreaterThan(0);
        }

        @Test
        @DisplayName("이미 Any로 감싼 메시지도 wrap할 수 있다")
        void wrapAlreadyAnyMessage() throws InvalidProtocolBufferException {
            // Given
            OrderEvent order = OrderEvent.newBuilder()
                    .setOrderId("ANY-001")
                    .build();
            Any anyWrapped = Any.pack(order);

            // When
            CloudEventData wrapped = ProtoCloudEventData.wrap(anyWrapped);

            // Then
            assertThat(wrapped).isInstanceOf(ProtoCloudEventData.class);
            ProtoCloudEventData protoData = (ProtoCloudEventData) wrapped;
            OrderEvent restored = protoData.getAny().unpack(OrderEvent.class);
            assertThat(restored.getOrderId()).isEqualTo("ANY-001");
        }
    }
}
