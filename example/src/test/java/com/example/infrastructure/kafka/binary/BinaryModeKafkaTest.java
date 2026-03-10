package com.example.infrastructure.kafka.binary;

import com.example.infrastructure.cloudevent.CloudEventHeaders;
import com.example.infrastructure.cloudevent.CloudEventFactory;
import com.example.proto.SampleProtos.OrderEvent;
import io.cloudevents.CloudEvent;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.*;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class BinaryModeKafkaTest {

    private MockSchemaRegistryClient srClient;
    private KafkaProtobufSerializer<OrderEvent> serializer;
    private KafkaProtobufDeserializer<OrderEvent> deserializer;
    private CloudEventFactory factory;

    @BeforeEach
    void setUp() {
        srClient = new MockSchemaRegistryClient();

        Map<String, Object> serConfig = new HashMap<>();
        serConfig.put("schema.registry.url", "mock://test");
        serializer = new KafkaProtobufSerializer<>(srClient);
        serializer.configure(serConfig, false);

        Map<String, Object> deserConfig = new HashMap<>();
        deserConfig.put("schema.registry.url", "mock://test");
        deserConfig.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE,
                OrderEvent.class.getName());
        deserializer = new KafkaProtobufDeserializer<>(srClient);
        deserializer.configure(deserConfig, false);

        factory = new CloudEventFactory("orders-service");
    }

    @AfterEach
    void tearDown() {
        serializer.close();
        deserializer.close();
    }

    @Test
    @DisplayName("OrderEvent를 Confluent Serde로 직렬화/역직렬화할 수 있다")
    void serdeRoundTrip() {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-001")
                .setCustomerName("홍길동")
                .setTotalAmount(99000.50)
                .addItems("노트북")
                .addItems("마우스")
                .build();

        byte[] bytes = serializer.serialize("test-topic", order);
        assertThat(bytes).isNotNull().isNotEmpty();

        OrderEvent restored = deserializer.deserialize("test-topic", bytes);
        assertThat(restored.getOrderId()).isEqualTo("ORD-001");
        assertThat(restored.getCustomerName()).isEqualTo("홍길동");
        assertThat(restored.getTotalAmount()).isEqualTo(99000.50);
        assertThat(restored.getItemsList()).containsExactly("노트북", "마우스");
    }

    @Test
    @DisplayName("직렬화된 바이트에 Confluent wire format magic byte가 포함된다")
    void confluentWireFormat() {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-001")
                .build();

        byte[] bytes = serializer.serialize("test-topic", order);

        assertThat(bytes[0]).isEqualTo((byte) 0x00);
        assertThat(bytes.length).isGreaterThan(5);
    }

    @Test
    @DisplayName("CloudEventFactory로 생성된 CE 헤더를 Kafka 헤더로 쓰고 읽을 수 있다")
    void ceHeadersRoundTrip() {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-001")
                .setCustomerName("테스트")
                .build();
        CloudEvent original = factory.toCloudEvent(order);

        RecordHeaders headers = new RecordHeaders();
        CloudEventHeaders.writeToHeaders(original, headers);

        CloudEvent restored = CloudEventHeaders.readFromHeaders(headers, order.toByteArray());

        assertThat(restored.getId()).isEqualTo(original.getId());
        assertThat(restored.getType()).isEqualTo("com.example.OrderEvent");
        assertThat(restored.getSource().toString()).isEqualTo("https://orders-service");
        assertThat(restored.getDataContentType()).isEqualTo(original.getDataContentType());
    }

    @Test
    @DisplayName("Binary 모드 전체 라운드트립: Confluent Serde + CE 헤더")
    void fullBinaryRoundTrip() {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-002")
                .setCustomerName("김철수")
                .setTotalAmount(50000.0)
                .addItems("키보드")
                .build();
        CloudEvent originalCe = factory.toCloudEvent(order);

        byte[] valueBytes = serializer.serialize("test-topic", order);
        RecordHeaders headers = new RecordHeaders();
        CloudEventHeaders.writeToHeaders(originalCe, headers);

        OrderEvent restoredOrder = deserializer.deserialize("test-topic", valueBytes);
        CloudEvent restoredCe = CloudEventHeaders.readFromHeaders(headers, restoredOrder.toByteArray());

        assertThat(restoredOrder).isEqualTo(order);
        assertThat(restoredCe.getId()).isEqualTo(originalCe.getId());
        assertThat(restoredCe.getType()).isEqualTo("com.example.OrderEvent");
        assertThat(restoredCe.getSource().toString()).isEqualTo("https://orders-service");
    }

    @Test
    @DisplayName("null 데이터 직렬화 시 null을 반환한다")
    void serializeNull() {
        byte[] bytes = serializer.serialize("test-topic", null);
        assertThat(bytes).isNull();
    }
}
