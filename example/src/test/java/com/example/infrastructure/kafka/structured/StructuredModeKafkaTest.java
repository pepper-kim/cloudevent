package com.example.infrastructure.kafka.structured;

import com.example.infrastructure.cloudevent.CloudEventFactory;
import com.example.proto.SampleProtos.OrderEvent;
import com.google.protobuf.Any;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.protobuf.ProtoCloudEventData;
import io.cloudevents.protobuf.ProtobufFormat;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.junit.jupiter.api.*;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class StructuredModeKafkaTest {

    private static final ProtobufFormat FORMAT = new ProtobufFormat();

    private MockSchemaRegistryClient srClient;
    private KafkaProtobufSerializer<io.cloudevents.v1.proto.CloudEvent> serializer;
    private KafkaProtobufDeserializer<io.cloudevents.v1.proto.CloudEvent> deserializer;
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
                io.cloudevents.v1.proto.CloudEvent.class.getName());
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
    @DisplayName("CloudEvent를 proto CE로 변환하고 Confluent Serde로 라운드트립할 수 있다")
    void protoCloudEventSerdeRoundTrip() throws Exception {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-001")
                .setCustomerName("홍길동")
                .setTotalAmount(99000.50)
                .addItems("노트북")
                .build();
        CloudEvent cloudEvent = factory.toCloudEvent(order);

        byte[] ceBytes = FORMAT.serialize(cloudEvent);
        io.cloudevents.v1.proto.CloudEvent protoCe =
                io.cloudevents.v1.proto.CloudEvent.parseFrom(ceBytes);

        byte[] kafkaBytes = serializer.serialize("test-topic", protoCe);
        assertThat(kafkaBytes).isNotNull().isNotEmpty();
        assertThat(kafkaBytes[0]).isEqualTo((byte) 0x00);

        io.cloudevents.v1.proto.CloudEvent restoredProto =
                deserializer.deserialize("test-topic", kafkaBytes);

        CloudEvent restoredEvent = FORMAT.deserialize(restoredProto.toByteArray());

        assertThat(restoredEvent.getId()).isEqualTo(cloudEvent.getId());
        assertThat(restoredEvent.getType()).isEqualTo("com.example.OrderEvent");
        assertThat(restoredEvent.getSource().toString()).isEqualTo("https://orders-service");
    }

    @Test
    @DisplayName("Structured 모드에서 Protobuf 페이로드가 보존된다")
    void protobufPayloadPreserved() throws Exception {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-002")
                .setCustomerName("김철수")
                .setTotalAmount(50000.0)
                .addItems("마우스")
                .addItems("키보드")
                .build();
        CloudEvent cloudEvent = factory.toCloudEvent(order);

        byte[] ceBytes = FORMAT.serialize(cloudEvent);
        io.cloudevents.v1.proto.CloudEvent protoCe =
                io.cloudevents.v1.proto.CloudEvent.parseFrom(ceBytes);

        byte[] kafkaBytes = serializer.serialize("test-topic", protoCe);
        io.cloudevents.v1.proto.CloudEvent restoredProto =
                deserializer.deserialize("test-topic", kafkaBytes);

        CloudEvent restoredEvent = FORMAT.deserialize(restoredProto.toByteArray());

        CloudEventData data = restoredEvent.getData();
        assertThat(data).isInstanceOf(ProtoCloudEventData.class);

        ProtoCloudEventData protoData = (ProtoCloudEventData) data;
        Any any = protoData.getAny();
        assertThat(any.is(OrderEvent.class)).isTrue();

        OrderEvent restoredOrder = any.unpack(OrderEvent.class);
        assertThat(restoredOrder.getOrderId()).isEqualTo("ORD-002");
        assertThat(restoredOrder.getCustomerName()).isEqualTo("김철수");
        assertThat(restoredOrder.getTotalAmount()).isEqualTo(50000.0);
        assertThat(restoredOrder.getItemsList()).containsExactly("마우스", "키보드");
    }

    @Test
    @DisplayName("CE 메타데이터(id, type, source)가 Structured 모드에서 보존된다")
    void ceMetadataPreserved() throws Exception {
        OrderEvent order = OrderEvent.newBuilder().setOrderId("ORD-003").build();
        CloudEvent cloudEvent = factory.toCloudEvent(order);

        byte[] ceBytes = FORMAT.serialize(cloudEvent);
        io.cloudevents.v1.proto.CloudEvent protoCe =
                io.cloudevents.v1.proto.CloudEvent.parseFrom(ceBytes);

        byte[] kafkaBytes = serializer.serialize("test-topic", protoCe);
        io.cloudevents.v1.proto.CloudEvent restoredProto =
                deserializer.deserialize("test-topic", kafkaBytes);

        CloudEvent restoredEvent = FORMAT.deserialize(restoredProto.toByteArray());

        assertThat(restoredEvent.getSpecVersion().toString()).isEqualTo("1.0");
        assertThat(restoredEvent.getId()).isEqualTo(cloudEvent.getId());
        assertThat(restoredEvent.getType()).isEqualTo("com.example.OrderEvent");
        assertThat(restoredEvent.getSource().toString()).isEqualTo("https://orders-service");
    }

    @Test
    @DisplayName("Binary와 Structured 모드는 같은 이벤트를 다르게 직렬화한다")
    void binaryVsStructuredDifferentWireFormat() throws Exception {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-COMPARE")
                .setCustomerName("비교테스트")
                .build();
        CloudEvent cloudEvent = factory.toCloudEvent(order);

        MockSchemaRegistryClient binarySrClient = new MockSchemaRegistryClient();
        KafkaProtobufSerializer<OrderEvent> binarySerializer = new KafkaProtobufSerializer<>(binarySrClient);
        binarySerializer.configure(Map.of("schema.registry.url", "mock://binary"), false);
        byte[] binaryBytes = binarySerializer.serialize("test-topic", order);
        binarySerializer.close();

        byte[] ceBytes = FORMAT.serialize(cloudEvent);
        io.cloudevents.v1.proto.CloudEvent protoCe =
                io.cloudevents.v1.proto.CloudEvent.parseFrom(ceBytes);
        byte[] structuredBytes = serializer.serialize("test-topic", protoCe);

        assertThat(binaryBytes).isNotEqualTo(structuredBytes);
        assertThat(structuredBytes.length).isGreaterThan(binaryBytes.length);
    }
}
