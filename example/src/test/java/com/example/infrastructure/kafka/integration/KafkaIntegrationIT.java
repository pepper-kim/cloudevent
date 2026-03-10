package com.example.infrastructure.kafka.integration;

import com.example.infrastructure.cloudevent.CloudEventHeaders;
import com.example.infrastructure.cloudevent.CloudEventFactory;
import com.example.infrastructure.kafka.KafkaConfig;
import com.example.infrastructure.kafka.KafkaConfig.ContentMode;
import com.example.infrastructure.kafka.binary.KafkaBinaryProducerService;
import com.example.infrastructure.kafka.structured.KafkaStructuredProducerService;
import com.example.proto.SampleProtos.OrderEvent;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.protobuf.ProtoCloudEventData;
import io.cloudevents.protobuf.ProtobufFormat;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Testcontainers
class KafkaIntegrationIT {

    private static final String BINARY_TOPIC = "orders-binary";
    private static final String STRUCTURED_TOPIC = "orders-structured";
    private static final ProtobufFormat FORMAT = new ProtobufFormat();

    static Network network = Network.newNetwork();

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withNetwork(network)
            .withNetworkAliases("kafka");

    @Container
    @SuppressWarnings("resource")
    static GenericContainer<?> schemaRegistry = new GenericContainer<>(
            DockerImageName.parse("confluentinc/cp-schema-registry:7.6.0"))
            .withNetwork(network)
            .withExposedPorts(8081)
            .dependsOn(kafka)
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "kafka:9093")
            .waitingFor(Wait.forHttp("/subjects").forStatusCode(200));

    private static String bootstrapServers;
    private static String schemaRegistryUrl;
    private static CloudEventFactory factory;

    @BeforeAll
    static void createTopics() throws Exception {
        bootstrapServers = kafka.getBootstrapServers();
        schemaRegistryUrl = "http://" + schemaRegistry.getHost() + ":" +
                schemaRegistry.getMappedPort(8081);

        factory = new CloudEventFactory("orders-service");

        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.createTopics(List.of(
                    new NewTopic(BINARY_TOPIC, 1, (short) 1),
                    new NewTopic(STRUCTURED_TOPIC, 1, (short) 1)
            )).all().get();
        }
    }

    private static KafkaConfig createKafkaConfig() {
        return new KafkaConfig(bootstrapServers, schemaRegistryUrl, ContentMode.BINARY, "orders-service");
    }

    @Test
    @DisplayName("Binary 모드 end-to-end: KafkaBinaryProducerService로 send → consume → 검증")
    void binaryModeEndToEnd() throws Exception {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("IT-ORD-001")
                .setCustomerName("통합테스트")
                .setTotalAmount(75000.0)
                .addItems("모니터")
                .build();

        KafkaConfig config = createKafkaConfig();
        KafkaBinaryProducerService producerService = new KafkaBinaryProducerService(config, factory);
        try {
            producerService.send(BINARY_TOPIC, order.getOrderId(), order);
        } finally {
            producerService.stop();
        }

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "it-binary-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaProtobufDeserializer.class);
        consumerProps.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE,
                OrderEvent.class.getName());
        consumerProps.put("schema.registry.url", schemaRegistryUrl);

        try (Consumer<String, OrderEvent> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(BINARY_TOPIC));

            ConsumerRecords<String, OrderEvent> records = pollUntilRecords(consumer);
            assertThat(records.count()).isGreaterThanOrEqualTo(1);

            ConsumerRecord<String, OrderEvent> record = records.iterator().next();
            assertThat(record.value().getOrderId()).isEqualTo("IT-ORD-001");
            assertThat(record.value().getCustomerName()).isEqualTo("통합테스트");
            assertThat(record.value().getTotalAmount()).isEqualTo(75000.0);

            CloudEvent restoredCe = CloudEventHeaders.readFromHeaders(
                    record.headers(), record.value().toByteArray());
            assertThat(restoredCe.getType()).isEqualTo("com.example.OrderEvent");
            assertThat(restoredCe.getSource().toString()).isEqualTo("https://orders-service");
        }
    }

    @Test
    @DisplayName("Structured 모드 end-to-end: KafkaStructuredProducerService로 send → consume → 검증")
    void structuredModeEndToEnd() throws Exception {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("IT-ORD-002")
                .setCustomerName("구조화테스트")
                .setTotalAmount(120000.0)
                .addItems("태블릿")
                .build();

        KafkaConfig config = createKafkaConfig();
        KafkaStructuredProducerService producerService = new KafkaStructuredProducerService(config, factory);
        try {
            producerService.send(STRUCTURED_TOPIC, order.getOrderId(), order);
        } finally {
            producerService.stop();
        }

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "it-structured-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaProtobufDeserializer.class);
        consumerProps.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE,
                io.cloudevents.v1.proto.CloudEvent.class.getName());
        consumerProps.put("schema.registry.url", schemaRegistryUrl);

        try (Consumer<String, io.cloudevents.v1.proto.CloudEvent> consumer =
                     new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(STRUCTURED_TOPIC));

            ConsumerRecords<String, io.cloudevents.v1.proto.CloudEvent> records = pollUntilRecords(consumer);
            assertThat(records.count()).isGreaterThanOrEqualTo(1);

            ConsumerRecord<String, io.cloudevents.v1.proto.CloudEvent> record = records.iterator().next();
            CloudEvent restoredEvent = FORMAT.deserialize(record.value().toByteArray());

            assertThat(restoredEvent.getType()).isEqualTo("com.example.OrderEvent");

            CloudEventData data = restoredEvent.getData();
            assertThat(data).isInstanceOf(ProtoCloudEventData.class);
            OrderEvent restoredOrder = ((ProtoCloudEventData) data).getAny().unpack(OrderEvent.class);
            assertThat(restoredOrder.getOrderId()).isEqualTo("IT-ORD-002");
            assertThat(restoredOrder.getCustomerName()).isEqualTo("구조화테스트");
        }
    }

    @Test
    @DisplayName("Schema Registry에 스키마가 등록되었는지 확인")
    void schemaRegistration() throws Exception {
        OrderEvent order = OrderEvent.newBuilder().setOrderId("SR-CHECK").build();

        KafkaConfig config = createKafkaConfig();
        KafkaBinaryProducerService producerService = new KafkaBinaryProducerService(config, factory);
        try {
            producerService.send(BINARY_TOPIC, "sr-check", order);
        } finally {
            producerService.stop();
        }

        HttpClient httpClient = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(schemaRegistryUrl + "/subjects"))
                .GET()
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains(BINARY_TOPIC);
    }

    private <K, V> ConsumerRecords<K, V> pollUntilRecords(Consumer<K, V> consumer) {
        int maxAttempts = 30;
        for (int i = 0; i < maxAttempts; i++) {
            ConsumerRecords<K, V> records = consumer.poll(Duration.ofSeconds(1));
            if (!records.isEmpty()) {
                return records;
            }
        }
        throw new AssertionError("No records received within timeout");
    }
}
