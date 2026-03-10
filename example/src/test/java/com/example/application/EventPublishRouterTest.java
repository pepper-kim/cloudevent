package com.example.application;

import com.example.infrastructure.kafka.KafkaProducerSendResult;
import com.example.infrastructure.kafka.KafkaProducerService;
import com.example.proto.SampleProtos.OrderEvent;
import com.google.protobuf.Message;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventPublishRouterTest {

    private StubProducerService stubProducer;
    private EventPublishRouter router;

    @BeforeEach
    void setUp() {
        stubProducer = new StubProducerService();
        router = new EventPublishRouter(stubProducer);
    }

    @Test
    @DisplayName("OrderEvent → 'orders' 토픽으로 라우팅")
    void routesOrderEventToOrdersTopic() throws Exception {
        OrderEvent event = OrderEvent.newBuilder()
                .setOrderId("ORD-001")
                .setCustomerName("테스트")
                .setTotalAmount(10000.0)
                .addItems("키보드")
                .build();

        CompletableFuture<Void> future = router.publish("ORD-001", event);
        future.get();

        assertThat(stubProducer.lastTopic).isEqualTo("orders");
        assertThat(stubProducer.lastKey).isEqualTo("ORD-001");
        assertThat(stubProducer.lastMessage).isEqualTo(event);
    }

    @Test
    @DisplayName("keyless publish → key=null로 전달")
    void keylessPublishPassesNullKey() throws Exception {
        OrderEvent event = OrderEvent.newBuilder()
                .setOrderId("ORD-002")
                .setCustomerName("테스트")
                .setTotalAmount(5000.0)
                .addItems("마우스")
                .build();

        CompletableFuture<Void> future = router.publish(event);
        future.get();

        assertThat(stubProducer.lastTopic).isEqualTo("orders");
        assertThat(stubProducer.lastKey).isNull();
        assertThat(stubProducer.lastMessage).isEqualTo(event);
    }

    @Test
    @DisplayName("매핑되지 않은 이벤트 타입은 IllegalArgumentException")
    void throwsForUnmappedEventType() {
        com.google.protobuf.Timestamp unmapped = com.google.protobuf.Timestamp.newBuilder()
                .setSeconds(1000)
                .build();

        assertThatThrownBy(() -> router.publish("key", unmapped))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("No topic mapping for");
    }

    /** Stub that records send calls and returns a completed future. */
    private static class StubProducerService implements KafkaProducerService {

        String lastTopic;
        String lastKey;
        Message lastMessage;

        @Override
        public <M extends Message> CompletableFuture<KafkaProducerSendResult<M>> send(String topic, M message) {
            return send(topic, null, message);
        }

        @Override
        public <M extends Message> CompletableFuture<KafkaProducerSendResult<M>> send(
                String topic, String key, M message) {
            lastTopic = topic;
            lastKey = key;
            lastMessage = message;
            KafkaProducerSendResult<M> result = KafkaProducerSendResult.<M>builder()
                    .topic(topic).key(key).message(message).build();
            return CompletableFuture.completedFuture(result);
        }

        @Override
        public void start() {}

        @Override
        public void stop() {}
    }
}
