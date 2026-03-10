package com.example.infrastructure.cloudevent;

import com.example.proto.SampleProtos.OrderEvent;
import com.example.proto.SampleProtos.UserEvent;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;

class CloudEventFactoryTest {

    private CloudEventFactory factory;

    @BeforeEach
    void setUp() {
        factory = new CloudEventFactory("orders-service");
    }

    @Test
    @DisplayName("OrderEvent를 CloudEvent로 변환할 수 있다")
    void toCloudEventForOrderEvent() {
        OrderEvent order = OrderEvent.newBuilder()
                .setOrderId("ORD-001")
                .setCustomerName("홍길동")
                .setTotalAmount(99000.50)
                .build();

        CloudEvent ce = factory.toCloudEvent(order);

        assertThat(ce.getId()).isNotBlank();
        assertThat(ce.getType()).isEqualTo("com.example.OrderEvent");
        assertThat(ce.getSource()).isEqualTo(URI.create("https://orders-service"));
        assertThat(ce.getDataContentType()).isEqualTo("application/protobuf");
        assertThat(ce.getTime()).isNotNull();
        assertThat(ce.getData()).isNotNull();
    }

    @Test
    @DisplayName("UserEvent를 CloudEvent로 변환할 수 있다")
    void toCloudEventForUserEvent() {
        UserEvent user = UserEvent.newBuilder()
                .setUserId("USR-001")
                .setEmail("user@example.com")
                .setAction("LOGIN")
                .build();

        CloudEvent ce = factory.toCloudEvent(user);

        assertThat(ce.getType()).isEqualTo("com.example.UserEvent");
        assertThat(ce.getSource()).isEqualTo(URI.create("https://orders-service"));
    }

    @Test
    @DisplayName("source는 serviceName으로부터 생성된다")
    void sourceFromServiceName() {
        CloudEventFactory otherMapper = new CloudEventFactory("user-service");
        OrderEvent order = OrderEvent.newBuilder().setOrderId("ORD-001").build();

        CloudEvent ce = otherMapper.toCloudEvent(order);

        assertThat(ce.getSource()).isEqualTo(URI.create("https://user-service"));
    }
}
