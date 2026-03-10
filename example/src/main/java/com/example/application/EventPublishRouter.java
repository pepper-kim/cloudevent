package com.example.application;

import com.example.infrastructure.kafka.KafkaProducerService;
import com.google.inject.Inject;
import com.google.protobuf.Message;
import jakarta.annotation.Nullable;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

public class EventPublishRouter implements EventPublisher {

    private final KafkaProducerService producerService;
    private final Map<String, String> topicMappings = Map.of(
            "com.example.OrderEvent", "orders",
            "com.example.UserEvent", "users"
    );

    @Inject
    public EventPublishRouter(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    @Override
    public <M extends Message> CompletableFuture<Void> publish(M event) {
        return publish(null, event);
    }

    @Override
    public <M extends Message> CompletableFuture<Void> publish(@Nullable String key, M event) {
        String fullName = event.getDescriptorForType().getFullName();
        String topic = topicMappings.get(fullName);
        if (topic == null) {
            throw new IllegalArgumentException("No topic mapping for: " + fullName);
        }
        return producerService.send(topic, key, event)
                .thenApply(result -> null);
    }
}
