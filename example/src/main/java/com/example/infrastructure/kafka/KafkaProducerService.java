package com.example.infrastructure.kafka;

import com.google.protobuf.Message;
import io.dropwizard.lifecycle.Managed;

import java.util.concurrent.CompletableFuture;

public interface KafkaProducerService extends Managed {

    <M extends Message> CompletableFuture<KafkaProducerSendResult<M>> send(String topic, M message);

    <M extends Message> CompletableFuture<KafkaProducerSendResult<M>> send(String topic, String key, M message);
}
