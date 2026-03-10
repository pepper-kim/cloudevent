package com.example.application;

import com.google.protobuf.Message;

import java.util.concurrent.CompletableFuture;

public interface EventPublisher {
    <M extends Message> CompletableFuture<Void> publish(M event);
    <M extends Message> CompletableFuture<Void> publish(String key, M event);
}
