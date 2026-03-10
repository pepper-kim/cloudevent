package com.example.application;

import com.google.protobuf.Message;

@FunctionalInterface
public interface EventHandler<T extends Message> {
    void handle(T event, EventMetadata metadata);
}
