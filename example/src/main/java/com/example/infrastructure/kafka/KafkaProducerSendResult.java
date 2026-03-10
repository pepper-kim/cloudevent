package com.example.infrastructure.kafka;

import jakarta.annotation.Nullable;

public record KafkaProducerSendResult<M>(String topic, @Nullable String key, M message) {

    public static <M> Builder<M> builder() {
        return new Builder<>();
    }

    public static class Builder<M> {
        private String topic;
        private String key;
        private M message;

        public Builder<M> topic(String topic) {
            this.topic = topic;
            return this;
        }

        public Builder<M> key(String key) {
            this.key = key;
            return this;
        }

        public Builder<M> message(M message) {
            this.message = message;
            return this;
        }

        public KafkaProducerSendResult<M> build() {
            return new KafkaProducerSendResult<>(topic, key, message);
        }
    }
}
