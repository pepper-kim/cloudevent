package com.example;

import com.example.infrastructure.kafka.KafkaConfig;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.dropwizard.core.Configuration;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

public class AppConfiguration extends Configuration {

    @Valid
    @NotNull
    @JsonProperty("kafka")
    private KafkaConfig kafka = new KafkaConfig();

    public KafkaConfig getKafka() {
        return kafka;
    }
}
