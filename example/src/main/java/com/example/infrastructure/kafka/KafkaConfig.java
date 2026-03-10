package com.example.infrastructure.kafka;

import com.fasterxml.jackson.annotation.JsonProperty;

public class KafkaConfig {

    public enum ContentMode {
        @JsonProperty("binary") BINARY,
        @JsonProperty("structured") STRUCTURED
    }

    @JsonProperty
    private String bootstrapServers = "localhost:9092";

    @JsonProperty
    private String schemaRegistryUrl = "http://localhost:8081";

    @JsonProperty
    private ContentMode contentMode = ContentMode.BINARY;

    @JsonProperty
    private String serviceName = "default-service";

    public KafkaConfig() {}

    public KafkaConfig(String bootstrapServers, String schemaRegistryUrl,
                       ContentMode contentMode, String serviceName) {
        this.bootstrapServers = bootstrapServers;
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.contentMode = contentMode;
        this.serviceName = serviceName;
    }

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public String getSchemaRegistryUrl() {
        return schemaRegistryUrl;
    }

    public ContentMode getContentMode() {
        return contentMode;
    }

    public String getServiceName() {
        return serviceName;
    }
}
