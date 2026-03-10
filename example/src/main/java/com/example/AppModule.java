package com.example;

import com.example.application.EventPublisher;
import com.example.application.EventPublishRouter;
import com.example.infrastructure.cloudevent.CloudEventFactory;
import com.example.infrastructure.kafka.KafkaConfig;
import com.example.infrastructure.kafka.KafkaConfig.ContentMode;
import com.example.infrastructure.kafka.KafkaProducerService;
import com.example.infrastructure.kafka.binary.KafkaBinaryProducerService;
import com.example.infrastructure.kafka.structured.KafkaStructuredProducerService;
import com.google.inject.AbstractModule;
import com.google.inject.Singleton;

public class AppModule extends AbstractModule {

    private final KafkaConfig kafkaConfig;

    public AppModule(KafkaConfig kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
    }

    @Override
    protected void configure() {
        bind(KafkaConfig.class).toInstance(kafkaConfig);
        bind(CloudEventFactory.class).toInstance(new CloudEventFactory(kafkaConfig.getServiceName()));

        switch (kafkaConfig.getContentMode()) {
            case BINARY -> bind(KafkaProducerService.class)
                    .to(KafkaBinaryProducerService.class).in(Singleton.class);
            case STRUCTURED -> bind(KafkaProducerService.class)
                    .to(KafkaStructuredProducerService.class).in(Singleton.class);
        }

        bind(EventPublisher.class).to(EventPublishRouter.class).in(Singleton.class);
    }
}
