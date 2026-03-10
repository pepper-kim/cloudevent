package com.example.infrastructure.kafka.binary;

import com.example.infrastructure.cloudevent.CloudEventFactory;
import com.example.infrastructure.cloudevent.CloudEventHeaders;
import com.example.infrastructure.kafka.KafkaConfig;
import com.example.infrastructure.kafka.KafkaProducerSendResult;
import com.example.infrastructure.kafka.KafkaProducerService;
import com.google.inject.Inject;
import com.google.protobuf.Message;
import io.cloudevents.CloudEvent;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;

public class KafkaBinaryProducerService implements KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaBinaryProducerService.class);

    private final KafkaProducer<String, Message> producer;
    private final CloudEventFactory cloudEventFactory;

    @Inject
    public KafkaBinaryProducerService(KafkaConfig config, CloudEventFactory cloudEventFactory) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaProtobufSerializer.class);
        props.put("schema.registry.url", config.getSchemaRegistryUrl());
        props.put("auto.register.schemas", "true");
        this.producer = new KafkaProducer<>(props);
        this.cloudEventFactory = cloudEventFactory;
    }

    /** Test-only constructor. */
    public KafkaBinaryProducerService(KafkaProducer<String, Message> producer,
                                      CloudEventFactory cloudEventFactory) {
        this.producer = producer;
        this.cloudEventFactory = cloudEventFactory;
    }

    @Override
    public <M extends Message> CompletableFuture<KafkaProducerSendResult<M>> send(String topic, M message) {
        return send(topic, null, message);
    }

    @Override
    public <M extends Message> CompletableFuture<KafkaProducerSendResult<M>> send(
            String topic, String key, M message) {
        CloudEvent ce = cloudEventFactory.toCloudEvent(message);
        ProducerRecord<String, Message> record = new ProducerRecord<>(topic, key, message);
        CloudEventHeaders.writeToHeaders(ce, record.headers());

        CompletableFuture<KafkaProducerSendResult<M>> future = new CompletableFuture<>();
        producer.send(record, (metadata, ex) -> {
            if (ex != null) {
                future.completeExceptionally(ex);
            } else {
                log.info("[Binary] Sent to {} partition {} offset {}",
                        metadata.topic(), metadata.partition(), metadata.offset());
                future.complete(KafkaProducerSendResult.<M>builder()
                        .topic(topic).key(key).message(message).build());
            }
        });
        return future;
    }

    @Override
    public void start() {}

    @Override
    public void stop() {
        producer.close();
    }
}
