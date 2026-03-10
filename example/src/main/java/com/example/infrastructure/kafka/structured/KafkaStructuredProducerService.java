package com.example.infrastructure.kafka.structured;

import com.example.infrastructure.cloudevent.CloudEventFactory;
import com.example.infrastructure.kafka.KafkaConfig;
import com.example.infrastructure.kafka.KafkaProducerSendResult;
import com.example.infrastructure.kafka.KafkaProducerService;
import com.google.inject.Inject;
import com.google.protobuf.Message;
import io.cloudevents.CloudEvent;
import io.cloudevents.protobuf.ProtobufFormat;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;

public class KafkaStructuredProducerService implements KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaStructuredProducerService.class);
    private static final ProtobufFormat FORMAT = new ProtobufFormat();

    private final KafkaProducer<String, io.cloudevents.v1.proto.CloudEvent> producer;
    private final CloudEventFactory cloudEventFactory;

    @Inject
    public KafkaStructuredProducerService(KafkaConfig config, CloudEventFactory cloudEventFactory) {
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
    public KafkaStructuredProducerService(
            KafkaProducer<String, io.cloudevents.v1.proto.CloudEvent> producer,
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

        CompletableFuture<KafkaProducerSendResult<M>> future = new CompletableFuture<>();
        try {
            byte[] ceBytes = FORMAT.serialize(ce);
            io.cloudevents.v1.proto.CloudEvent protoCe =
                    io.cloudevents.v1.proto.CloudEvent.parseFrom(ceBytes);
            ProducerRecord<String, io.cloudevents.v1.proto.CloudEvent> record =
                    new ProducerRecord<>(topic, key, protoCe);

            producer.send(record, (metadata, ex) -> {
                if (ex != null) {
                    future.completeExceptionally(ex);
                } else {
                    log.info("[Structured] Sent to {} partition {} offset {}",
                            metadata.topic(), metadata.partition(), metadata.offset());
                    future.complete(KafkaProducerSendResult.<M>builder()
                            .topic(topic).key(key).message(message).build());
                }
            });
        } catch (Exception e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    @Override
    public void start() {}

    @Override
    public void stop() {
        producer.close();
    }
}
