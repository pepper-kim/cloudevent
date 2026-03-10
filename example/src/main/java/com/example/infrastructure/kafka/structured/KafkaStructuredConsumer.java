package com.example.infrastructure.kafka.structured;

import com.example.application.EventHandler;
import com.example.application.EventMetadata;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.protobuf.ProtoCloudEventData;
import io.cloudevents.protobuf.ProtobufFormat;
import io.dropwizard.lifecycle.Managed;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class KafkaStructuredConsumer<T extends Message> implements Managed {

    private static final Logger log = LoggerFactory.getLogger(KafkaStructuredConsumer.class);
    private static final ProtobufFormat FORMAT = new ProtobufFormat();

    private final KafkaConsumer<String, io.cloudevents.v1.proto.CloudEvent> consumer;
    private final String topic;
    private final Class<T> messageType;
    private final EventHandler<T> handler;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread pollThread;

    public KafkaStructuredConsumer(com.example.infrastructure.kafka.KafkaConfig config,
                                   String topic, String groupId,
                                   Class<T> messageType, EventHandler<T> handler) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaProtobufDeserializer.class);
        props.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE,
                io.cloudevents.v1.proto.CloudEvent.class.getName());
        props.put("schema.registry.url", config.getSchemaRegistryUrl());
        this.consumer = new KafkaConsumer<>(props);
        this.topic = topic;
        this.messageType = messageType;
        this.handler = handler;
    }

    @Override
    public void start() {
        running.set(true);
        pollThread = new Thread(this::pollLoop, "structured-consumer-" + topic);
        pollThread.setDaemon(true);
        pollThread.start();
        log.info("[Structured Consumer] Started for topic {}", topic);
    }

    @SuppressWarnings("unchecked")
    private void pollLoop() {
        consumer.subscribe(Collections.singletonList(topic));
        while (running.get()) {
            ConsumerRecords<String, io.cloudevents.v1.proto.CloudEvent> records =
                    consumer.poll(Duration.ofSeconds(1));
            for (ConsumerRecord<String, io.cloudevents.v1.proto.CloudEvent> record : records) {
                try {
                    io.cloudevents.v1.proto.CloudEvent protoCe = record.value();
                    CloudEvent ce = FORMAT.deserialize(protoCe.toByteArray());

                    CloudEventData data = ce.getData();
                    if (data instanceof ProtoCloudEventData protoData) {
                        Any any = protoData.getAny();
                        if (any.is(messageType)) {
                            T message = (T) any.unpack(messageType);
                            EventMetadata metadata = new EventMetadata(
                                    ce.getId(), ce.getType(), ce.getSource().toString(), ce.getTime());
                            handler.handle(message, metadata);
                        }
                    }
                } catch (Exception e) {
                    log.error("Failed to process structured message", e);
                }
            }
        }
    }

    @Override
    public void stop() {
        running.set(false);
        consumer.wakeup();
        if (pollThread != null) {
            try {
                pollThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        consumer.close();
    }
}
