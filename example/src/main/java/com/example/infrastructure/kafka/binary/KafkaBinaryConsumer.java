package com.example.infrastructure.kafka.binary;

import com.example.application.EventHandler;
import com.example.application.EventMetadata;
import com.example.infrastructure.cloudevent.CloudEventHeaders;
import com.example.infrastructure.kafka.KafkaConfig;
import com.google.protobuf.Message;
import io.cloudevents.CloudEvent;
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

public class KafkaBinaryConsumer<T extends Message> implements Managed {

    private static final Logger log = LoggerFactory.getLogger(KafkaBinaryConsumer.class);

    private final KafkaConsumer<String, T> consumer;
    private final String topic;
    private final EventHandler<T> handler;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread pollThread;

    public KafkaBinaryConsumer(KafkaConfig config, String topic, String groupId,
                               Class<T> messageType, EventHandler<T> handler) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaProtobufDeserializer.class);
        props.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE, messageType.getName());
        props.put("schema.registry.url", config.getSchemaRegistryUrl());
        this.consumer = new KafkaConsumer<>(props);
        this.topic = topic;
        this.handler = handler;
    }

    @Override
    public void start() {
        running.set(true);
        pollThread = new Thread(this::pollLoop, "binary-consumer-" + topic);
        pollThread.setDaemon(true);
        pollThread.start();
        log.info("[Binary Consumer] Started for topic {}", topic);
    }

    private void pollLoop() {
        consumer.subscribe(Collections.singletonList(topic));
        while (running.get()) {
            ConsumerRecords<String, T> records = consumer.poll(Duration.ofSeconds(1));
            for (ConsumerRecord<String, T> record : records) {
                T message = record.value();
                CloudEvent ce = CloudEventHeaders.readFromHeaders(
                        record.headers(), message.toByteArray());
                EventMetadata metadata = new EventMetadata(
                        ce.getId(), ce.getType(), ce.getSource().toString(), ce.getTime());
                handler.handle(message, metadata);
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
