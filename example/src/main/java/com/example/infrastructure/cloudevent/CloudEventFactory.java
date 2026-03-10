package com.example.infrastructure.cloudevent;

import com.google.protobuf.Message;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.protobuf.ProtoCloudEventData;
import io.cloudevents.protobuf.ProtobufFormat;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.UUID;

public class CloudEventFactory {

    private final URI source;

    public CloudEventFactory(String serviceName) {
        this.source = URI.create("https://" + serviceName);
    }

    public CloudEvent toCloudEvent(Message event) {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withType(event.getDescriptorForType().getFullName())
                .withSource(source)
                .withTime(OffsetDateTime.now())
                .withDataContentType(ProtobufFormat.PROTO_DATA_CONTENT_TYPE)
                .withData(ProtoCloudEventData.wrap(event))
                .build();
    }
}
