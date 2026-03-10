package com.example;

import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.protobuf.ProtoCloudEventData;
import io.cloudevents.protobuf.ProtobufFormat;

import com.google.protobuf.Message;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * CloudEvent를 Protobuf로 직렬화/역직렬화하는 유틸리티 클래스.
 *
 * <p>io.cloudevents:cloudevents-protobuf 라이브러리의 {@link ProtobufFormat}을 사용하여
 * CloudEvent 객체를 protobuf 바이트 배열로 변환하거나, 바이트 배열에서 CloudEvent로 복원합니다.</p>
 */
public class CloudEventProtobufSerializer {

    private static final ProtobufFormat FORMAT = new ProtobufFormat();

    /**
     * 텍스트 데이터를 포함하는 CloudEvent를 생성합니다.
     *
     * @param id        이벤트 ID
     * @param type      이벤트 타입 (예: "com.example.order.created")
     * @param source    이벤트 소스 URI
     * @param textData  이벤트 데이터 (문자열)
     * @return CloudEvent 객체
     */
    public static CloudEvent createTextCloudEvent(String id, String type, URI source, String textData) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withType(type)
                .withSource(source)
                .withTime(OffsetDateTime.now())
                .withDataContentType("text/plain")
                .withData(textData.getBytes())
                .build();
    }

    /**
     * Protobuf 메시지를 데이터로 포함하는 CloudEvent를 생성합니다.
     *
     * <p>Protobuf 메시지는 {@link ProtoCloudEventData#wrap(Message)}으로 감싸서
     * CloudEvent의 데이터로 설정됩니다. 이 경우 datacontenttype은
     * "application/protobuf"로 설정해야 합니다.</p>
     *
     * @param id            이벤트 ID
     * @param type          이벤트 타입
     * @param source        이벤트 소스 URI
     * @param protoMessage  Protobuf 메시지 객체
     * @return CloudEvent 객체
     */
    public static CloudEvent createProtoCloudEvent(String id, String type, URI source, Message protoMessage) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withType(type)
                .withSource(source)
                .withTime(OffsetDateTime.now())
                .withDataContentType(ProtobufFormat.PROTO_DATA_CONTENT_TYPE)
                .withData(ProtoCloudEventData.wrap(protoMessage))
                .build();
    }

    /**
     * CloudEvent를 Protobuf 바이트 배열로 직렬화합니다.
     *
     * @param event 직렬화할 CloudEvent
     * @return protobuf 인코딩된 바이트 배열
     */
    public static byte[] serialize(CloudEvent event) {
        return FORMAT.serialize(event);
    }

    /**
     * Protobuf 바이트 배열을 CloudEvent로 역직렬화합니다.
     *
     * @param bytes protobuf 인코딩된 바이트 배열
     * @return 복원된 CloudEvent 객체
     */
    public static CloudEvent deserialize(byte[] bytes) {
        return FORMAT.deserialize(bytes);
    }

    /**
     * 직렬화 후 역직렬화하는 라운드트립을 수행합니다.
     *
     * @param event 원본 CloudEvent
     * @return 라운드트립을 거친 CloudEvent
     */
    public static CloudEvent roundTrip(CloudEvent event) {
        byte[] serialized = serialize(event);
        return deserialize(serialized);
    }

    /**
     * 랜덤 UUID를 이벤트 ID로 생성합니다.
     */
    public static String newEventId() {
        return UUID.randomUUID().toString();
    }
}
