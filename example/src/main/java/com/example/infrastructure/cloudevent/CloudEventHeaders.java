package com.example.infrastructure.cloudevent;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.Set;

/**
 * CloudEvent 속성과 Kafka 헤더 간 변환 유틸리티.
 *
 * <p>Binary content mode에서 CloudEvent 메타데이터를 Kafka 헤더로 전달하기 위해 사용합니다.
 * CloudEvents Kafka Protocol Binding 스펙에 따라 {@code ce_} prefix를 사용합니다.</p>
 */
public class CloudEventHeaders {

    private static final String CE_PREFIX = "ce_";
    private static final Set<String> STANDARD_HEADERS = Set.of(
            "ce_specversion", "ce_id", "ce_type", "ce_source",
            "ce_time", "ce_datacontenttype", "ce_dataschema", "ce_subject"
    );

    /**
     * CloudEvent 속성을 Kafka 헤더에 기록합니다.
     */
    public static void writeToHeaders(CloudEvent event, Headers headers) {
        addHeader(headers, "ce_specversion", event.getSpecVersion().toString());
        addHeader(headers, "ce_id", event.getId());
        addHeader(headers, "ce_type", event.getType());
        addHeader(headers, "ce_source", event.getSource().toString());

        if (event.getTime() != null) {
            addHeader(headers, "ce_time", event.getTime().toString());
        }
        if (event.getDataContentType() != null) {
            addHeader(headers, "ce_datacontenttype", event.getDataContentType());
        }
        if (event.getSubject() != null) {
            addHeader(headers, "ce_subject", event.getSubject());
        }
        if (event.getDataSchema() != null) {
            addHeader(headers, "ce_dataschema", event.getDataSchema().toString());
        }

        for (String name : event.getExtensionNames()) {
            Object value = event.getExtension(name);
            if (value != null) {
                addHeader(headers, CE_PREFIX + name, value.toString());
            }
        }
    }

    /**
     * Kafka 헤더에서 CloudEvent 속성을 읽어 CloudEvent를 재구성합니다.
     *
     * @param headers Kafka 레코드 헤더
     * @param data    이벤트 데이터 (protobuf 직렬화된 바이트)
     * @return 재구성된 CloudEvent
     */
    public static CloudEvent readFromHeaders(Headers headers, byte[] data) {
        CloudEventBuilder builder = CloudEventBuilder.v1()
                .withId(requireHeader(headers, "ce_id"))
                .withType(requireHeader(headers, "ce_type"))
                .withSource(URI.create(requireHeader(headers, "ce_source")));

        String time = optionalHeader(headers, "ce_time");
        if (time != null) {
            builder.withTime(OffsetDateTime.parse(time));
        }

        String contentType = optionalHeader(headers, "ce_datacontenttype");
        if (contentType != null) {
            builder.withDataContentType(contentType);
        }

        String subject = optionalHeader(headers, "ce_subject");
        if (subject != null) {
            builder.withSubject(subject);
        }

        String dataSchema = optionalHeader(headers, "ce_dataschema");
        if (dataSchema != null) {
            builder.withDataSchema(URI.create(dataSchema));
        }

        // Extension 속성 읽기
        for (Header header : headers) {
            String key = header.key();
            if (key.startsWith(CE_PREFIX) && !STANDARD_HEADERS.contains(key)) {
                builder.withExtension(
                        key.substring(CE_PREFIX.length()),
                        new String(header.value(), StandardCharsets.UTF_8));
            }
        }

        if (data != null && data.length > 0) {
            builder.withData(data);
        }

        return builder.build();
    }

    private static void addHeader(Headers headers, String key, String value) {
        headers.add(key, value.getBytes(StandardCharsets.UTF_8));
    }

    private static String requireHeader(Headers headers, String key) {
        Header header = headers.lastHeader(key);
        if (header == null) {
            throw new IllegalArgumentException("Required CloudEvent header missing: " + key);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private static String optionalHeader(Headers headers, String key) {
        Header header = headers.lastHeader(key);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : null;
    }
}
