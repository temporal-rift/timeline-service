package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.modulith.events.Externalized;
import tools.jackson.databind.ObjectMapper;

/** Stable outbox representation independent of generated payload classes. */
@Externalized(OutboxMessages.TIMELINE_EVENTS_TOPIC + "::#{gameId()}")
public record TimelinePublication(String gameId, Map<String, Object> headers, String payload) {
    public TimelinePublication {
        if (!UUID.fromString(gameId).toString().equals(headers.get("gameId"))) {
            throw new IllegalArgumentException("The publication key must match its gameId header");
        }
        // Kafka serializes header type metadata in iteration order.
        headers = Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    Message<Object> message(ObjectMapper mapper) {
        return MessageBuilder.withPayload(mapper.readValue(payload, Object.class))
                .copyHeaders(headers)
                .build();
    }
}
