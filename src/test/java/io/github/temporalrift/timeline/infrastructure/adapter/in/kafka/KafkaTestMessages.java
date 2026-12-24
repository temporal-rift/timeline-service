package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import java.time.Instant;
import java.util.UUID;

import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ActionRoundClosedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EventsDrawnPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.ResolutionStartedPayload;

/** Builds {@code game.events}-shaped test messages: real headers, no body envelope wrapper. */
final class KafkaTestMessages {

    private KafkaTestMessages() {}

    static Message<Object> withHeaders(Object payload, UUID eventId, String eventType, Integer version) {
        UUID game = switch (payload) {
            case EventsDrawnPayload draw -> draw.gameId();
            case ActionRoundClosedPayload close -> close.gameId();
            case ResolutionStartedPayload start -> start.gameId();
            default -> UUID.randomUUID();
        };
        return MessageBuilder.withPayload(payload)
                .setHeader("eventId", eventId == null ? null : eventId.toString())
                .setHeader("aggregateId", UUID.randomUUID().toString())
                .setHeader("aggregateType", "Game")
                .setHeader("gameId", game.toString())
                .setHeader("occurredAt", Instant.now().toString())
                .setHeader("version", version == null ? null : version.toString())
                .setHeader("eventType", eventType)
                .build();
    }
}
