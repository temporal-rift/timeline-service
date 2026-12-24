package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class TimelineExternalizationTest {
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final String game = UUID.randomUUID().toString();

    @Test
    void roundTripRoutesOnlyTheDurableEnvelopeAndRestoresTheWireObject() {
        var factory = new DefaultListableBeanFactory();
        factory.registerSingleton("mapper", mapper);
        var routing = TimelineExternalization.routing(factory.getBeanProvider(ObjectMapper.class));
        var event = UUID.randomUUID().toString();
        var original = MessageBuilder.withPayload(Map.of("confirmed", false))
                .setHeader("gameId", game)
                .setHeader("eventId", event)
                .build();
        var publication = new TimelineExternalization(mapper).capture(original);
        var restored = mapper.readValue(mapper.writeValueAsBytes(publication), TimelinePublication.class);
        assertThat(routing.supports(original)).isFalse();
        assertThat(routing.supports(restored)).isTrue();
        assertThat(restored.gameId()).isEqualTo(game);
        var outgoing = (Message<?>) routing.map(restored);
        assertThat(outgoing.getHeaders()).containsEntry("eventId", event).containsEntry("gameId", game);
        assertThat(outgoing.getPayload()).isInstanceOf(LinkedHashMap.class).isEqualTo(original.getPayload());
    }

    @Test
    void rejectsAnotherGamesKey() {
        var headers = Map.<String, Object>of("gameId", UUID.randomUUID().toString());
        assertThatThrownBy(() -> new TimelinePublication(game, headers, "{}"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
