package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.messaging.Message;

import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.EraResolutionCompletedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.WeaverConnectionStatePublishedPayload;
import io.github.temporalrift.timeline.domain.event.CorruptInversionConfirmed;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.MimicCopyResolved;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;

class WeaverPublicationTest {
    private static final ValidatorFactory VALIDATORS = Validation.buildDefaultValidatorFactory();
    private final UUID game = UUID.randomUUID();
    private final UUID actor = UUID.randomUUID();
    private final UUID id = UUID.randomUUID();
    private final UUID event = UUID.randomUUID();
    private final UUID outcome = UUID.randomUUID();
    private final List<Object> sent = new ArrayList<>();
    private final WeaverPublicationStore store = new WeaverPublicationStore() {
        private WeaverPublicationState current = new WeaverPublicationState();

        @Override
        public WeaverPublicationState lock(UUID gameId) {
            assertThat(gameId).isEqualTo(game);
            return current;
        }

        @Override
        public void save(UUID gameId, WeaverPublicationState next) {
            current = next;
        }
    };
    private final TimelineEventPublisherAdapter publisher = new TimelineEventPublisherAdapter(
            message -> sent.add(((Message<?>) message).getPayload()),
            new TimelineEventWireMapperImpl(),
            VALIDATORS.getValidator(),
            store);

    @AfterAll
    static void closeValidatorFactory() {
        VALIDATORS.close();
    }

    private UUID send(Object fact) {
        var envelope = TimelineEventEnvelope.create(id, "Era", game, 1, fact, Clock.systemUTC());
        publisher.publish(envelope);
        return envelope.eventId();
    }

    private EraResolutionCompletedPayload close() {
        send(new EraResolutionCompleted(
                game,
                2,
                List.of(new TerminalResolution(event, 0, TerminalResolution.TerminalState.OUTCOME_APPLIED, outcome))));
        return (EraResolutionCompletedPayload) sent.getLast();
    }

    @Test
    void incompleteHistoryCannotAttestToEmptyEvidence() {
        publisher.roundReplayed(game, 2, 3);
        assertThatThrownBy(this::close)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("all rounds");
        assertThat(sent).isEmpty();
    }

    @Test
    void negativeResultsRetainSeparateIdentitiesAcrossClosure() {
        publisher.roundReplayed(game, 2, 1);
        var action = send(new CorruptInversionConfirmed(game, 2, 2, actor, event, outcome, false));
        var copy = send(new MimicCopyResolved(game, 2, 2, actor, event, outcome, false, false));
        publisher.roundReplayed(game, 2, 2);
        publisher.roundReplayed(game, 2, 3);
        var barrier = close();
        assertThat(barrier.chainFactEventIds()).isEmpty();
        assertThat(barrier.actionFactEventIds()).containsExactly(action);
        assertThat(barrier.mimicCopyEventIds()).containsExactly(copy);
        assertThat(close()).isEqualTo(barrier);
    }

    @Test
    void repeatedConnectionsKeepTheirRevisionUntilTheTargetClears() {
        var pending = new WeaverConnectionStatePublished(
                game,
                2,
                actor,
                List.of(),
                List.of(),
                List.of(),
                List.of(),
                new WeaverConnectionStatePublished.Target(event, outcome));
        send(pending);
        send(pending);
        send(new WeaverConnectionStatePublished(game, 2, actor, List.of(), List.of(), List.of(), List.of(), null));
        assertThat(sent)
                .extracting(value -> ((WeaverConnectionStatePublishedPayload) value).connectionRevision())
                .containsExactly(1L, 1L, 2L);
    }
}
