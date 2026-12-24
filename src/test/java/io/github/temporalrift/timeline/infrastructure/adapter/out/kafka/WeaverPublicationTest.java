package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.messaging.Message;

import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.ChainBrokenPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.ChainCompletedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.ChainLinkAddedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.ChainLinkInvalidatedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.ChainLinkThreadedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.ChainReAnchoredPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.EraResolutionCompletedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.WeaverConnectionStatePublishedPayload;
import io.github.temporalrift.timeline.domain.event.ChainBrokenEvent;
import io.github.temporalrift.timeline.domain.event.ChainCompletedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkAddedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkInvalidatedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkThreadedEvent;
import io.github.temporalrift.timeline.domain.event.ChainReAnchoredEvent;
import io.github.temporalrift.timeline.domain.event.CorruptInversionConfirmed;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.InvalidationCause;
import io.github.temporalrift.timeline.domain.event.MimicCopyResolved;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.ChainLink;
import io.github.temporalrift.timeline.domain.weaverchain.ChainStatus;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverChain;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;

class WeaverPublicationTest {
    private static final ValidatorFactory VALIDATORS = Validation.buildDefaultValidatorFactory();
    private final UUID game = UUID.randomUUID();
    private final UUID actor = UUID.randomUUID();
    private final UUID id = UUID.randomUUID();
    private final UUID event = UUID.randomUUID();
    private final UUID outcome = UUID.randomUUID();
    private final WeaverChainRepository chains = mock(WeaverChainRepository.class);
    private final WeaverChain chain = mock(WeaverChain.class);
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
            store,
            chains);

    @AfterAll
    static void closeValidatorFactory() {
        VALIDATORS.close();
    }

    private UUID send(Object fact) {
        var envelope = TimelineEventEnvelope.create(id, "WeaverChain", game, 1, fact, Clock.systemUTC());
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

    private void replayRounds() {
        for (int round = 1; round <= 3; round++) {
            publisher.roundReplayed(game, 2, round);
        }
    }

    @Test
    void negativeResultsRetainSeparateIdentitiesAcrossClosure() {
        publisher.roundReplayed(game, 2, 1);
        var action = send(new CorruptInversionConfirmed(game, 2, 2, actor, event, outcome, false));
        var copy = send(new MimicCopyResolved(game, 2, 2, actor, event, outcome, false, false));
        publisher.roundReplayed(game, 2, 2);
        publisher.roundReplayed(game, 2, 3);
        var barrier = close();
        assertThat(barrier.actionFactEventIds()).containsExactly(action);
        assertThat(barrier.mimicCopyEventIds()).containsExactly(copy);
        assertThat(close()).isEqualTo(barrier);
    }

    @Test
    void pendingMovesAndGameEndCleanupDoNotScore() {
        given(chains.findById(id)).willReturn(chain);
        given(chain.status()).willReturn(ChainStatus.ACTIVE);
        given(chain.pendingLink()).willReturn(new ChainLink(event, outcome, 2));
        send(new ChainLinkThreadedEvent(game, 2, id, actor, event, outcome));
        var thread = ((ChainLinkThreadedPayload) sent.getLast()).chainState();
        assertThat(thread.revision()).isOne();
        assertThat(thread.pendingLink().eventId()).isEqualTo(event);
        var moved = UUID.randomUUID();
        given(chain.pendingLink()).willReturn(new ChainLink(event, moved, 2));
        send(new ChainReAnchoredEvent(game, 2, id, actor, event, outcome, event, moved, 0));
        var next = ((ChainReAnchoredPayload) sent.getLast()).chainState();
        assertThat(next.revision()).isEqualTo(2);
        assertThat(next.pendingLink().outcomeId()).isEqualTo(moved);
        given(chain.pendingLink()).willReturn(null);
        send(new ChainLinkInvalidatedEvent(game, 2, id, actor, event, moved, 0, InvalidationCause.GAME_ENDED));
        assertThat(((ChainLinkInvalidatedPayload) sent.getLast()).chainState().pendingLink())
                .isNull();
        replayRounds();
        assertThat(close().chainFactEventIds()).isEmpty();
    }

    @Test
    void pendingEraAloneDoesNotChangeThePublishedRevision() {
        given(chains.findById(id)).willReturn(chain);
        given(chain.status()).willReturn(ChainStatus.ACTIVE);
        given(chain.pendingLink()).willReturn(new ChainLink(event, outcome, 2), new ChainLink(event, outcome, 3));
        send(new ChainLinkThreadedEvent(game, 2, id, actor, event, outcome));
        var first = ((ChainLinkThreadedPayload) sent.getLast()).chainState();
        send(new ChainLinkThreadedEvent(game, 3, id, actor, event, outcome));
        assertThat(((ChainLinkThreadedPayload) sent.getLast()).chainState()).isEqualTo(first);
    }

    @Test
    void finalLinkAndCompletionShareStateButBothScore() {
        given(chains.findById(id)).willReturn(chain);
        given(chain.status()).willReturn(ChainStatus.COMPLETED);
        var first = new ChainLink(UUID.randomUUID(), UUID.randomUUID(), 1);
        given(chain.links()).willReturn(List.of(first, new ChainLink(event, outcome, 2)));
        var added = send(new ChainLinkAddedEvent(game, id, actor, event, outcome, 2, first.eventId(), 2));
        var snapshot = ((ChainLinkAddedPayload) sent.getLast()).chainState();
        var completed = send(new ChainCompletedEvent(
                game,
                2,
                id,
                actor,
                List.of(
                        new ChainCompletedEvent.ChainLinkEntry(first.eventId(), first.outcomeId(), 1),
                        new ChainCompletedEvent.ChainLinkEntry(event, outcome, 2))));
        assertThat(((ChainCompletedPayload) sent.getLast()).chainState()).isEqualTo(snapshot);
        assertThat(snapshot.confirmedEventIds()).containsExactly(first.eventId(), event);
        replayRounds();
        var manifest = close().chainFactEventIds();
        assertThat(manifest).containsExactly(added, completed);
        assertThat(close().chainFactEventIds()).isEqualTo(manifest);
    }

    @Test
    void ordinaryInvalidationAndBreakAreBothInTheManifest() {
        given(chains.findById(id)).willReturn(chain);
        given(chain.status()).willReturn(ChainStatus.ACTIVE);
        var cleared =
                send(new ChainLinkInvalidatedEvent(game, 2, id, actor, event, outcome, 0, InvalidationCause.NO_WINNER));
        given(chain.status()).willReturn(ChainStatus.BROKEN);
        var broken = send(new ChainBrokenEvent(game, 2, id, actor, UUID.randomUUID(), 0));
        assertThat(((ChainBrokenPayload) sent.getLast()).chainState().revision())
                .isEqualTo(2);
        replayRounds();
        assertThat(close().chainFactEventIds()).containsExactly(cleared, broken);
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
