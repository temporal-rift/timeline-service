package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.never;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.messaging.Message;

import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.EraResolutionCompletedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.EraTerminalResolution;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;

@ExtendWith(MockitoExtension.class)
class TimelineEventPublisherAdapterTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-09-13T00:00:00Z"), ZoneOffset.UTC);

    @Mock
    ApplicationEventPublisher applicationEventPublisher;

    @Mock
    TimelineEventWireMapper mapper;

    @Mock
    WeaverPublicationStore publications;

    @Mock
    WeaverChainRepository chains;

    TimelineEventPublisherAdapter adapter;

    private static final ValidatorFactory VALIDATOR_FACTORY = Validation.buildDefaultValidatorFactory();

    @AfterAll
    static void closeValidatorFactory() {
        VALIDATOR_FACTORY.close();
    }

    @BeforeEach
    void setUp() {
        adapter = new TimelineEventPublisherAdapter(
                applicationEventPublisher, mapper, VALIDATOR_FACTORY.getValidator(), publications, chains);
        var state = new WeaverPublicationState();
        var evidence = state.evidence(1).observed(1).observed(2).observed(3);
        given(publications.lock(any())).willReturn(state.recordEvidence(1, evidence));
    }

    @Test
    void publish_validPayload_publishesMessage() {
        var gameId = UUID.randomUUID();
        var domain = new EraResolutionCompleted(
                gameId,
                1,
                List.of(new TerminalResolution(
                        UUID.randomUUID(), 0, TerminalResolution.TerminalState.OUTCOME_APPLIED, UUID.randomUUID())));
        var wire = new EraResolutionCompletedPayload(
                gameId,
                1,
                List.of(),
                List.of(),
                List.of(),
                List.of(),
                List.of(new EraTerminalResolution(UUID.randomUUID(), 0, "OUTCOME_APPLIED", UUID.randomUUID())));
        given(mapper.toWire(domain, List.of(), List.of(), List.of())).willReturn(wire);
        var envelope = TimelineEventEnvelope.create(UUID.randomUUID(), "FutureEvent", gameId, 1, domain, CLOCK);

        adapter.publish(envelope);

        then(applicationEventPublisher).should().publishEvent(any(Message.class));
    }

    @Test
    void publish_emptyTerminalResolutions_rejectedBeforeOutbox() {
        var gameId = UUID.randomUUID();
        var domain = new EraResolutionCompleted(gameId, 1, List.of());
        var wire = new EraResolutionCompletedPayload(gameId, 1, List.of(), List.of(), List.of(), List.of(), List.of());
        given(mapper.toWire(domain, List.of(), List.of(), List.of())).willReturn(wire);
        var envelope = TimelineEventEnvelope.create(UUID.randomUUID(), "FutureEvent", gameId, 1, domain, CLOCK);

        assertThatThrownBy(() -> adapter.publish(envelope))
                .isInstanceOf(ConstraintViolationException.class)
                .hasMessageContaining("EraResolutionCompleted")
                .hasMessageContaining("terminalResolutions");

        then(applicationEventPublisher).should(never()).publishEvent(any(Message.class));
    }

    @Test
    void publish_nullGameId_rejectedWithoutExposingEventData() {
        var domain = new EraResolutionCompleted(
                UUID.randomUUID(),
                1,
                List.of(new TerminalResolution(UUID.randomUUID(), 0, TerminalResolution.TerminalState.CASCADED, null)));
        var wire = new EraResolutionCompletedPayload(null, 1, List.of(), List.of(), List.of(), List.of(), List.of());
        given(mapper.toWire(domain, List.of(), List.of(), List.of())).willReturn(wire);
        var envelope =
                TimelineEventEnvelope.create(UUID.randomUUID(), "FutureEvent", UUID.randomUUID(), 1, domain, CLOCK);

        var thrown = Assertions.assertThrows(ConstraintViolationException.class, () -> adapter.publish(envelope));

        assertThat(thrown.getMessage()).contains("gameId");
        assertThat(thrown.getMessage()).doesNotContain("terminalResolutions=[]");
        then(applicationEventPublisher).should(never()).publishEvent(any(Message.class));
    }

    @Test
    void publish_nestedViolation_rejectedBeforeOutbox() {
        var gameId = UUID.randomUUID();
        var domain = new EraResolutionCompleted(
                gameId,
                1,
                List.of(new TerminalResolution(
                        UUID.randomUUID(), 0, TerminalResolution.TerminalState.OUTCOME_APPLIED, UUID.randomUUID())));
        var wire = new EraResolutionCompletedPayload(
                gameId,
                1,
                List.of(),
                List.of(),
                List.of(),
                List.of(),
                List.of(new EraTerminalResolution(null, 0, "OUTCOME_APPLIED", UUID.randomUUID())));
        given(mapper.toWire(domain, List.of(), List.of(), List.of())).willReturn(wire);
        var envelope = TimelineEventEnvelope.create(UUID.randomUUID(), "FutureEvent", gameId, 1, domain, CLOCK);

        assertThatThrownBy(() -> adapter.publish(envelope))
                .isInstanceOf(ConstraintViolationException.class)
                .hasMessageContaining("EraResolutionCompleted")
                .hasMessageContaining("terminalResolutions[0].eventId");

        then(applicationEventPublisher).should(never()).publishEvent(any(Message.class));
    }
}
