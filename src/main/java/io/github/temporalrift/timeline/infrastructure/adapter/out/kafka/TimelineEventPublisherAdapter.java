package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.EraResolutionCompletedPayload;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.OutcomeTarget;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.PublicChainState;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.PublicChainStatus;
import io.github.temporalrift.timeline.domain.event.AdjustedBandsPublished;
import io.github.temporalrift.timeline.domain.event.AnnihilationResolved;
import io.github.temporalrift.timeline.domain.event.CascadeCarriedForwardEvent;
import io.github.temporalrift.timeline.domain.event.ChainBrokenEvent;
import io.github.temporalrift.timeline.domain.event.ChainCompletedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkAddedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkInvalidatedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkThreadedEvent;
import io.github.temporalrift.timeline.domain.event.ChainProtectionArmedEvent;
import io.github.temporalrift.timeline.domain.event.ChainProtectionConsumedEvent;
import io.github.temporalrift.timeline.domain.event.ChainReAnchoredEvent;
import io.github.temporalrift.timeline.domain.event.CorruptInversionConfirmed;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.ForesightReservationChanged;
import io.github.temporalrift.timeline.domain.event.ForesightWritingStateChanged;
import io.github.temporalrift.timeline.domain.event.InvalidationCause;
import io.github.temporalrift.timeline.domain.event.MimicCopyResolved;
import io.github.temporalrift.timeline.domain.event.OutcomeApplied;
import io.github.temporalrift.timeline.domain.event.ParadoxCascaded;
import io.github.temporalrift.timeline.domain.event.ParadoxDetected;
import io.github.temporalrift.timeline.domain.event.ParadoxResolutionPhaseStarted;
import io.github.temporalrift.timeline.domain.event.ParadoxResolved;
import io.github.temporalrift.timeline.domain.event.ProbabilityStateCalculated;
import io.github.temporalrift.timeline.domain.event.ProbabilityStateRevealed;
import io.github.temporalrift.timeline.domain.event.ReplayEvidence;
import io.github.temporalrift.timeline.domain.event.ResolutionFailed;
import io.github.temporalrift.timeline.domain.event.RoundResolutionSettled;
import io.github.temporalrift.timeline.domain.event.SpecialRejectedEvent;
import io.github.temporalrift.timeline.domain.event.ThreadRejectedEvent;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.ChainLink;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;

/**
 * Driven adapter that fulfils the {@link TimelineEventPublisher} port.
 *
 * <p>Maps the local payload to its generated wire type and publishes a {@link Message} directly. Unlike
 * game-service, nothing wires Spring Modulith to that call here — {@code OutboxEventListener}
 * (infrastructure.adapter.out.outbox) captures it instead.
 */
@Component
class TimelineEventPublisherAdapter implements TimelineEventPublisher {

    private static final String SCS_DESTINATION_HEADER = "spring.cloud.stream.sendto.destination";
    private static final String TIMELINE_EVENTS_TOPIC = "timeline.events";

    private final ApplicationEventPublisher applicationEventPublisher;
    private final TimelineEventWireMapper mapper;
    private final Validator validator;
    private final WeaverPublicationStore publications;
    private final WeaverChainRepository chains;

    TimelineEventPublisherAdapter(
            ApplicationEventPublisher applicationEventPublisher,
            TimelineEventWireMapper mapper,
            Validator validator,
            WeaverPublicationStore publications,
            WeaverChainRepository chains) {
        this.publications = publications;
        this.chains = chains;
        this.applicationEventPublisher = applicationEventPublisher;
        this.mapper = mapper;
        this.validator = validator;
    }

    @Override
    public void publish(TimelineEventEnvelope<?> event) {
        switch (event.payload()) {
            case ProbabilityStateCalculated e -> publish("ProbabilityStateCalculated", mapper.toWire(e), event);
            case ProbabilityStateRevealed e -> publish("ProbabilityStateRevealed", mapper.toWire(e), event);
            case OutcomeApplied e -> publish("OutcomeApplied", mapper.toWire(e), event);
            case ParadoxDetected e -> publish("ParadoxDetected", mapper.toWire(e), event);
            case EraResolutionCompleted e -> publish("EraResolutionCompleted", close(e), event);
            case ParadoxResolutionPhaseStarted e -> publish("ParadoxResolutionPhaseStarted", mapper.toWire(e), event);
            case ParadoxCascaded e -> publish("ParadoxCascaded", mapper.toWire(e), event);
            case ParadoxResolved e -> publish("ParadoxResolved", mapper.toWire(e), event);
            case RoundResolutionSettled e -> publish("RoundResolutionSettled", mapper.toWire(e), event);
            case AdjustedBandsPublished e -> publish("AdjustedBandsPublished", mapper.toWire(e), event);
            case CorruptInversionConfirmed e -> {
                recordEvidence(e.gameId(), e.eraNumber(), evidence -> evidence.action(event.eventId()));
                publish("CorruptInversionConfirmed", mapper.toWire(e), event);
            }
            case AnnihilationResolved e -> {
                recordEvidence(e.gameId(), e.eraNumber(), evidence -> evidence.action(event.eventId()));
                publish("AnnihilationResolved", mapper.toWire(e), event);
            }
            case EraOpeningPublished e -> publish("EraOpeningPublished", mapper.toWire(e), event);
            case WeaverConnectionStatePublished connections ->
                publish("WeaverConnectionStatePublished", mapper.toWire(connections, revision(connections)), event);
            case ForesightWritingStateChanged e -> publish("ForesightWritingStateChanged", mapper.toWire(e), event);
            case ForesightReservationChanged e -> publish("ForesightReservationChanged", mapper.toWire(e), event);
            case MimicCopyResolved e -> {
                recordEvidence(e.gameId(), e.eraNumber(), evidence -> evidence.copy(event.eventId()));
                publish("MimicCopyResolved", mapper.toWire(e), event);
            }
            case ChainLinkThreadedEvent e ->
                publish(
                        "ChainLinkThreaded",
                        mapper.toWire(e, snapshot(event, e.chainId(), e.eraNumber(), false)),
                        event);
            case ChainLinkAddedEvent e ->
                publish("ChainLinkAdded", mapper.toWire(e, snapshot(event, e.chainId(), e.eraNumber(), true)), event);
            case ChainCompletedEvent e ->
                publish("ChainCompleted", mapper.toWire(e, snapshot(event, e.chainId(), e.eraNumber(), true)), event);
            case ChainBrokenEvent e ->
                publish("ChainBroken", mapper.toWire(e, snapshot(event, e.chainId(), e.eraNumber(), true)), event);
            case ChainLinkInvalidatedEvent e ->
                publish(
                        "ChainLinkInvalidated",
                        mapper.toWire(
                                e,
                                snapshot(event, e.chainId(), e.eraNumber(), e.cause() != InvalidationCause.GAME_ENDED)),
                        event);
            case ThreadRejectedEvent e -> publish("ThreadRejected", mapper.toWire(e), event);
            case SpecialRejectedEvent e -> publish("SpecialRejected", mapper.toWire(e), event);
            case ChainProtectionArmedEvent e -> publish("ChainProtectionArmed", mapper.toWire(e), event);
            case ChainProtectionConsumedEvent e -> publish("ChainProtectionConsumed", mapper.toWire(e), event);
            case ChainReAnchoredEvent e ->
                publish("ChainReAnchored", mapper.toWire(e, snapshot(event, e.chainId(), e.eraNumber(), false)), event);
            case CascadeCarriedForwardEvent e -> publish("CascadeCarriedForward", mapper.toWire(e), event);
            case ResolutionFailed e -> publish("ResolutionFailed", mapper.toWire(e), event);
            default ->
                throw new IllegalArgumentException(
                        "Unsupported timeline event payload: " + event.payload().getClass());
        }
    }

    @Override
    public void roundReplayed(UUID gameId, int eraNumber, int roundNumber) {
        recordEvidence(gameId, eraNumber, evidence -> evidence.observed(roundNumber));
    }

    private void recordEvidence(UUID gameId, int era, UnaryOperator<ReplayEvidence> update) {
        var state = publications.lock(gameId);
        publications.save(gameId, state.recordEvidence(era, update.apply(state.evidence(era))));
    }

    private EraResolutionCompletedPayload close(EraResolutionCompleted event) {
        var state = publications.lock(event.gameId()).close(event.eraNumber());
        publications.save(event.gameId(), state);
        var evidence = state.evidence(event.eraNumber());
        // A rolling upgrade may have missed earlier rounds. Only attest to a fully observed era.
        return mapper.toWire(
                event,
                state.manifest(event.eraNumber()),
                evidence.complete() ? evidence.actions() : null,
                evidence.complete() ? evidence.copies() : null);
    }

    private long revision(WeaverConnectionStatePublished event) {
        var state = publications.lock(event.gameId()).connect(event);
        publications.save(event.gameId(), state);
        return state.connections().get(event.eraNumber()).revision();
    }

    private PublicChainState snapshot(TimelineEventEnvelope<?> event, UUID chainId, int era, boolean scoring) {
        var state = publications.lock(event.gameId());
        var chain = chains.findById(chainId);
        var confirmed = chain.links().stream().map(ChainLink::eventId).toList();
        var pending = chain.pendingLink();
        var view = new WeaverPublicationState.Snapshot(
                chainId,
                chain.status().name(),
                confirmed,
                pending == null
                        ? null
                        : new WeaverConnectionStatePublished.Target(pending.eventId(), pending.outcomeId()));
        var next = state.advance(view, era, scoring ? event.eventId() : null);
        publications.save(event.gameId(), next);
        return new PublicChainState(
                next.revision(),
                chainId,
                PublicChainStatus.valueOf(view.status()),
                confirmed.size(),
                confirmed,
                pending == null ? null : new OutcomeTarget(pending.eventId(), pending.outcomeId()));
    }

    private void publish(String eventType, Object payload, TimelineEventEnvelope<?> event) {
        validatePayload(eventType, payload);
        Map<String, Object> headers = TimelineEventHeaders.populate(new LinkedHashMap<>(), event, eventType);
        headers.put(SCS_DESTINATION_HEADER, TIMELINE_EVENTS_TOPIC);

        Message<Object> message =
                MessageBuilder.withPayload(payload).copyHeaders(headers).build();
        applicationEventPublisher.publishEvent(message);
    }

    private void validatePayload(String eventType, Object payload) {
        var violations = validator.validate(payload);
        if (!violations.isEmpty()) {
            var details = violations.stream()
                    .map(v -> v.getPropertyPath() + " " + v.getMessage())
                    .sorted()
                    .collect(Collectors.joining("; "));
            throw new ConstraintViolationException(
                    "Invalid timeline event payload '" + eventType + "': " + details, violations);
        }
    }
}
