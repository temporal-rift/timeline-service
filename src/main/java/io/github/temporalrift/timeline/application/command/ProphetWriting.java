package io.github.temporalrift.timeline.application.command;

import java.time.Clock;
import java.util.Optional;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.ForesightReservationChanged;
import io.github.temporalrift.timeline.domain.event.ForesightReservationChanged.Status;
import io.github.temporalrift.timeline.domain.event.ForesightWritingStateChanged;
import io.github.temporalrift.timeline.domain.event.ForesightWritingStateChanged.State;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Reservation;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;

public record ProphetWriting(
        FutureEventEraIndexPort index, FutureEventRepository events, TimelineEventPublisher publisher, Clock clock) {

    public void reserve(UUID game, int era, UUID player, UUID catalogEvent, int outcomeIndex) {
        var reservation = new Reservation(player, catalogEvent, outcomeIndex);
        if (era < index.objectiveEras(game) && index.reserve(game, era, reservation)) {
            publishReservation(game, era, era + 1, reservation, Status.RESERVED, null, null);
        }
    }

    public void activate(UUID game, int era, Reservation reservation, UUID eventId, UUID outcomeId) {
        if (eventId == null) {
            publishReservation(game, era, era, reservation, Status.EXPIRED, null, null);
            return;
        }
        var event = events.findById(eventId);
        if (index.writing(game, era).isPresent()
                || event.stalled()
                || event.resolved()
                || !event.isEligible(outcomeId)) {
            throw invalidActivation(game, era, eventId, outcomeId);
        }
        var written =
                event.writeOutcome(outcomeId, 0).orElseThrow(() -> invalidActivation(game, era, eventId, outcomeId));
        events.append(eventId, written);
        var writing = new Writing(reservation.playerId(), eventId, outcomeId, null);
        index.saveWriting(game, era, writing);
        publishReservation(game, era, era, reservation, Status.ACTIVATED, eventId, outcomeId);
        publishWriting(game, era, writing, State.ACTIVE);
    }

    private static IllegalStateException invalidActivation(UUID game, int era, UUID event, UUID outcome) {
        return new IllegalStateException("Invalid reservation activation for game %s, era %d, event %s, outcome %s"
                .formatted(game, era, event, outcome));
    }

    public void write(UUID game, int era, int round, UUID player, FutureEvent event, UUID outcome) {
        if (index.writing(game, era).isPresent() || event.stalled() || !event.isEligible(outcome)) {
            return;
        }
        event.writeOutcome(outcome, round).ifPresent(written -> {
            events.append(event.id(), written);
            var writing = new Writing(player, event.id(), outcome, null);
            index.saveWriting(game, era, writing);
            publishWriting(game, era, writing, State.ACTIVE);
        });
    }

    private void publishWriting(UUID game, int era, Writing writing, State state) {
        publisher.publish(TimelineEventEnvelope.create(
                writing.eventId(),
                "FutureEvent",
                game,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ForesightWritingStateChanged(
                        game, era, writing.playerId(), writing.eventId(), writing.outcomeId(), state),
                clock));
    }

    public void invalidate(UUID game, int era, Writing writing) {
        if (!writing.voided()) {
            index.saveWriting(game, era, writing.voidWriting());
            publishWriting(game, era, writing, State.VOIDED);
        }
    }

    public Optional<ObjectiveEvaluation> evaluate(EraResolutionCompleted result) {
        return index.writing(result.gameId(), result.eraNumber()).map(writing -> {
            var event = events.findById(writing.eventId());
            boolean normalDraw = result.terminalResolutions().stream()
                    .anyMatch(terminal -> terminal.eventId().equals(writing.eventId())
                            && terminal.terminalState() == TerminalState.OUTCOME_APPLIED);
            var reason = evaluate(event, writing, normalDraw);
            if (reason == Reason.TARGET_REMOVED || reason == Reason.NOT_CLEAN) {
                invalidate(result.gameId(), result.eraNumber(), writing);
            }
            return new ObjectiveEvaluation(
                    writing.playerId(), writing.eventId(), writing.outcomeId(), reason == Reason.QUALIFIED, reason);
        });
    }

    private static Reason evaluate(FutureEvent event, Writing writing, boolean normalDraw) {
        if (!event.isEligible(writing.outcomeId())) {
            return Reason.TARGET_REMOVED;
        }
        if (!normalDraw || writing.voided()) {
            return Reason.NOT_CLEAN;
        }
        return event.isLeadingEligible(writing.outcomeId()) ? Reason.QUALIFIED : Reason.NOT_LEADING;
    }

    private void publishReservation(
            UUID game, int era, int reservedEra, Reservation reservation, Status status, UUID eventId, UUID outcomeId) {
        publisher.publish(TimelineEventEnvelope.create(
                game,
                "Era",
                game,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ForesightReservationChanged(
                        game,
                        era,
                        reservation.playerId(),
                        reservedEra,
                        reservation.catalogEventId(),
                        reservation.outcomeIndex(),
                        status,
                        eventId,
                        outcomeId),
                clock));
    }
}
