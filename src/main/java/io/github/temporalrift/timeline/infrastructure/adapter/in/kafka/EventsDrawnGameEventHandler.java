package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import static org.springframework.transaction.annotation.Propagation.REQUIRES_NEW;

import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.CarryOverState;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EventsDrawnFutureEvent;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EventsDrawnPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.GameStartedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.GameStartedPlayer;
import io.github.temporalrift.timeline.application.command.ConnectionSettlement;
import io.github.temporalrift.timeline.application.command.ProphetWriting;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.event.CascadeCarriedForwardEvent;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.SpecialRejectedEvent;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Theme;
import io.github.temporalrift.timeline.domain.futureevent.ErasureRedistribution;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort.CascadeCarryForward;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.IndexedEventId;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.ObjectiveRules;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityRulesPort;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

/**
 * Consumes {@code EventsDrawn} from {@code game.events}, drafting each event unless a {@code STALL} or paradox
 * cascade carried it into this era. A carried event already has its aggregate and era-index entry, so drafting it
 * again would corrupt its event stream and conflict with the era index; instead its per-era state (seal and
 * annihilation) is cleared for the new era before anything else in this era touches it — then any
 * CASCADE pending for this era re-applies its erasure on top of that clearing.
 */
@Component
class EventsDrawnGameEventHandler {

    private static final String CONSUMER = "futureevent.events-drawn";
    private static final GameEventIngestion.Spec SPEC = new GameEventIngestion.Spec("EventsDrawn", CONSUMER, 1);
    private static final String FUTURE_EVENT_AGGREGATE_TYPE = "FutureEvent";

    private final FutureEventRepository futureEvents;
    private final FutureEventEraIndexPort eraIndex;
    private final CascadeCarryForwardPort cascadeCarryForward;
    private final TimelineEventPublisher publisher;
    private final WeaverChainSagaUseCase weaverChainSaga;
    private final ProbabilityRulesPort rules;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final GameEventIngestion ingestion;

    EventsDrawnGameEventHandler(
            FutureEventRepository futureEvents,
            FutureEventEraIndexPort eraIndex,
            CascadeCarryForwardPort cascadeCarryForward,
            TimelineEventPublisher publisher,
            WeaverChainSagaUseCase weaverChainSaga,
            ProbabilityRulesPort rules,
            ObjectMapper objectMapper,
            Clock clock,
            GameEventIngestion ingestion) {
        this.futureEvents = futureEvents;
        this.eraIndex = eraIndex;
        this.cascadeCarryForward = cascadeCarryForward;
        this.publisher = publisher;
        this.weaverChainSaga = weaverChainSaga;
        this.rules = rules;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.ingestion = ingestion;
    }

    @Transactional(propagation = REQUIRES_NEW)
    public void pinRules(Message<Object> message) {
        ingestion
                .accept(message, new GameEventIngestion.Spec("GameStarted", "futureevent.rules", 1))
                .ifPresent(envelope -> {
                    var game = GameEventPayloads.read(objectMapper, message.getPayload(), GameStartedPayload.class);
                    if (!game.gameId().equals(envelope.gameId())) {
                        throw new IllegalArgumentException("Game identity mismatch");
                    }
                    var marks = game.objectiveMarkRules();
                    if (marks == null || marks.maxEras() != 5 || marks.maxMarksPerEra() != 1) {
                        throw new IllegalArgumentException("Invalid objective mark rules");
                    }
                    eraIndex.pinObjectiveRules(
                            game.gameId(),
                            new ObjectiveRules(
                                    marks.maxEras(),
                                    game.players().stream()
                                            .map(GameStartedPlayer::playerId)
                                            .toList()));
                });
    }

    @Transactional(propagation = REQUIRES_NEW)
    public void handle(Message<Object> message) {
        ingestion.accept(message, SPEC).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(objectMapper, message.getPayload(), EventsDrawnPayload.class);
            if (!payload.gameId().equals(envelope.gameId())) {
                throw new IllegalArgumentException("Reveal game mismatch");
            }
            if (eraIndex.objectiveEras(payload.gameId()) > 0) {
                openObjectiveEra(payload);
                return;
            }
            var alreadyIndexed = eraIndex.findByGameIdAndEraNumber(payload.gameId(), payload.eraNumber()).stream()
                    .map(IndexedEventId::eventId)
                    .collect(Collectors.toSet());
            var events = payload.events();
            for (int revealIndex = 0; revealIndex < events.size(); revealIndex++) {
                var futureEvent = events.get(revealIndex);
                if (alreadyIndexed.contains(futureEvent.eventId())) {
                    var carried = futureEvents.findById(futureEvent.eventId());
                    futureEvents.append(futureEvent.eventId(), carried.clearEraState());
                    continue;
                }
                var outcomes = futureEvent.outcomes().stream()
                        .map(o -> new Outcome(o.outcomeId(), o.description(), o.initialProbability()))
                        .toList();
                futureEvents.append(futureEvent.eventId(), new FutureEventDrafted(futureEvent.eventId(), outcomes));
                eraIndex.add(futureEvent.eventId(), payload.gameId(), payload.eraNumber(), revealIndex);
            }
            applyPendingCascades(payload.gameId(), payload.eraNumber(), alreadyIndexed);
        });
    }

    /**
     * Applies every CASCADE confirmed for this era, after every carried event's clearing above so the carried
     * erasure lands on top of the fresh state rather than being wiped by it. Settlement already rejects a
     * CASCADE whose event did not carry, so a pending row whose event is absent here is only a defensive drop.
     * Each carried event's pending rows are judged as one combined erasure, so row order never decides which one
     * applies: when the remaining eligible outcomes cannot hold it within the probability bounds, every row is
     * rejected privately and its outcome stays live.
     */
    private void applyPendingCascades(UUID gameId, int eraNumber, Set<UUID> carriedEventIds) {
        var carriedByEvent = new LinkedHashMap<UUID, List<CascadeCarryForward>>();
        for (var pending : cascadeCarryForward.findByGameAndEra(gameId, eraNumber)) {
            if (carriedEventIds.contains(pending.eventId())) {
                carriedByEvent
                        .computeIfAbsent(pending.eventId(), _ -> new ArrayList<>())
                        .add(pending);
            } else {
                reject(gameId, eraNumber, pending, "CARRY_FORWARD_EVENT_NOT_ACTIVE");
            }
        }
        carriedByEvent.forEach((eventId, pendings) -> applyCarriedErasure(gameId, eraNumber, eventId, pendings));
    }

    private void openObjectiveEra(EventsDrawnPayload payload) {
        var gameId = payload.gameId();
        int era = payload.eraNumber();
        if (eraIndex.opening(gameId, era).isPresent()) {
            return;
        }
        if (era < 1 || era > eraIndex.objectiveEras(gameId) || payload.events().isEmpty()) {
            throw new IllegalArgumentException("Invalid objective era");
        }
        var previous = era == 1
                ? List.<TerminalResolution>of()
                : eraIndex.settlement(gameId, era - 1)
                        .orElseThrow(() -> new IllegalStateException("Previous era is unsettled"))
                        .terminalResolutions();
        var carried = new LinkedHashSet<UUID>();
        var revealed = new LinkedHashSet<UUID>();
        for (var event : payload.events()) {
            var id = event.eventId();
            if (!revealed.add(id)) {
                throw new IllegalArgumentException("Repeated reveal");
            }
            restoreOrDraft(event, previous, carried);
            eraIndex.add(id, gameId, era, revealed.size() - 1);
        }
        applyPendingCascades(gameId, era, carried);
        var opening = new EraOpeningPublished(
                gameId,
                era,
                revealed.stream()
                        .map(futureEvents::findById)
                        .map(EraOpeningPublished.Event::snapshot)
                        .toList());
        var previousState = era == 1
                ? null
                : eraIndex.connections(gameId, era - 1)
                        .orElseThrow(() -> new IllegalStateException("Missing Weaver state for previous era"));
        var prior = previousState == null ? WeaverConnections.Lineage.EMPTY : previousState.lineage();
        var cards = new LinkedHashMap<UUID, WeaverConnections.Print>();
        for (var card : payload.events()) {
            var print = printedThemes(card);
            if (carried.contains(card.eventId())
                    && (previousState == null
                            || !print.equals(previousState.cards().get(card.eventId())))) {
                throw new IllegalArgumentException("Carried event changed printed themes");
            }
            cards.put(card.eventId(), print);
        }
        if (!eraIndex.open(opening)) {
            throw new IllegalStateException("Concurrent era opening");
        }
        activateReservation(payload);
        new ConnectionSettlement(eraIndex, publisher, clock)
                .save(gameId, era, null, WeaverConnections.open(prior, opening, cards));
        publisher.publish(TimelineEventEnvelope.create(
                gameId, "Era", gameId, TimelineEventEnvelope.SCHEMA_VERSION_V1, opening, clock));
    }

    private void activateReservation(EventsDrawnPayload payload) {
        var gameId = payload.gameId();
        int era = payload.eraNumber();
        if (era == 1) {
            return;
        }
        eraIndex.reservation(gameId, era - 1).ifPresent(reservation -> {
            var match = payload.events().stream()
                    .filter(card -> card.carryOverState() == CarryOverState.FRESH)
                    .filter(card -> reservation.catalogEventId().equals(card.catalogEventId()))
                    .flatMap(card -> card.outcomes().stream()
                            .filter(outcome ->
                                    Integer.valueOf(reservation.outcomeIndex()).equals(outcome.catalogOutcomeIndex()))
                            .map(outcome -> new ReservationBinding(card.eventId(), outcome.outcomeId())))
                    .findFirst();
            var prophet = new ProphetWriting(eraIndex, futureEvents, publisher, clock);
            if (match.isPresent()) {
                prophet.activate(
                        gameId,
                        era,
                        reservation,
                        match.get().eventId(),
                        match.get().outcomeId());
            } else {
                prophet.activate(gameId, era, reservation, null, null);
            }
        });
    }

    private record ReservationBinding(UUID eventId, UUID outcomeId) {}

    private static WeaverConnections.Print printedThemes(EventsDrawnFutureEvent card) {
        if (card.theme() == null || card.successorThemes() == null) {
            throw new IllegalArgumentException("Missing objective event themes");
        }
        return new WeaverConnections.Print(
                Theme.valueOf(card.theme().name()),
                card.successorThemes().stream()
                        .map(theme -> Theme.valueOf(theme.name()))
                        .toList());
    }

    private void restoreOrDraft(EventsDrawnFutureEvent event, List<TerminalResolution> previous, Set<UUID> carried) {
        var id = event.eventId();
        if (event.carryOverState() == CarryOverState.FRESH) {
            if (previous.stream().anyMatch(result -> result.eventId().equals(id))) {
                throw new IllegalArgumentException("Previous instance marked fresh");
            }
            var outcomes = event.outcomes().stream()
                    .map(o -> new Outcome(o.outcomeId(), o.description(), o.initialProbability()))
                    .toList();
            futureEvents.append(id, new FutureEventDrafted(id, outcomes));
            return;
        }
        if (!carried.isEmpty()
                || previous.stream()
                        .noneMatch(result -> result.eventId().equals(id)
                                && result.terminalState()
                                        .name()
                                        .equals(event.carryOverState().name()))) {
            throw new IllegalArgumentException("Invalid carry selection");
        }
        carried.add(id);
        var existing = futureEvents.findById(id);
        if (existing.resolved()) {
            throw new IllegalArgumentException("Resolved event cannot carry");
        }
        futureEvents.append(id, existing.clearEraState());
    }

    private void applyCarriedErasure(UUID gameId, int eraNumber, UUID eventId, List<CascadeCarryForward> pendings) {
        var futureEvent = futureEvents.findById(eventId);
        var targets = pendings.stream()
                .map(CascadeCarryForward::outcomeId)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        int floor = rules.probabilityFloor();
        int ceiling = rules.probabilityCeiling();
        // A carried re-erasure is never routed to a written outcome: the carry cleared the writing, and the rule
        // applies only to a direct Annihilate.
        var redistribution = ErasureRedistribution.proportional();
        if (!futureEvent.canAnnihilate(targets, floor, ceiling, redistribution)) {
            pendings.forEach(
                    pending -> reject(gameId, eraNumber, pending, SpecialRejectedEvent.REASON_ERASURE_OUT_OF_BOUNDS));
            return;
        }
        futureEvents.append(eventId, futureEvent.annihilateOutcomes(targets, floor, ceiling, redistribution));
        if (eraIndex.objectiveEras(gameId) == 0) {
            targets.forEach(outcomeId -> weaverChainSaga.annihilateOutcome(gameId, eraNumber, eventId, outcomeId));
        }
        for (var pending : pendings) {
            cascadeCarryForward.delete(gameId, eraNumber, eventId, pending.outcomeId());
            publisher.publish(TimelineEventEnvelope.create(
                    eventId,
                    FUTURE_EVENT_AGGREGATE_TYPE,
                    gameId,
                    TimelineEventEnvelope.SCHEMA_VERSION_V1,
                    new CascadeCarriedForwardEvent(gameId, eraNumber, eventId, pending.outcomeId()),
                    clock));
        }
    }

    private void reject(UUID gameId, int eraNumber, CascadeCarryForward pending, String reason) {
        cascadeCarryForward.delete(gameId, eraNumber, pending.eventId(), pending.outcomeId());
        publisher.publish(TimelineEventEnvelope.create(
                pending.eventId(),
                FUTURE_EVENT_AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new SpecialRejectedEvent(
                        gameId,
                        eraNumber,
                        pending.playerId(),
                        "CASCADE",
                        null,
                        pending.eventId(),
                        pending.outcomeId(),
                        reason),
                clock));
    }
}
