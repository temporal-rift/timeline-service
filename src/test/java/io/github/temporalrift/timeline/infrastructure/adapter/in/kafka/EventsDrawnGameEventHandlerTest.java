package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.messaging.support.MessageBuilder;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.CarryOverState;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EventTheme;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EventsDrawnFutureEvent;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EventsDrawnOutcome;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EventsDrawnPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.GameStartedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.GameStartedPlayer;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.ObjectiveMarkRules;
import io.github.temporalrift.timeline.domain.event.CascadeCarriedForwardEvent;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.EraStateCleared;
import io.github.temporalrift.timeline.domain.event.ForesightReservationChanged;
import io.github.temporalrift.timeline.domain.event.ForesightReservationChanged.Status;
import io.github.temporalrift.timeline.domain.event.ForesightWritingStateChanged;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.OutcomeAnnihilated;
import io.github.temporalrift.timeline.domain.event.SpecialRejectedEvent;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Theme;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort.CascadeCarryForward;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Reservation;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.GameScope;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ProcessedEventPort;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

@ExtendWith(MockitoExtension.class)
class EventsDrawnGameEventHandlerTest {

    private static final String EVENT_TYPE = "EventsDrawn";
    private static final String CONSUMER = "futureevent.events-drawn";

    @Mock
    ProcessedEventPort processedEvents;

    @Mock
    GameEventSkipMetrics skipMetrics;

    @Mock
    GameScope gameScope;

    @Mock
    FutureEventRepository futureEvents;

    @Mock
    FutureEventEraIndexPort eraIndex;

    @Mock
    CascadeCarryForwardPort cascadeCarryForward;

    @Mock
    TimelineEventPublisher publisher;

    @Mock
    ProbabilityRulesPort rules;

    @Spy
    ObjectMapper objectMapper = JsonMapper.builder().findAndAddModules().build();

    private final Clock clock = Clock.fixed(Instant.parse("2026-08-09T00:00:00Z"), ZoneOffset.UTC);

    private EventsDrawnGameEventHandler consumer;

    @BeforeEach
    void setUp() {
        lenient().when(eraIndex.objectiveEras(any())).thenCallRealMethod();
        lenient().when(rules.probabilityFloor()).thenReturn(0);
        lenient().when(rules.probabilityCeiling()).thenReturn(90);
        lenient().when(gameScope.admits(any())).thenReturn(true);
        consumer = new EventsDrawnGameEventHandler(
                futureEvents,
                eraIndex,
                cascadeCarryForward,
                publisher,
                rules,
                objectMapper,
                clock,
                new GameEventIngestion(processedEvents, skipMetrics, gameScope));
    }

    @Test
    void gameStartedPinsOriginalSeatsInPayloadOrder() {
        var game = UUID.randomUUID();
        var first = new GameStartedPlayer(new UUID(0, 3), "Ada");
        var second = new GameStartedPlayer(new UUID(0, 1), "Lin");
        var third = new GameStartedPlayer(new UUID(0, 2), "Sol");
        var payload = new GameStartedPayload(
                game, UUID.randomUUID(), List.of(first, second, third), 3, 21, new ObjectiveMarkRules(5, 1));
        var event = UUID.randomUUID();
        var message = MessageBuilder.fromMessage(KafkaTestMessages.withHeaders(payload, event, "GameStarted", 1))
                .setHeader("gameId", game.toString())
                .build();
        given(processedEvents.claim(event, "futureevent.rules")).willReturn(true, false);

        consumer.pinRules(message);
        consumer.pinRules(message);

        then(eraIndex)
                .should()
                .pinObjectiveRules(
                        game,
                        new FutureEventEraIndexPort.ObjectiveRules(
                                5, List.of(first.playerId(), second.playerId(), third.playerId())));
    }

    @Test
    void objectiveOpeningRestoresLiveWeightsAndAppliesOnlySelectedCarry() {
        var game = UUID.randomUUID();
        var id = UUID.randomUUID();
        var other = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var z = UUID.randomUUID();
        var catalog = UUID.randomUUID();
        var prophet = UUID.randomUUID();
        var carried = FutureEvent.replay(
                id,
                List.of(new FutureEventDrafted(
                        id, List.of(new Outcome(x, "a", 0), new Outcome(y, "b", 65), new Outcome(z, "c", 35)))));
        var payload = new EventsDrawnPayload(
                game,
                2,
                List.of(new EventsDrawnFutureEvent(
                        id,
                        catalog,
                        EventTheme.SURVIVAL,
                        List.of(EventTheme.INFRASTRUCTURE, EventTheme.POLITICS),
                        "selected",
                        List.of(
                                new EventsDrawnOutcome(x, 0, "a", 50),
                                new EventsDrawnOutcome(y, 1, "b", 30),
                                new EventsDrawnOutcome(z, 2, "c", 20)),
                        CarryOverState.STALLED)));
        given(processedEvents.claim(any(), eq(CONSUMER))).willReturn(true);
        pinRules(game);
        given(eraIndex.reservation(game, 1)).willReturn(Optional.of(new Reservation(prophet, catalog, 1)));
        given(eraIndex.connections(game, 1))
                .willReturn(Optional.of(WeaverConnections.atOpening(
                        WeaverConnections.Lineage.EMPTY,
                        Map.of(
                                id,
                                new WeaverConnections.Print(
                                        Theme.SURVIVAL, List.of(Theme.INFRASTRUCTURE, Theme.POLITICS))),
                        List.of())));
        given(eraIndex.settlement(game, 1))
                .willReturn(Optional.of(new EraResolutionCompleted(
                        game,
                        1,
                        List.of(
                                new TerminalResolution(other, 0, TerminalState.CASCADED, null),
                                new TerminalResolution(id, 1, TerminalState.STALLED, null)))));
        given(futureEvents.findById(id)).willReturn(carried);
        given(cascadeCarryForward.findByGameAndEra(game, 2))
                .willReturn(List.of(new CascadeCarryForward(UUID.randomUUID(), id, x)));
        var expected = new EraOpeningPublished(
                game,
                2,
                List.of(new EraOpeningPublished.Event(
                        id,
                        List.of(
                                new EraOpeningPublished.Branch(x, 0, false),
                                new EraOpeningPublished.Branch(y, 65, true),
                                new EraOpeningPublished.Branch(z, 35, true)))));
        given(eraIndex.open(expected)).willReturn(true);
        consumer.handle(KafkaTestMessages.withHeaders(payload, UUID.randomUUID(), EVENT_TYPE, 1));
        given(eraIndex.opening(game, 2)).willReturn(Optional.of(expected));
        consumer.handle(KafkaTestMessages.withHeaders(payload, UUID.randomUUID(), EVENT_TYPE, 1));
        then(futureEvents).should(never()).append(eq(id), any(FutureEventDrafted.class));
        then(futureEvents).should().append(eq(id), any(EraStateCleared.class));
        then(eraIndex).should().add(id, game, 2, 0);
        then(futureEvents).should(never()).findById(other);
        then(publisher).should().publish(argThat(message -> expected.equals(message.payload())));
        var expired = new ForesightReservationChanged(game, 2, prophet, 2, catalog, 1, Status.EXPIRED, null, null);
        var order = inOrder(publisher);
        order.verify(publisher).publish(argThat(message -> expired.equals(message.payload())));
        order.verify(publisher).publish(argThat(message -> expected.equals(message.payload())));
        then(eraIndex).should(never()).saveWriting(any(), anyInt(), any());
    }

    @Test
    void reservationActivatesAgainstFreshPrintedIndexBeforeOpeningAndOnlyOnce() {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        var catalog = UUID.randomUUID();
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var z = UUID.randomUUID();
        var fresh = FutureEvent.replay(
                id,
                List.of(new FutureEventDrafted(
                        id, List.of(new Outcome(x, "a", 50), new Outcome(y, "b", 30), new Outcome(z, "c", 20)))));
        var carryId = UUID.randomUUID();
        var carryX = UUID.randomUUID();
        var carryY = UUID.randomUUID();
        var carryZ = UUID.randomUUID();
        var carried = FutureEvent.replay(
                carryId,
                List.of(new FutureEventDrafted(
                        carryId,
                        List.of(
                                new Outcome(carryX, "a", 50),
                                new Outcome(carryY, "b", 30),
                                new Outcome(carryZ, "c", 20)))));
        var carry = new EventsDrawnFutureEvent(
                carryId,
                catalog,
                EventTheme.SURVIVAL,
                List.of(EventTheme.INFRASTRUCTURE, EventTheme.POLITICS),
                "carried",
                List.of(
                        new EventsDrawnOutcome(carryX, 0, "a", 50),
                        new EventsDrawnOutcome(carryY, 1, "b", 30),
                        new EventsDrawnOutcome(carryZ, 2, "c", 20)),
                CarryOverState.STALLED);
        var payload = new EventsDrawnPayload(
                game,
                5,
                List.of(
                        carry,
                        new EventsDrawnFutureEvent(
                                id,
                                catalog,
                                EventTheme.SURVIVAL,
                                List.of(EventTheme.INFRASTRUCTURE, EventTheme.POLITICS),
                                "fresh",
                                List.of(
                                        new EventsDrawnOutcome(x, 0, "a", 50),
                                        new EventsDrawnOutcome(y, 1, "b", 30),
                                        new EventsDrawnOutcome(z, 2, "c", 20)),
                                CarryOverState.FRESH)));
        given(processedEvents.claim(any(), eq(CONSUMER))).willReturn(true);
        pinRules(game);
        given(eraIndex.connections(game, 4))
                .willReturn(Optional.of(WeaverConnections.atOpening(
                        WeaverConnections.Lineage.EMPTY,
                        Map.of(
                                carryId,
                                new WeaverConnections.Print(
                                        Theme.SURVIVAL, List.of(Theme.INFRASTRUCTURE, Theme.POLITICS))),
                        List.of())));
        given(eraIndex.settlement(game, 4))
                .willReturn(Optional.of(new EraResolutionCompleted(
                        game, 4, List.of(new TerminalResolution(carryId, 0, TerminalState.STALLED, null)))));
        given(eraIndex.reservation(game, 4)).willReturn(Optional.of(new Reservation(player, catalog, 1)));
        given(futureEvents.findById(id)).willReturn(fresh);
        given(futureEvents.findById(carryId)).willReturn(carried);
        var opening = new EraOpeningPublished(
                game,
                5,
                List.of(EraOpeningPublished.Event.snapshot(carried), EraOpeningPublished.Event.snapshot(fresh)));
        given(eraIndex.open(opening)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, UUID.randomUUID(), EVENT_TYPE, 1));
        given(eraIndex.opening(game, 5)).willReturn(Optional.of(opening));
        consumer.handle(KafkaTestMessages.withHeaders(payload, UUID.randomUUID(), EVENT_TYPE, 1));

        then(eraIndex).should().saveWriting(game, 5, new Writing(player, id, y, null));
        then(eraIndex).should().add(carryId, game, 5, 0);
        then(eraIndex).should().add(id, game, 5, 1);
        assertThat(carried.writtenOutcome()).isEmpty();
        assertThat(fresh.writtenOutcome().orElseThrow().outcomeId()).isEqualTo(y);
        assertThat(fresh.writtenOutcome().orElseThrow().roundNumber()).isZero();
        var activated = new ForesightReservationChanged(game, 5, player, 5, catalog, 1, Status.ACTIVATED, id, y);
        var order = inOrder(publisher);
        order.verify(publisher).publish(argThat(message -> activated.equals(message.payload())));
        order.verify(publisher).publish(argThat(message -> message.payload() instanceof ForesightWritingStateChanged));
        order.verify(publisher).publish(argThat(message -> opening.equals(message.payload())));
    }

    static Stream<ObjectiveMarkRules> invalidLaunchRules() {
        return Stream.of(
                null, new ObjectiveMarkRules(0, 1), new ObjectiveMarkRules(4, 1), new ObjectiveMarkRules(5, 2));
    }

    @ParameterizedTest
    @MethodSource("invalidLaunchRules")
    void invalidLaunchCannotPinRules(ObjectiveMarkRules rules) {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var players = List.of(new GameStartedPlayer(UUID.randomUUID(), "Ada"));
        var payload = new GameStartedPayload(game, UUID.randomUUID(), players, 1, 21, rules);
        var message = MessageBuilder.fromMessage(KafkaTestMessages.withHeaders(payload, event, "GameStarted", 1))
                .setHeader("gameId", game.toString())
                .build();
        given(processedEvents.claim(event, "futureevent.rules")).willReturn(true);

        assertThatThrownBy(() -> consumer.pinRules(message)).isInstanceOf(IllegalArgumentException.class);
        then(eraIndex).should(never()).pinObjectiveRules(any(), any());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 6})
    void rejectsEmptyOpeningOrEraOutsideLaunchBounds(int era) {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        pinRules(game);
        given(processedEvents.claim(event, CONSUMER)).willReturn(true);
        var draw = era == 1 ? new EventsDrawnPayload(game, era, List.of()) : validDraw(game, era);
        var message = KafkaTestMessages.withHeaders(draw, event, EVENT_TYPE, 1);

        assertThatThrownBy(() -> consumer.handle(message))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid objective era");
        then(futureEvents).shouldHaveNoInteractions();
        then(publisher).shouldHaveNoInteractions();
    }

    private static EventsDrawnPayload validDraw(UUID game, int era) {
        return new EventsDrawnPayload(
                game,
                era,
                List.of(new EventsDrawnFutureEvent(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        EventTheme.SURVIVAL,
                        List.of(EventTheme.INFRASTRUCTURE, EventTheme.POLITICS),
                        "draw",
                        List.of(
                                new EventsDrawnOutcome(UUID.randomUUID(), 0, "a", 50),
                                new EventsDrawnOutcome(UUID.randomUUID(), 1, "b", 30),
                                new EventsDrawnOutcome(UUID.randomUUID(), 2, "c", 20)),
                        CarryOverState.FRESH)));
    }

    @Test
    void revealBeforeGameStartedCannotDraftOrPublish() {
        var game = UUID.randomUUID();
        var id = UUID.randomUUID();
        var draw = validDraw(game, 1);
        given(processedEvents.claim(id, CONSUMER)).willReturn(true);
        var message = KafkaTestMessages.withHeaders(draw, id, EVENT_TYPE, 1);
        assertThatThrownBy(() -> consumer.handle(message))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Missing game rules");
        then(futureEvents).shouldHaveNoInteractions();
        then(publisher).shouldHaveNoInteractions();
        then(cascadeCarryForward).shouldHaveNoInteractions();
    }

    @Test
    @DisplayName("matching event type — drafts one FutureEvent and one index row per drawn event")
    void handle_matchingEventType_draftsFutureEventsAndIndexRows() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var futureEventId1 = UUID.randomUUID();
        var futureEventId2 = UUID.randomUUID();
        pinRules(gameId);
        given(eraIndex.open(any())).willReturn(true);
        var payload = new EventsDrawnPayload(
                gameId, eraNumber, List.of(freshCard(futureEventId1), freshCard(futureEventId2)));
        given(processedEvents.claim(eventId, CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, EVENT_TYPE, 1));

        then(futureEvents).should().append(eq(futureEventId1), any(FutureEventDrafted.class));
        then(futureEvents).should().append(eq(futureEventId2), any(FutureEventDrafted.class));
        then(eraIndex).should().add(futureEventId1, gameId, eraNumber, 0);
        then(eraIndex).should().add(futureEventId2, gameId, eraNumber, 1);
    }

    @Test
    @DisplayName("unrelated event type — ignored")
    void handle_unrelatedEventType_ignored() {
        consumer.handle(KafkaTestMessages.withHeaders(List.of(), UUID.randomUUID(), "EraStarted", 1));

        then(processedEvents).should(never()).claim(any(), any());
        then(futureEvents).should(never()).append(any(), any());
    }

    private void pinRules(UUID game) {
        given(eraIndex.objectiveRules(game))
                .willReturn(Optional.of(new FutureEventEraIndexPort.ObjectiveRules(5, List.of(UUID.randomUUID()))));
    }

    private EventsDrawnFutureEvent freshCard(UUID id) {
        var outcome = UUID.randomUUID();
        given(futureEvents.findById(id))
                .willReturn(FutureEvent.replay(
                        id, List.of(new FutureEventDrafted(id, List.of(new Outcome(outcome, "a", 100))))));
        return new EventsDrawnFutureEvent(
                id,
                UUID.randomUUID(),
                EventTheme.SURVIVAL,
                List.of(EventTheme.INFRASTRUCTURE, EventTheme.POLITICS),
                "fresh",
                List.of(new EventsDrawnOutcome(outcome, 0, "a", 100)),
                CarryOverState.FRESH);
    }

    private void givenPreviousCascade(UUID game, UUID id) {
        pinRules(game);
        given(eraIndex.open(any())).willReturn(true);
        given(eraIndex.connections(game, 1))
                .willReturn(Optional.of(WeaverConnections.atOpening(
                        WeaverConnections.Lineage.EMPTY,
                        Map.of(
                                id,
                                new WeaverConnections.Print(
                                        Theme.SURVIVAL, List.of(Theme.INFRASTRUCTURE, Theme.POLITICS))),
                        List.of())));
        given(eraIndex.settlement(game, 1))
                .willReturn(Optional.of(new EraResolutionCompleted(
                        game, 1, List.of(new TerminalResolution(id, 0, TerminalState.CASCADED, null)))));
    }

    @Test
    @DisplayName("confirmed CASCADE pending for this era, whose target carried in — erases the outcome and "
            + "publishes CascadeCarriedForward")
    void handle_confirmedCascadePendingForCarriedEvent_erasesOutcomeAndPublishes() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var eraNumber = 2;
        var carriedOverEventId = UUID.randomUUID();
        var erasedOutcomeId = UUID.randomUUID();
        var otherOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();
        var player = UUID.randomUUID();
        var carried = FutureEvent.replay(
                carriedOverEventId,
                List.of(new FutureEventDrafted(
                        carriedOverEventId,
                        List.of(
                                new Outcome(erasedOutcomeId, "a", 40),
                                new Outcome(otherOutcomeId, "b", 35),
                                new Outcome(thirdOutcomeId, "c", 25)))));
        given(processedEvents.claim(eventId, CONSUMER)).willReturn(true);
        givenPreviousCascade(gameId, carriedOverEventId);
        given(futureEvents.findById(carriedOverEventId)).willReturn(carried);
        given(cascadeCarryForward.findByGameAndEra(gameId, eraNumber))
                .willReturn(List.of(new CascadeCarryForward(player, carriedOverEventId, erasedOutcomeId)));
        var payload = new EventsDrawnPayload(
                gameId,
                eraNumber,
                List.of(new EventsDrawnFutureEvent(
                        carriedOverEventId,
                        UUID.randomUUID(),
                        EventTheme.SURVIVAL,
                        List.of(EventTheme.INFRASTRUCTURE, EventTheme.POLITICS),
                        "carried",
                        List.of(
                                new EventsDrawnOutcome(erasedOutcomeId, null, "a", 40),
                                new EventsDrawnOutcome(otherOutcomeId, null, "b", 35),
                                new EventsDrawnOutcome(thirdOutcomeId, null, "c", 25)),
                        CarryOverState.CASCADED)));

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, EVENT_TYPE, 1));

        assertThat(carried.outcomes())
                .filteredOn(o -> o.outcomeId().equals(erasedOutcomeId))
                .allSatisfy(o -> assertThat(o.annihilated()).isTrue());
        then(cascadeCarryForward).should().delete(gameId, eraNumber, carriedOverEventId, erasedOutcomeId);
        then(publisher).should().publish(argThat(message -> message.payload() instanceof CascadeCarriedForwardEvent));
    }

    @Test
    @DisplayName("two pending CASCADEs for one carried event — judged together, both rejected in any row order")
    void handle_twoPendingCascadesForOneCarriedEvent_areJudgedTogether() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var eraNumber = 2;
        var carriedOverEventId = UUID.randomUUID();
        var outcomeA = UUID.randomUUID();
        var outcomeB = UUID.randomUUID();
        var outcomeC = UUID.randomUUID();
        var playerA = UUID.randomUUID();
        var playerB = UUID.randomUUID();
        var carried = FutureEvent.replay(
                carriedOverEventId,
                List.of(new FutureEventDrafted(
                        carriedOverEventId,
                        List.of(
                                new Outcome(outcomeA, "a", 40),
                                new Outcome(outcomeB, "b", 35),
                                new Outcome(outcomeC, "c", 25)))));
        given(processedEvents.claim(eventId, CONSUMER)).willReturn(true);
        givenPreviousCascade(gameId, carriedOverEventId);
        given(futureEvents.findById(carriedOverEventId)).willReturn(carried);
        given(cascadeCarryForward.findByGameAndEra(gameId, eraNumber))
                .willReturn(List.of(
                        new CascadeCarryForward(playerA, carriedOverEventId, outcomeA),
                        new CascadeCarryForward(playerB, carriedOverEventId, outcomeB)));
        var payload = new EventsDrawnPayload(
                gameId,
                eraNumber,
                List.of(new EventsDrawnFutureEvent(
                        carriedOverEventId,
                        UUID.randomUUID(),
                        EventTheme.SURVIVAL,
                        List.of(EventTheme.INFRASTRUCTURE, EventTheme.POLITICS),
                        "carried",
                        List.of(
                                new EventsDrawnOutcome(outcomeA, null, "a", 40),
                                new EventsDrawnOutcome(outcomeB, null, "b", 35),
                                new EventsDrawnOutcome(outcomeC, null, "c", 25)),
                        CarryOverState.CASCADED)));

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, EVENT_TYPE, 1));

        // Erasing A and B together would leave C alone at 100%, past the ceiling, so neither row applies.
        assertThat(carried.outcomes())
                .extracting(Outcome::probability, Outcome::annihilated)
                .containsExactly(tuple(40, false), tuple(35, false), tuple(25, false));
        then(cascadeCarryForward).should().delete(gameId, eraNumber, carriedOverEventId, outcomeA);
        then(cascadeCarryForward).should().delete(gameId, eraNumber, carriedOverEventId, outcomeB);
        then(futureEvents).should(never()).append(eq(carriedOverEventId), any(OutcomeAnnihilated.class));
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        assertThat(captor.getAllValues().stream()
                        .map(TimelineEventEnvelope::payload)
                        .filter(SpecialRejectedEvent.class::isInstance)
                        .map(SpecialRejectedEvent.class::cast)
                        .toList())
                .extracting(
                        SpecialRejectedEvent::specialAction,
                        SpecialRejectedEvent::playerId,
                        SpecialRejectedEvent::targetEventId,
                        SpecialRejectedEvent::targetOutcomeId,
                        SpecialRejectedEvent::reason)
                .containsExactly(
                        tuple("CASCADE", playerA, carriedOverEventId, outcomeA, "ERASURE_OUT_OF_BOUNDS"),
                        tuple("CASCADE", playerB, carriedOverEventId, outcomeB, "ERASURE_OUT_OF_BOUNDS"));
    }

    @Test
    @DisplayName("CASCADE pending for an event that did not carry into this era — rejected and reported")
    void handle_cascadePendingForEventNotCarriedIn_rejectedAndReported() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var eraNumber = 2;
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var player = UUID.randomUUID();
        given(processedEvents.claim(eventId, CONSUMER)).willReturn(true);
        givenPreviousCascade(gameId, targetEventId);
        given(cascadeCarryForward.findByGameAndEra(gameId, eraNumber))
                .willReturn(List.of(new CascadeCarryForward(player, targetEventId, targetOutcomeId)));
        var payload = new EventsDrawnPayload(gameId, eraNumber, List.of(freshCard(UUID.randomUUID())));

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, EVENT_TYPE, 1));

        then(cascadeCarryForward).should().delete(gameId, eraNumber, targetEventId, targetOutcomeId);
        then(futureEvents).should(never()).findById(targetEventId);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var rejected = (SpecialRejectedEvent) captor.getAllValues().getFirst().payload();
        assertThat(rejected.specialAction()).isEqualTo("CASCADE");
        assertThat(rejected.targetEventId()).isEqualTo(targetEventId);
        assertThat(rejected.targetOutcomeId()).isEqualTo(targetOutcomeId);
        assertThat(rejected.reason()).isEqualTo("CARRY_FORWARD_EVENT_NOT_ACTIVE");
    }

    @Test
    @DisplayName("duplicate eventId — no drafting")
    void handle_duplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                new EventsDrawnPayload(UUID.randomUUID(), 1, List.of()), eventId, EVENT_TYPE, 1));

        then(futureEvents).should(never()).append(any(), any());
        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
    }

    @Test
    @DisplayName("payload omitting carryOverState — rejected, no event drafted")
    void handle_payloadOmittingCarryOverState_rejected() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, CONSUMER)).willReturn(true);
        var json = """
                {"gameId":"%s","eraNumber":1,"events":[{"eventId":"%s","title":"t","outcomes":[]}]}
                """.formatted(UUID.randomUUID(), UUID.randomUUID());

        var payload = KafkaTestMessages.withHeaders(json.getBytes(StandardCharsets.UTF_8), eventId, EVENT_TYPE, 1);

        assertThatThrownBy(() -> consumer.handle(payload)).isInstanceOf(RuntimeException.class);

        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    @DisplayName("payload with retired isCascaded field instead of carryOverState — rejected, no event drafted")
    void handle_payloadWithRetiredIsCascadedField_rejected() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, CONSUMER)).willReturn(true);
        var json = """
                {"gameId":"%s","eraNumber":1,"events":[{"eventId":"%s","title":"t","outcomes":[],"isCascaded":false}]}
                """.formatted(UUID.randomUUID(), UUID.randomUUID());

        var payload = KafkaTestMessages.withHeaders(json.getBytes(StandardCharsets.UTF_8), eventId, EVENT_TYPE, 1);

        assertThatThrownBy(() -> consumer.handle(payload)).isInstanceOf(RuntimeException.class);

        then(futureEvents).should(never()).append(any(), any());
    }
}
