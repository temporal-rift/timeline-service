package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.TestcontainersConfiguration;
import io.github.temporalrift.timeline.TimelineServiceApplication;
import io.github.temporalrift.timeline.application.command.ConnectionSettlement;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Link;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Theme;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.futureevent.ProbabilityShift;
import io.github.temporalrift.timeline.domain.futureevent.SimultaneousShift;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.IndexedEventId;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.ObjectiveRules;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Reservation;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Lineage;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Print;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.TapestryState;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.ThreadStatus;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ContextConfiguration(classes = TimelineServiceApplication.class)
@Import({TestcontainersConfiguration.class, JpaFutureEventEraIndexAdapter.class, JsonMapper.class})
class JpaFutureEventEraIndexAdapterIT {

    // Keep this pre-refactor document independent of the current writer.
    private static final String SPENT_CONNECTIONS = """
            {
              "lineage": {
                "playerId": "00000000-0000-0000-0000-000000000001",
                "history": [
                  {"eventId":"00000000-0000-0000-0000-000000000011",
                   "outcomeId":"00000000-0000-0000-0000-000000000021","eraNumber":1},
                  {"eventId":"00000000-0000-0000-0000-000000000012",
                   "outcomeId":"00000000-0000-0000-0000-000000000022","eraNumber":2}
                ],
                "active": [
                  {"eventId":"00000000-0000-0000-0000-000000000011",
                   "outcomeId":"00000000-0000-0000-0000-000000000021","eraNumber":1},
                  {"eventId":"00000000-0000-0000-0000-000000000012",
                   "outcomeId":"00000000-0000-0000-0000-000000000022","eraNumber":2}
                ],
                "successors": ["SURVIVAL","ANOMALY"]
              },
              "cards": {
                "00000000-0000-0000-0000-000000000013": {"theme":"SURVIVAL","successors":["POLITICS","CONFLICT"]}
              },
              "matches": ["00000000-0000-0000-0000-000000000013"],
              "pending": {"eventId":"00000000-0000-0000-0000-000000000013",
                          "outcomeId":"00000000-0000-0000-0000-000000000023"},
              "tapestry": "SPENT",
              "failure": null
            }
            """;

    @Autowired
    FutureEventEraIndexPort eraIndex;

    @Autowired
    ObjectiveEraJpaRepository objectives;

    @Autowired
    JsonMapper mapper;

    @Test
    void pinsOriginalSeatOrderAcrossRedelivery() {
        var game = UUID.randomUUID();
        var seats = List.of(new UUID(0, 3), new UUID(0, 1), new UUID(0, 2));
        var rules = new ObjectiveRules(5, seats);
        eraIndex.pinObjectiveRules(game, rules);
        eraIndex.pinObjectiveRules(game, rules);
        var reordered = new ObjectiveRules(5, seats.reversed());
        assertThatThrownBy(() -> eraIndex.pinObjectiveRules(game, reordered)).isInstanceOf(IllegalStateException.class);
        assertThat(eraIndex.objectiveRules(game)).contains(rules);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void settlementUsesPersistedPersonalEvidenceAndCannotBeOverwritten(boolean reactive) {
        var game = UUID.randomUUID();
        var activist = UUID.randomUUID();
        var eraser = UUID.randomUUID();
        var event = UUID.randomUUID();
        var target = UUID.randomUUID();
        var other = UUID.randomUUID();
        var erasedEvent = UUID.randomUUID();
        var erased = UUID.randomUUID();
        var opening = List.of(
                new Outcome(target, "a", 40), new Outcome(other, "b", 40), new Outcome(UUID.randomUUID(), "c", 20));
        var board = FutureEvent.replay(event, List.of(new FutureEventDrafted(event, opening)));
        var second = FutureEvent.replay(
                erasedEvent,
                List.of(new FutureEventDrafted(
                        erasedEvent,
                        List.of(
                                new Outcome(erased, "x", 50),
                                new Outcome(UUID.randomUUID(), "y", 30),
                                new Outcome(UUID.randomUUID(), "z", 20)))));
        eraIndex.pinObjectiveRules(game, new ObjectiveRules(5, List.of(activist, eraser)));
        eraIndex.open(new EraOpeningPublished(
                game,
                1,
                List.of(EraOpeningPublished.Event.snapshot(board), EraOpeningPublished.Event.snapshot(second))));
        eraIndex.saveConnections(game, 1, WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of()));
        var campaign = new EraContributions.Campaign(activist, event, target, 50, false);
        var removal = new ObjectiveEvaluation(eraser, erasedEvent, erased, true, Reason.QUALIFIED);
        eraIndex.saveContributions(game, 1, new EraContributions(List.of(campaign), List.of(removal), List.of()));

        var shift = new SimultaneousShift(new ProbabilityShift.Push(target), 10);
        var result = board.applySimultaneousShifts(List.of(shift), 0, 90);
        var effect = EraContributions.Effect.of(
                reactive ? activist : UUID.randomUUID(),
                activist,
                EraContributions.Origin.ORDINARY,
                null,
                target,
                shift,
                result.directGains().getFirst());
        var phase = new EraContributions.Phase(event, 3, reactive, opening, List.of(effect));
        var earlier = eraIndex.contributions(game, 1).orElseThrow();
        eraIndex.saveContributions(game, 1, earlier.append(List.of(), List.of(), List.of(phase)));

        var events = mock(FutureEventRepository.class);
        given(events.findById(event)).willReturn(board);
        var settlement = new ConnectionSettlement(eraIndex, mock(TimelineEventPublisher.class), Clock.systemUTC());
        var terminal = new EraResolutionCompleted(
                game,
                1,
                List.of(
                        new TerminalResolution(event, 0, TerminalState.OUTCOME_APPLIED, other),
                        new TerminalResolution(erasedEvent, 1, TerminalState.STALLED, null)));
        var handoffs = mock(RoundHandoffPort.class);
        given(handoffs.lock(new Coordinate(game, 1, 1))).willReturn(settled("RALLY", activist, event, target));
        given(handoffs.lock(new Coordinate(game, 1, 2))).willReturn(settled("ANNIHILATE", eraser, erasedEvent, erased));
        given(handoffs.lock(new Coordinate(game, 1, 3)))
                .willReturn(new Handoff(true, new FrozenRound(List.of(), java.util.Set.of()), true, true));
        var completed = settlement.complete(terminal, events, handoffs);
        assertThat(completed.objectiveEvaluations())
                .containsExactlyInAnyOrder(
                        new ObjectiveEvaluation(activist, event, target, true, Reason.QUALIFIED),
                        new ObjectiveEvaluation(eraser, erasedEvent, erased, false, Reason.NOT_CLEAN));
        assertThatThrownBy(() -> eraIndex.complete(terminal)).isInstanceOf(IllegalStateException.class);
        assertThat(eraIndex.settlement(game, 1)).contains(completed);
        assertThat(eraIndex.contributions(game, 1).orElseThrow().phases()).containsExactly(phase);
    }

    private static Handoff settled(String kind, UUID player, UUID event, UUID outcome) {
        var action = new BufferedAction(
                ActionKind.SPECIAL_ACTION_PLAYED,
                null,
                kind,
                player,
                null,
                event,
                null,
                null,
                outcome,
                null,
                null,
                null,
                UUID.randomUUID());
        return new Handoff(true, new FrozenRound(List.of(action), java.util.Set.of()), true, false);
    }

    @Test
    void spentTapestryCannotBeRearmed() {
        var game = seedConnections(SPENT_CONNECTIONS);
        var player = UUID.fromString("00000000-0000-0000-0000-000000000001");
        var restored = eraIndex.connections(game, 3).orElseThrow();

        assertThat(restored.lineage().playerId()).isEqualTo(player);
        assertThat(restored.lineage().active()).hasSize(2);
        assertThat(restored.pending()).isNotNull();
        assertThat(restored.tapestry()).isEqualTo(TapestryState.SPENT);
        assertThat(restored.arm(player)).isSameAs(restored);
    }

    @Test
    void rejectsUnknownTapestryState() {
        var game = seedConnections(SPENT_CONNECTIONS.replace("SPENT", "INVALID"));

        assertThatThrownBy(() -> eraIndex.connections(game, 3)).isInstanceOf(tools.jackson.core.JacksonException.class);
    }

    private UUID seedConnections(String json) {
        var game = UUID.randomUUID();
        eraIndex.pinObjectiveRules(game, new ObjectiveRules(5, List.of(UUID.randomUUID())));
        assertThat(eraIndex.open(new EraOpeningPublished(game, 3, List.of()))).isTrue();
        assertThat(objectives.saveConnections(game, 3, json)).isOne();
        return game;
    }

    @Test
    void consumedTapestrySurvivesReload() {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        var event = UUID.randomUUID();
        var outcome = UUID.randomUUID();
        var opening = new EraOpeningPublished(
                game,
                3,
                List.of(new EraOpeningPublished.Event(
                        event,
                        List.of(
                                new EraOpeningPublished.Branch(outcome, 60, true),
                                new EraOpeningPublished.Branch(UUID.randomUUID(), 40, true)))));
        eraIndex.pinObjectiveRules(game, new ObjectiveRules(5, List.of(UUID.randomUUID())));
        assertThat(eraIndex.open(opening)).isTrue();
        var links = List.of(
                new Link(UUID.randomUUID(), UUID.randomUUID(), 1), new Link(UUID.randomUUID(), UUID.randomUUID(), 2));
        var lineage = new Lineage(player, links, links, List.of(Theme.SURVIVAL, Theme.ANOMALY));
        var cards = Map.of(event, new Print(Theme.SURVIVAL, List.of(Theme.POLITICS, Theme.CONFLICT)));
        var armed = WeaverConnections.open(lineage, opening, cards)
                .thread(player, new Target(event, outcome), ThreadStatus.LIVE)
                .arm(player);
        eraIndex.saveConnections(game, 3, armed);
        assertThat(eraIndex.connections(game, 3)).contains(armed);
        assertStoredTapestry(game, 3, TapestryState.ARMED);
        var spent = armed.disarm();
        eraIndex.saveConnections(game, 3, spent);
        assertStoredTapestry(game, 3, TapestryState.SPENT);
        var restored = eraIndex.connections(game, 3).orElseThrow();
        assertThat(restored.tapestry()).isEqualTo(TapestryState.SPENT);
        assertThat(restored.arm(player).protects(event, outcome)).isFalse();
    }

    private void assertStoredTapestry(UUID game, int eraNumber, TapestryState expected) {
        var stored = mapper.readTree(objectives
                .findByGameIdAndEraNumber(game, eraNumber, ObjectiveEraJpaRepository.Connections.class)
                .orElseThrow()
                .connections());
        assertThat(stored.required("tapestry").asString()).isEqualTo(expected.name());
    }

    @Test
    void objectiveOpeningIsImmutableAcrossDeliveriesAndPrivateStateChanges() {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var outcome = UUID.randomUUID();
        var reference = new EraOpeningPublished(
                game,
                1,
                List.of(new EraOpeningPublished.Event(
                        event,
                        List.of(
                                new EraOpeningPublished.Branch(outcome, 60, true),
                                new EraOpeningPublished.Branch(UUID.randomUUID(), 40, true)))));
        eraIndex.pinObjectiveRules(game, new ObjectiveRules(5, List.of(UUID.randomUUID())));
        assertThat(eraIndex.objectiveEras(game)).isEqualTo(5);
        assertThat(eraIndex.open(reference)).isTrue();
        var writing = new Writing(UUID.randomUUID(), event, outcome, 61);
        eraIndex.saveWriting(game, 1, writing);
        var reservation = new Reservation(writing.playerId(), UUID.randomUUID(), 1);
        assertThat(eraIndex.reserve(game, 1, reservation)).isTrue();
        assertThat(eraIndex.reserve(game, 1, new Reservation(writing.playerId(), UUID.randomUUID(), 0)))
                .isFalse();
        assertThat(eraIndex.reservation(game, 1)).contains(reservation);
        assertThat(eraIndex.reservation(game, 2)).isEmpty();
        var cards = Map.of(event, new Print(Theme.SURVIVAL, List.of(Theme.POLITICS, Theme.CONFLICT)));
        var state = WeaverConnections.open(Lineage.EMPTY, reference, cards)
                .thread(UUID.randomUUID(), new Target(event, outcome), ThreadStatus.LIVE);
        eraIndex.saveConnections(game, 1, state);
        var campaign = new EraContributions.Campaign(UUID.randomUUID(), event, outcome, 70, false);
        var contributions = new EraContributions(List.of(campaign), List.of(), List.of());
        eraIndex.saveContributions(game, 1, contributions);
        assertThat(eraIndex.contributions(game, 1)).contains(contributions);
        assertThat(eraIndex.contributions(game, 2)).isEmpty();
        assertStoredTapestry(game, 1, TapestryState.AVAILABLE);
        assertThat(eraIndex.connections(game, 1)).contains(state);
        assertThat(eraIndex.connections(game, 2)).isEmpty();
        assertThat(eraIndex.open(new EraOpeningPublished(game, 1, List.of()))).isFalse();
        assertThat(eraIndex.opening(game, 1)).contains(reference);
        assertThat(eraIndex.writing(game, 1)).contains(writing);
        assertThat(eraIndex.writing(game, 2)).isEmpty();
        var result = new EraResolutionCompleted(
                game, 1, List.of(new TerminalResolution(event, 0, TerminalState.STALLED, null)));
        eraIndex.complete(result);
        assertThat(eraIndex.settlement(game, 1)).contains(result);
    }

    @Test
    void settledEraRejectsNewReservationsAndWritings() {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        eraIndex.pinObjectiveRules(game, new ObjectiveRules(5, List.of(UUID.randomUUID())));
        eraIndex.open(new EraOpeningPublished(game, 1, List.of()));
        eraIndex.complete(new EraResolutionCompleted(game, 1, List.of()));

        assertThat(eraIndex.reserve(game, 1, new Reservation(player, UUID.randomUUID(), 0)))
                .isFalse();
        assertThat(eraIndex.reservation(game, 1)).isEmpty();
        var writing = new Writing(player, UUID.randomUUID(), UUID.randomUUID(), null);
        assertThatThrownBy(() -> eraIndex.saveWriting(game, 1, writing)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> eraIndex.saveContributions(game, 1, EraContributions.EMPTY))
                .isInstanceOf(IllegalStateException.class);
        assertThat(eraIndex.writing(game, 1)).isEmpty();
    }

    @Test
    void findByGameIdAndEraNumber_returnsRowsInRevealIndexOrder_regardlessOfInsertionOrder() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var eventId0 = UUID.randomUUID();
        var eventId1 = UUID.randomUUID();
        var eventId2 = UUID.randomUUID();

        eraIndex.add(eventId2, gameId, eraNumber, 2);
        eraIndex.add(eventId0, gameId, eraNumber, 0);
        eraIndex.add(eventId1, gameId, eraNumber, 1);

        assertThat(eraIndex.findByGameIdAndEraNumber(gameId, eraNumber))
                .extracting(IndexedEventId::eventId)
                .containsExactly(eventId0, eventId1, eventId2);
    }
}
