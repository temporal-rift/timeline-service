package io.github.temporalrift.timeline.application.command;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import io.github.temporalrift.timeline.application.port.in.ResolveEraUseCase;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.event.AdjustedBandsPublished;
import io.github.temporalrift.timeline.domain.event.AnnihilationResolved;
import io.github.temporalrift.timeline.domain.event.CorruptInversionConfirmed;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.ForesightReservationChanged;
import io.github.temporalrift.timeline.domain.event.ForesightWritingStateChanged;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.MimicCopyResolved;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.OutcomeAnnihilated;
import io.github.temporalrift.timeline.domain.event.OutcomeWritten;
import io.github.temporalrift.timeline.domain.event.ProbabilityStateRevealed;
import io.github.temporalrift.timeline.domain.event.ResolutionFailed;
import io.github.temporalrift.timeline.domain.event.SpecialRejectedEvent;
import io.github.temporalrift.timeline.domain.event.ThreadRejectedEvent;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Link;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Theme;
import io.github.temporalrift.timeline.domain.futureevent.CardGrade;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions;
import io.github.temporalrift.timeline.domain.futureevent.FixedDraw;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.FutureEventNotFoundException;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.futureevent.ProbabilityBand;
import io.github.temporalrift.timeline.domain.futureevent.ProbabilityShift;
import io.github.temporalrift.timeline.domain.futureevent.SimultaneousShift;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.IndexedEventId;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityBandRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ProcessedEventPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ForesightMode;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.Reservation;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;
import io.github.temporalrift.timeline.domain.port.out.ScanEntitlementPort;
import io.github.temporalrift.timeline.domain.port.out.ScanEntitlementPort.ScanEntitlement;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Lineage;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.TapestryState;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.ThreadStatus;

@ExtendWith(MockitoExtension.class)
class ReplayRoundActionsCommandHandlerTest {

    private static final UUID GAME_ID = UUID.randomUUID();
    private static final int ERA_NUMBER = 1;
    private static final int ROUND_NUMBER = 1;
    private static final Instant BASE_TIME = Instant.parse("2026-08-09T00:00:00Z");

    @Mock
    RoundActionBufferPort buffer;

    @Mock
    FutureEventRepository futureEvents;

    @Mock
    FutureEventEraIndexPort eraIndex;

    @Mock
    ScanEntitlementPort scanEntitlements;

    @Mock
    CascadeCarryForwardPort cascadeCarryForward;

    @Mock
    ProbabilityRulesPort rules;

    @Mock
    ProbabilityBandRulesPort bandRules;

    @Mock
    TimelineEventPublisher publisher;

    @Mock
    WeaverChainSagaUseCase weaverChainSaga;

    private final Clock clock = Clock.fixed(BASE_TIME, ZoneOffset.UTC);

    /** The configured writings per era each test runs under, read when the handler replays. */
    private int writingsPerEra = 1;

    /** The last round a faction bet still takes effect, read when the handler replays. */
    private int factionBetLatestRound = 2;

    @Mock
    RoundHandoffPort handoffs;

    @Mock
    ResolveEraUseCase resolveEra;

    private ReplayRoundActionsCommandHandler handler;
    private ProcessedEventPort processedEvents = (roundId, consumer) -> true;

    @BeforeEach
    void setUp() {
        lenient().when(handoffs.lock(any())).thenReturn(Handoff.EMPTY);
        lenient().when(rules.probabilityFloor()).thenReturn(0);
        lenient().when(rules.probabilityCeiling()).thenReturn(90);
        handler = new ReplayRoundActionsCommandHandler(
                buffer,
                handoffs,
                resolveEra,
                (roundId, consumer) -> processedEvents.claim(roundId, consumer),
                futureEvents,
                eraIndex,
                scanEntitlements,
                cascadeCarryForward,
                rules,
                bandRules,
                () -> writingsPerEra,
                () -> factionBetLatestRound,
                publisher,
                weaverChainSaga,
                clock);
    }

    @Test
    void objectiveRoundWaitsForPriorSettlementThenDrainsExactlyOnce() {
        var one = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        var two = new Coordinate(GAME_ID, ERA_NUMBER, 2);
        var empty = new FrozenRound(List.of(), Set.of());
        var waiting = Handoff.EMPTY.close().receive(empty);
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(GAME_ID, ERA_NUMBER, List.of())));
        given(handoffs.lock(two)).willReturn(Handoff.EMPTY.close(), waiting, Handoff.PROCESSED);
        given(handoffs.lock(one)).willReturn(Handoff.EMPTY.close());
        given(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 3))).willReturn(Handoff.EMPTY);
        handler.receive(two, empty);
        then(publisher).shouldHaveNoInteractions();
        handler.receive(one, empty);
        handler.receive(two, empty);
        var order = inOrder(handoffs);
        order.verify(handoffs).save(two, waiting);
        var settled = new Handoff(true, empty, true, false);
        order.verify(handoffs).save(one, settled);
        order.verify(handoffs).save(two, settled);
        assertThat(settled.requestResolution().ready()).isFalse();
    }

    @Test
    void objectiveCloseWithoutOpeningCannotReplayAsLegacy() {
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        var one = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        given(handoffs.lock(one)).willReturn(Handoff.EMPTY.receive(new FrozenRound(List.of(), Set.of())));
        assertThatThrownBy(() -> handler.replay(GAME_ID, ERA_NUMBER, 1)).isInstanceOf(IllegalStateException.class);
        then(publisher).shouldHaveNoInteractions();
        then(handoffs).should(never()).save(any(), any());
    }

    @Test
    void erasingAnArmedWritingVoidsItPrivately() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        event.writeOutcome(x, 1);
        var key = objectiveSecondRound(event);
        given(eraIndex.writing(GAME_ID, ERA_NUMBER)).willReturn(Optional.of(new Writing(actor, id, x, 61)));
        handler.receive(key, new FrozenRound(List.of(specialAction("ANNIHILATE", id, x)), Set.of()));
        then(eraIndex).should().saveWriting(GAME_ID, ERA_NUMBER, new Writing(actor, id, x, null, true));
        var voided = new ForesightWritingStateChanged(
                GAME_ID, ERA_NUMBER, actor, id, x, ForesightWritingStateChanged.State.VOIDED);
        then(publisher).should().publish(argThat(message -> voided.equals(message.payload())));
    }

    @Test
    void objectiveErasurePreservesThePendingCoordinateUntilMovement() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(y, 30), outcome(UUID.randomUUID(), 20));
        var key = objectiveSecondRound(event);
        pending(weaver, id, x, false);
        var move = specialActionBy(weaver, "REWEAVE", id, y);
        handler.receive(key, new FrozenRound(List.of(move, specialAction("ANNIHILATE", id, x)), Set.of()));
        then(eraIndex)
                .should()
                .saveConnections(eq(GAME_ID), eq(ERA_NUMBER), argThat(c -> new Target(id, y).equals(c.pending())));
        then(weaverChainSaga).shouldHaveNoInteractions();
        assertThat(probabilityOf(event, y)).isEqualTo(60);
        then(eraIndex)
                .should()
                .saveContributions(
                        eq(GAME_ID),
                        eq(ERA_NUMBER),
                        argThat(history -> history.removals().getFirst().qualified()));
        then(publisher)
                .should()
                .publish(argThat(envelope -> envelope.payload() instanceof AnnihilationResolved fact
                        && fact.erased()
                        && fact.wasLeading()
                        && Boolean.TRUE.equals(fact.wasSoleLeading())));
    }

    @Test
    void infeasibleCombinedRemovalDoesNotSpendTheGuard() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var z = UUID.randomUUID();
        var event = drafted(id, outcome(x, 34), outcome(y, 33), outcome(z, 33));
        var key = objectiveSecondRound(event);
        pending(UUID.randomUUID(), id, x, true);
        var actions = List.of(
                specialAction("ANNIHILATE", id, x),
                specialAction("ANNIHILATE", id, y),
                specialAction("ANNIHILATE", id, z));
        handler.receive(key, new FrozenRound(actions, Set.of()));
        then(weaverChainSaga).should(never()).blockAnnihilate(GAME_ID, ERA_NUMBER, id, x);
        assertThat(event.annihilatedOutcomeIds()).isEmpty();
        then(publisher).should(times(3)).publish(argThat(message -> message.payload() instanceof SpecialRejectedEvent));
    }

    @Test
    void feasibleCombinedRemovalConsumesOnlyOneGuard() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(y, 30), outcome(UUID.randomUUID(), 20));
        var key = objectiveSecondRound(event);
        pending(UUID.randomUUID(), id, x, true);
        handler.receive(
                key,
                new FrozenRound(
                        List.of(specialAction("ANNIHILATE", id, x), specialAction("ANNIHILATE", id, y)), Set.of()));
        assertThat(event.annihilatedOutcomeIds()).containsExactly(y);
        then(eraIndex)
                .should()
                .saveConnections(
                        eq(GAME_ID),
                        eq(ERA_NUMBER),
                        argThat(state -> state.tapestry() == TapestryState.SPENT
                                && state.pending().outcomeId().equals(x)));
    }

    @Test
    void stalledErasureStillReportsTheCommitment() {
        var id = UUID.randomUUID();
        var target = UUID.randomUUID();
        var event = drafted(id, outcome(target, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        event.markStalled();
        var key = objectiveSecondRound(event);
        var attempt = specialAction("ANNIHILATE", id, target);
        handler.receive(key, new FrozenRound(List.of(attempt), Set.of()));

        var trace = ArgumentCaptor.forClass(EraContributions.class);
        then(eraIndex).should().saveContributions(eq(GAME_ID), eq(ERA_NUMBER), trace.capture());
        assertThat(trace.getValue().removals()).singleElement().satisfies(evaluation -> {
            assertThat(evaluation.playerId()).isEqualTo(attempt.playerId());
            assertThat(evaluation.reason()).isEqualTo(Reason.NOT_CLEAN);
        });
        assertThat(probabilityOf(event, target)).isEqualTo(50);
    }

    @Test
    void infeasibleObjectiveErasureNeverConsultsProtection() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var z = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(UUID.randomUUID(), 45), outcome(z, 5));
        event.sealOutcome(z);
        var key = objectiveSecondRound(event);
        var input = new FrozenRound(List.of(specialAction("ANNIHILATE", id, x)), Set.of());
        handler.receive(key, input);
        assertThat(probabilityOf(event, x)).isEqualTo(50);
        then(weaverChainSaga).shouldHaveNoInteractions();
        then(publisher).should().publish(argThat(envelope -> envelope.payload() instanceof SpecialRejectedEvent));
        then(handoffs).should().save(key, new Handoff(true, input, true, false));
    }

    @Test
    void objectiveWritingRoutesWeightBeforeErasureEvenWithLegacyRoutingOff() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(y, 30), outcome(UUID.randomUUID(), 20));
        var key = objectiveSecondRound(event);
        handler.receive(
                key,
                new FrozenRound(
                        List.of(
                                specialAction("ANNIHILATE", id, x),
                                forecast(UUID.randomUUID(), ForesightMode.WRITE, id, y, null)),
                        Set.of()));
        assertThat(probabilityOf(event, y)).isEqualTo(80);
    }

    @Test
    void objectiveReservationDoesNotReplaceCurrentWriting() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var catalog = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        event.writeOutcome(x, 1);
        var key = objectiveSecondRound(event);
        var reservation = new FutureEventEraIndexPort.Reservation(actor, catalog, 1);
        given(eraIndex.reserve(GAME_ID, ERA_NUMBER, reservation)).willReturn(true);
        handler.receive(
                key,
                new FrozenRound(
                        List.of(forecast(actor, ForesightMode.RESERVE, null, null, new Reservation(catalog, 1))),
                        Set.of()));
        assertThat(event.writtenOutcome().orElseThrow().outcomeId()).isEqualTo(x);
        then(eraIndex).should(never()).saveWriting(any(), anyInt(), any());
        then(publisher)
                .should()
                .publish(argThat(message -> message.payload() instanceof ForesightReservationChanged fact
                        && fact.catalogEventId().equals(catalog)
                        && fact.outcomeIndex() == 1));
    }

    @Test
    void cancelledReserveDoesNotCreateFutureState() {
        var id = UUID.randomUUID();
        var key = objectiveSecondRound(drafted(id, outcome(UUID.randomUUID(), 50), outcome(UUID.randomUUID(), 50)));
        var action =
                forecast(UUID.randomUUID(), ForesightMode.RESERVE, null, null, new Reservation(UUID.randomUUID(), 1));
        handler.receive(key, new FrozenRound(List.of(action), Set.of(action.envelopeEventId())));
        then(eraIndex).should(never()).reserve(any(), anyInt(), any());
    }

    @ParameterizedTest
    @CsvSource({
        "1,1,RESERVE",
        "1,2,WRITE_AND_PREVIEW",
        "1,2,PREVIEW_ONLY",
        "1,3,WRITE",
        "1,3,WRITE_AND_PREVIEW",
        "1,3,PREVIEW_ONLY",
        "1,3,RESERVE",
        "5,1,WRITE_AND_PREVIEW",
        "5,1,PREVIEW_ONLY",
        "5,2,RESERVE"
    })
    void illegalObjectiveForecastNeverSettles(int era, int round, ForesightMode mode) {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var player = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(UUID.randomUUID(), 50));
        var key = new Coordinate(GAME_ID, era, round);
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, era))
                .willReturn(Optional.of(
                        new EraOpeningPublished(GAME_ID, era, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        var writing = mode == ForesightMode.WRITE || mode == ForesightMode.WRITE_AND_PREVIEW;
        var action = forecast(
                player,
                mode,
                writing ? id : null,
                writing ? x : null,
                mode == ForesightMode.RESERVE ? new Reservation(UUID.randomUUID(), 1) : null);
        var input = new FrozenRound(List.of(action), Set.of());
        assertThatThrownBy(() -> handler.receive(key, input))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Foresight");
        then(handoffs).should(never()).save(any(), any());
        then(futureEvents).shouldHaveNoInteractions();
        then(publisher).shouldHaveNoInteractions();
    }

    @Test
    void activatedWritingCanArmFulfillmentInRoundOne() {
        var id = UUID.randomUUID();
        var target = UUID.randomUUID();
        var player = UUID.randomUUID();
        var event = drafted(id, outcome(target, 61), outcome(UUID.randomUUID(), 24), outcome(UUID.randomUUID(), 15));
        event.writeOutcome(target, 0).orElseThrow();
        var key = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(
                        GAME_ID, ERA_NUMBER, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of())));
        given(eraIndex.writing(GAME_ID, ERA_NUMBER)).willReturn(Optional.of(new Writing(player, id, target, null)));
        given(futureEvents.findById(id)).willReturn(event);
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        given(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 2))).willReturn(Handoff.EMPTY);
        given(bandRules.bandMediumMax()).willReturn(60);
        handler.receive(key, new FrozenRound(List.of(specialActionBy(player, "FULFILLMENT", id, null)), Set.of()));
        then(eraIndex).should().saveWriting(GAME_ID, ERA_NUMBER, new Writing(player, id, target, 61));
    }

    @Test
    void objectivePlanCannotCombineHardDenialsEvenWhenOneSlotIsCancelled() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        var key = objectiveSecondRound(event);
        var erase = specialAction("ANNIHILATE", id, x);
        var stall = cardPlayedByGraded(erase.playerId(), "STALL", CardGrade.I, id, null, null);
        var input = new FrozenRound(List.of(stall, erase), Set.of(erase.envelopeEventId()));
        assertThatThrownBy(() -> handler.receive(key, input)).isInstanceOf(IllegalArgumentException.class);
        then(publisher).shouldHaveNoInteractions();
        then(handoffs).should(never()).save(any(), any());
    }

    @ParameterizedTest
    @CsvSource({
        "1,1,ANNIHILATE",
        "2,3,ANNIHILATE",
        "1,3,STALL",
        "5,2,STALL",
        "5,1,CASCADE",
        "1,3,THREAD",
        "1,3,REWEAVE",
        "1,1,FOREIGN"
    })
    void refusesInvalidFrozenTargetsAndWindows(int era, int round, String kind) {
        var key = new Coordinate(GAME_ID, era, round);
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, era))
                .willReturn(Optional.of(
                        new EraOpeningPublished(GAME_ID, era, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        var action = switch (kind) {
            case "STALL" -> cardPlayed("STALL", id, null, null);
            case "FOREIGN" -> cardPlayed("PUSH", UUID.randomUUID(), null, x);
            default -> specialAction(kind, id, x);
        };
        var input = new FrozenRound(List.of(action), Set.of());
        assertThatThrownBy(() -> handler.receive(key, input)).isInstanceOf(IllegalArgumentException.class);
        then(futureEvents).shouldHaveNoInteractions();
        then(handoffs).should(never()).save(any(), any());
    }

    @Test
    void objectiveCascadeOnlyArmsAnEarlierErasure() {
        var id = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var event = drafted(id, outcome(x, 50), outcome(y, 30), outcome(UUID.randomUUID(), 20));
        event.annihilateOutcome(x, 0, 90);
        var key = objectiveSecondRound(event);
        var valid = specialAction("CASCADE", id, x);
        handler.receive(key, new FrozenRound(List.of(valid, specialAction("CASCADE", id, y)), Set.of()));
        then(cascadeCarryForward).should().arm(GAME_ID, ERA_NUMBER, valid.playerId(), id, x);
        then(cascadeCarryForward).shouldHaveNoMoreInteractions();
    }

    @ParameterizedTest
    @CsvSource({"THREAD,false", "REWEAVE,false", "THREAD,true", "REWEAVE,true"})
    void privatelyRejectsErasedDestinationOnlyForUncancelledMovement(String kind, boolean cancelled) {
        var eventId = UUID.randomUUID();
        var targetOutcome = UUID.randomUUID();
        var alternateOutcome = UUID.randomUUID();
        var player = UUID.randomUUID();
        var key = objectiveSecondRound(drafted(
                eventId, outcome(targetOutcome, 50), outcome(alternateOutcome, 30), outcome(UUID.randomUUID(), 20)));
        if (kind.equals("REWEAVE")) {
            pending(player, eventId, alternateOutcome, false);
        }
        var action = specialActionBy(player, kind, eventId, targetOutcome);
        handler.receive(
                key,
                new FrozenRound(
                        List.of(action, specialAction("ANNIHILATE", eventId, targetOutcome)),
                        cancelled ? Set.of(action.envelopeEventId()) : Set.of()));
        then(publisher).should(times(cancelled ? 0 : 1)).publish(argThat(message -> switch (message.payload()) {
            case ThreadRejectedEvent fact ->
                kind.equals("THREAD")
                        && fact.playerId().equals(player)
                        && fact.outcomeId().equals(targetOutcome);
            case SpecialRejectedEvent fact ->
                kind.equals(fact.specialAction())
                        && fact.playerId().equals(player)
                        && fact.targetOutcomeId().equals(targetOutcome);
            default -> false;
        }));
    }

    @Test
    void privatelyRejectsGuardWithoutPendingLink() {
        var eventId = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var key =
                objectiveSecondRound(drafted(eventId, outcome(UUID.randomUUID(), 50), outcome(UUID.randomUUID(), 50)));
        handler.receive(key, new FrozenRound(List.of(specialActionBy(actor, "TAPESTRY", null, null)), Set.of()));
        then(publisher)
                .should()
                .publish(argThat(message -> message.payload() instanceof SpecialRejectedEvent fact
                        && fact.playerId().equals(actor)
                        && fact.reason().equals("NO_PENDING_LINK")));
    }

    @Test
    void rejectsAnotherTapestryAfterRoundTwoConsumedTheGuard() {
        var actor = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var targetOutcome = UUID.randomUUID();
        var second = objectiveSecondRound(drafted(
                eventId, outcome(targetOutcome, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20)));
        pending(actor, eventId, targetOutcome, true);
        handler.receive(
                second, new FrozenRound(List.of(specialAction("ANNIHILATE", eventId, targetOutcome)), Set.of()));
        var saved = ArgumentCaptor.forClass(WeaverConnections.class);
        then(eraIndex).should().saveConnections(eq(GAME_ID), eq(ERA_NUMBER), saved.capture());
        assertThat(saved.getValue().tapestry()).isEqualTo(TapestryState.SPENT);
        given(eraIndex.connections(GAME_ID, ERA_NUMBER)).willReturn(Optional.of(saved.getValue()));
        var third = new Coordinate(GAME_ID, ERA_NUMBER, 3);
        given(handoffs.lock(second)).willReturn(Handoff.PROCESSED);
        given(handoffs.lock(third)).willReturn(Handoff.EMPTY.close());
        handler.receive(third, new FrozenRound(List.of(specialActionBy(actor, "TAPESTRY", null, null)), Set.of()));
        then(publisher)
                .should()
                .publish(argThat(message -> message.payload() instanceof SpecialRejectedEvent fact
                        && fact.playerId().equals(actor)
                        && fact.specialAction().equals("TAPESTRY")
                        && fact.reason().equals("ALREADY_USED_THIS_ERA")));
        then(eraIndex)
                .should(never())
                .saveConnections(eq(GAME_ID), eq(ERA_NUMBER), argThat(WeaverConnections::guarded));
    }

    private void pending(UUID weaver, UUID eventId, UUID targetOutcome, boolean guard) {
        var links = List.of(
                new Link(UUID.randomUUID(), UUID.randomUUID(), 1), new Link(UUID.randomUUID(), UUID.randomUUID(), 2));
        var lineage = new Lineage(weaver, links, links, List.of(Theme.POLITICS, Theme.SURVIVAL));
        var threaded = WeaverConnections.atOpening(lineage, Map.of(), List.of(eventId))
                .thread(weaver, new Target(eventId, targetOutcome), ThreadStatus.LIVE);
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(guard ? threaded.arm(weaver) : threaded));
    }

    @ParameterizedTest
    @CsvSource({"true,50", "false,45"})
    void matchingInfluenceJoinsOrdinaryPush(boolean matching, int expected) {
        var eventId = UUID.randomUUID();
        var targetOutcome = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(
                eventId, outcome(targetOutcome, 35), outcome(UUID.randomUUID(), 40), outcome(UUID.randomUUID(), 25));
        var key = objectiveSecondRound(event);
        if (matching) {
            var links = List.of(new Link(UUID.randomUUID(), UUID.randomUUID(), 1));
            var lineage = new Lineage(actor, links, links, List.of(Theme.POLITICS, Theme.SURVIVAL));
            given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                    .willReturn(Optional.of(WeaverConnections.atOpening(lineage, Map.of(), List.of(eventId))));
            given(rules.objectiveMarkThreadShift()).willReturn(5);
        }
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        handler.receive(
                key,
                new FrozenRound(
                        List.of(
                                specialActionBy(actor, "THREAD", eventId, targetOutcome),
                                cardPlayedByGraded(actor, "PUSH", CardGrade.I, eventId, null, targetOutcome)),
                        Set.of()));
        assertThat(probabilityOf(event, targetOutcome)).isEqualTo(expected);
        then(weaverChainSaga).shouldHaveNoInteractions();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rallyBoostsOnlyAnotherPlayersMatchingThread(boolean ally) {
        var eventId = UUID.randomUUID();
        var targetOutcome = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(
                eventId, outcome(targetOutcome, 35), outcome(UUID.randomUUID(), 40), outcome(UUID.randomUUID(), 25));
        var key = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        var links = List.of(new Link(UUID.randomUUID(), UUID.randomUUID(), 1));
        var lineage = new Lineage(actor, links, links, List.of(Theme.POLITICS, Theme.SURVIVAL));
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(
                        GAME_ID, ERA_NUMBER, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(WeaverConnections.atOpening(lineage, Map.of(), List.of(eventId))));
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        given(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 2))).willReturn(Handoff.EMPTY);
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.objectiveMarkThreadShift()).willReturn(5);
        if (ally) {
            given(rules.rallyMultiplier()).willReturn(1.5);
        }
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        handler.receive(
                key,
                new FrozenRound(
                        List.of(
                                specialActionBy(actor, "THREAD", eventId, targetOutcome),
                                rally(ally ? UUID.randomUUID() : actor, eventId, targetOutcome)),
                        Set.of()));
        assertThat(probabilityOf(event, targetOutcome)).isEqualTo(ally ? 43 : 40);
        var trace = ArgumentCaptor.forClass(EraContributions.class);
        then(eraIndex).should().saveContributions(eq(GAME_ID), eq(ERA_NUMBER), trace.capture());
        assertThat(trace.getValue().campaigns().getFirst().requiredWeight()).isEqualTo(45);
        var effect = trace.getValue().phases().getFirst().effects().getFirst();
        assertThat(effect.player()).isEqualTo(actor);
        assertThat(effect.origin()).isEqualTo(EraContributions.Origin.THREAD);
        assertThat(effect.gain()).isEqualTo(ally ? 8 : 5);
    }

    private Coordinate objectiveSecondRound(FutureEvent event) {
        lenient()
                .when(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .thenReturn(Optional.of(WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of())));
        var key = new Coordinate(GAME_ID, ERA_NUMBER, 2);
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(
                        GAME_ID, ERA_NUMBER, List.of(EraOpeningPublished.Event.snapshot(event)))));
        lenient().when(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 1))).thenReturn(Handoff.PROCESSED);
        lenient().when(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 3))).thenReturn(Handoff.EMPTY);
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        lenient().when(futureEvents.findById(event.id())).thenReturn(event);
        return key;
    }

    @Test
    void settledRoundWaitsForResolutionRequestAndIgnoresFreshDuplicates() {
        var key = new Coordinate(GAME_ID, ERA_NUMBER, 3);
        given(handoffs.isTwoSlot(GAME_ID)).willReturn(true);
        given(handoffs.lock(key)).willReturn(Handoff.PROCESSED, Handoff.PROCESSED.requestResolution());
        handler.requestResolution(GAME_ID, ERA_NUMBER);
        handler.requestResolution(GAME_ID, ERA_NUMBER);
        then(resolveEra).should().resolve(GAME_ID, ERA_NUMBER);
    }

    @Test
    void replayKeepsTheOriginalReferenceAndRecomputesLaterAlliedMovementOnce() {
        var id = UUID.randomUUID();
        var target = UUID.randomUUID();
        var leader = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(id, outcome(leader, 60), outcome(target, 25), outcome(UUID.randomUUID(), 15));
        var one = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        var two = new Coordinate(GAME_ID, ERA_NUMBER, 2);
        var states = rememberHandoffs();
        states.put(one, Handoff.EMPTY.close());
        states.put(two, Handoff.EMPTY.close());
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(
                        GAME_ID, ERA_NUMBER, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of())));
        given(futureEvents.findById(id)).willReturn(event);
        given(rules.swingShift(CardGrade.I)).willReturn(15);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        var history = new java.util.concurrent.atomic.AtomicReference<>(EraContributions.EMPTY);
        given(eraIndex.contributions(GAME_ID, ERA_NUMBER)).willAnswer(_ -> Optional.of(history.get()));
        willAnswer(call -> history.getAndSet(call.getArgument(2)))
                .given(eraIndex)
                .saveContributions(eq(GAME_ID), eq(ERA_NUMBER), any());
        var rewrite = specialActionBy(actor, "REWRITE", id, target);
        var swing = cardPlayedByGraded(actor, "SWING", CardGrade.I, id, leader, target);
        var ally = cardPlayedByGraded(UUID.randomUUID(), "PUSH", CardGrade.I, id, null, target);
        var first = new FrozenRound(List.of(rewrite, swing), Set.of());
        var second = new FrozenRound(List.of(ally), Set.of());

        handler.receive(two, second);
        handler.receive(one, first);
        handler.receive(two, second);
        handler.receive(one, first);

        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(38, 50, 12);
        var comparison = history.get().revision();
        assertThat(comparison.references()).containsExactly(leader);
        assertThat(comparison.board().outcomes())
                .extracting(Outcome::probability)
                .containsExactly(52, 35, 13);
        assertThat(comparison.evaluate(event, true).reason()).isEqualTo(Reason.QUALIFIED);
        assertThat(history.get().phases()).hasSize(2);

        var third = new Coordinate(GAME_ID, ERA_NUMBER, 3);
        states.put(third, Handoff.EMPTY.close());
        event.writeOutcome(leader, 1).orElseThrow();
        given(eraIndex.writing(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new Writing(UUID.randomUUID(), id, leader, 41)));
        handler.receive(third, new FrozenRound(List.of(), Set.of()));
        assertThat(history.get().revision().guard()).isEqualTo(41);
        assertThat(history.get().phases()).hasSize(2);
    }

    private Map<Coordinate, Handoff> rememberHandoffs() {
        var saved = new HashMap<Coordinate, Handoff>();
        given(handoffs.lock(any())).willAnswer(call -> saved.getOrDefault(call.getArgument(0), Handoff.EMPTY));
        willAnswer(call -> saved.put(call.getArgument(0), call.getArgument(1)))
                .given(handoffs)
                .save(any(), any());
        return saved;
    }

    @Test
    void singleSlotResolutionWaitsForEveryCloseAndDrainsInOrder() {
        rememberHandoffs();
        handler.replay(GAME_ID, ERA_NUMBER, 3);
        handler.requestResolution(GAME_ID, ERA_NUMBER);
        handler.replay(GAME_ID, ERA_NUMBER, 2);
        then(buffer).should(never()).findByRound(any(), anyInt(), anyInt());
        then(resolveEra).shouldHaveNoInteractions();

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        handler.requestResolution(GAME_ID, ERA_NUMBER);
        handler.replay(GAME_ID, ERA_NUMBER, 3);
        var order = inOrder(buffer, resolveEra);
        for (int round = 1; round <= 3; round++) {
            order.verify(buffer).findByRound(GAME_ID, ERA_NUMBER, round);
        }
        order.verify(resolveEra).resolve(GAME_ID, ERA_NUMBER);
        then(resolveEra).should().resolve(GAME_ID, ERA_NUMBER);
    }

    @Test
    void singleSlotResolutionAfterSettlementNeedsNoFrozenRound() {
        given(handoffs.lock(any())).willReturn(Handoff.PROCESSED);
        handler.requestResolution(GAME_ID, ERA_NUMBER);
        then(resolveEra).should().resolve(GAME_ID, ERA_NUMBER);
        then(buffer).shouldHaveNoInteractions();
    }

    private void replayAfterEarlierRounds(int round) {
        for (int previous = 1; previous < round; previous++) {
            lenient()
                    .when(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, previous)))
                    .thenReturn(Handoff.PROCESSED);
        }
        handler.replay(GAME_ID, ERA_NUMBER, round);
    }

    @Test
    void invalidMomentumAloneDoesNotAcknowledgeSettlement() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var event = drafted(eventId, outcome(a, 45), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.momentumBonus()).willReturn(10);
        var key = new Coordinate(GAME_ID, ERA_NUMBER, ROUND_NUMBER);
        var input = new FrozenRound(List.of(momentum(UUID.randomUUID(), eventId, a)), Set.of());
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        assertThatThrownBy(() -> handler.receive(key, input)).isInstanceOf(IllegalStateException.class);
        then(handoffs).should(never()).save(any(), any());
        then(publisher).shouldHaveNoInteractions();
    }

    @Test
    void failedRoundDoesNotAcknowledgeSettlement() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var event = drafted(eventId, outcome(a, 45), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        var key = new Coordinate(GAME_ID, ERA_NUMBER, ROUND_NUMBER);
        var input = new FrozenRound(List.of(cardPlayed("PUSH", eventId, null, a)), Set.of());
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        assertThatThrownBy(() -> handler.receive(key, input)).isInstanceOf(IllegalStateException.class);
        then(handoffs).should(never()).save(any(), any());
        then(publisher).shouldHaveNoInteractions();
    }

    @Test
    void legacyRallyRetainsDestinationOnlyMatching() {
        var eventId = UUID.randomUUID();
        var y = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(eventId, outcome(y, 40), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 30));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.rallyMultiplier()).willReturn(1.5);
        var own = cardPlayedByGraded(actor, "PUSH", CardGrade.I, eventId, null, y);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(List.of(own, rally(actor, eventId, y)));
        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);
        assertThat(probabilityOf(event, y)).isEqualTo(55);
    }

    @Test
    void legacyModifiersKeepTheFirstActionWhenADeclarationPrecedesTheCard() {
        var eventId = UUID.randomUUID();
        var y = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(eventId, outcome(y, 40), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 30));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.rallyMultiplier()).willReturn(1.5);
        var push = cardPlayedByGraded(actor, "PUSH", CardGrade.I, eventId, null, y);
        var amplify = playerTargetedCard(UUID.randomUUID(), "AMPLIFY", CardGrade.II, actor, null);
        var redirect = playerTargetedCard(UUID.randomUUID(), "REDIRECT", actor, null);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(rally(actor, eventId, y), push, amplify, redirect));
        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);
        assertThat(probabilityOf(event, y)).isEqualTo(55);
    }

    @Test
    void amplifyFindsTheCardEvenWhenTheDeclarationSortsFirst() {
        var eventId = UUID.randomUUID();
        var y = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(eventId, outcome(y, 40), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 30));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.amplifyMultiplier(CardGrade.II)).willReturn(2.0);
        var push = cardPlayedByGraded(actor, "PUSH", CardGrade.I, eventId, null, y);
        var amplify = playerTargetedCard(UUID.randomUUID(), "AMPLIFY", CardGrade.II, actor, null);
        receiveClosedRound(new FrozenRound(List.of(amplify, rally(actor, eventId, y), push), Set.of()));
        assertThat(probabilityOf(event, y)).isEqualTo(60);
    }

    @Test
    void objectiveMimicSkipsOwnCardsCancelledTransfersAndZeroGain() {
        var id = UUID.randomUUID();
        var target = UUID.randomUUID();
        var source = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var ally = UUID.randomUUID();
        var blocked = UUID.randomUUID();
        var event = drafted(id, outcome(target, 40), outcome(source, 30), outcome(UUID.randomUUID(), 30));
        event.sealOutcome(source);
        var key = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(
                        GAME_ID, ERA_NUMBER, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of())));
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        given(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 2))).willReturn(Handoff.EMPTY);
        given(futureEvents.findById(id)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.swingShift(CardGrade.I)).willReturn(10);
        given(eraIndex.objectiveRules(GAME_ID))
                .willReturn(Optional.of(new FutureEventEraIndexPort.ObjectiveRules(5, List.of(actor, ally, blocked))));
        var swing = cardPlayedByGraded(blocked, "SWING", CardGrade.I, id, source, target);
        var own = cardPlayedByGraded(actor, "PUSH", CardGrade.I, id, null, target);
        var cancelled = cardPlayedByGraded(ally, "PUSH", CardGrade.I, id, null, target);
        handler.receive(
                key,
                new FrozenRound(
                        List.of(own, cancelled, mimic(actor, id, target), swing), Set.of(cancelled.envelopeEventId())));

        assertThat(probabilityOf(event, target)).isEqualTo(50);
        then(publisher)
                .should()
                .publish(argThat(message -> message.payload()
                        .equals(new MimicCopyResolved(GAME_ID, ERA_NUMBER, 1, actor, id, target, false, false))));
    }

    @Test
    void objectiveMimicBreaksEqualEffectiveGainsByOriginalSeatInsteadOfPlayerId() {
        var id = UUID.randomUUID();
        var target = UUID.randomUUID();
        var source = UUID.randomUUID();
        var first = new UUID(0, 3);
        var second = new UUID(0, 1);
        var actor = new UUID(0, 2);
        var event = drafted(id, outcome(target, 40), outcome(source, 30), outcome(UUID.randomUUID(), 30));
        var key = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(
                        GAME_ID, ERA_NUMBER, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of())));
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        given(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 2))).willReturn(Handoff.EMPTY);
        given(futureEvents.findById(id)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.swingShift(CardGrade.I)).willReturn(10);
        given(eraIndex.objectiveRules(GAME_ID))
                .willReturn(Optional.of(new FutureEventEraIndexPort.ObjectiveRules(5, List.of(first, second, actor))));
        var swing = cardPlayedByGraded(first, "SWING", CardGrade.I, id, source, target);
        var push = cardPlayedByGraded(second, "PUSH", CardGrade.I, id, null, target);
        handler.receive(key, new FrozenRound(List.of(push, mimic(actor, id, target), swing), Set.of()));

        var trace = ArgumentCaptor.forClass(EraContributions.class);
        then(eraIndex).should().saveContributions(eq(GAME_ID), eq(ERA_NUMBER), trace.capture());
        assertThat(trace.getValue().phases().getFirst().effects())
                .filteredOn(effect -> effect.player().equals(actor))
                .singleElement()
                .satisfies(copy -> {
                    assertThat(copy.source()).isEqualTo(source);
                    assertThat(copy.target()).isEqualTo(target);
                    assertThat(copy.gain()).isEqualTo(10);
                });
    }

    @Test
    void objectiveRallyCannotCreditAnAllyWhenThePersonalPushIsCancelled() {
        var id = UUID.randomUUID();
        var target = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(id, outcome(target, 40), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 30));
        var key = new Coordinate(GAME_ID, ERA_NUMBER, 1);
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(eraIndex.opening(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(new EraOpeningPublished(
                        GAME_ID, ERA_NUMBER, List.of(EraOpeningPublished.Event.snapshot(event)))));
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(Optional.of(WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of())));
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close());
        given(handoffs.lock(new Coordinate(GAME_ID, ERA_NUMBER, 2))).willReturn(Handoff.EMPTY);
        given(futureEvents.findById(id)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.rallyMultiplier()).willReturn(1.5);
        var own = cardPlayedByGraded(actor, "PUSH", CardGrade.I, id, null, target);
        var ally = cardPlayedByGraded(UUID.randomUUID(), "PUSH", CardGrade.I, id, null, target);
        handler.receive(
                key, new FrozenRound(List.of(own, rally(actor, id, target), ally), Set.of(own.envelopeEventId())));

        var trace = ArgumentCaptor.forClass(EraContributions.class);
        then(eraIndex).should().saveContributions(eq(GAME_ID), eq(ERA_NUMBER), trace.capture());
        assertThat(probabilityOf(event, target)).isEqualTo(55);
        assertThat(trace.getValue().phases().getFirst().effects())
                .singleElement()
                .satisfies(effect -> {
                    assertThat(effect.player()).isEqualTo(ally.playerId());
                    assertThat(effect.gain()).isEqualTo(15);
                });
    }

    @Test
    void rallyBoostsOnlyTheOtherPlayersPush() {
        var eventId = UUID.randomUUID();
        var y = UUID.randomUUID();
        var actor = UUID.randomUUID();
        var event = drafted(eventId, outcome(y, 40), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 30));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.rallyMultiplier()).willReturn(1.5);
        var own = cardPlayedByGraded(actor, "PUSH", CardGrade.I, eventId, null, y);
        var ally = cardPlayedByGraded(UUID.randomUUID(), "PUSH", CardGrade.I, eventId, null, y);
        receiveClosedRound(new FrozenRound(List.of(own, rally(actor, eventId, y), ally), Set.of()));
        assertThat(probabilityOf(event, y)).isEqualTo(65);
    }

    @Test
    void cancelledReweaveKeepsTheIndependentPushOnItsSubmittedOutcome() {
        var eventId = UUID.randomUUID();
        var y = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var event = drafted(eventId, outcome(y, 40), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 30));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        var push = cardPlayedByGraded(weaver, "PUSH", CardGrade.I, eventId, null, y);
        var reweave = specialActionBy(weaver, "REWEAVE", eventId, y);
        receiveClosedRound(new FrozenRound(List.of(reweave, push), Set.of(reweave.envelopeEventId())));
        then(weaverChainSaga).shouldHaveNoInteractions();
        assertThat(probabilityOf(event, y)).isEqualTo(50);
    }

    private void receiveClosedRound(FrozenRound round) {
        var key = new Coordinate(GAME_ID, ERA_NUMBER, ROUND_NUMBER);
        given(handoffs.lock(key)).willReturn(Handoff.EMPTY.close(), Handoff.PROCESSED);
        handler.receive(key, round);
        handler.receive(key, round);
        then(handoffs).should().save(key, new Handoff(true, round, true, false));
        then(buffer).shouldHaveNoInteractions();
    }

    @Test
    void replay_emptyBuffer_doesNothing() {
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(List.of());

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).append(any(), any());
        then(publisher).should(never()).publish(any());
    }

    @Test
    void replay_targetlessDecoy_isBufferedNoOpWithNoProbabilityEffect() {
        // Since action-event 6, a DECOY CardPlayed carries only a disguise category and no target of any
        // kind. Replay must accept the missing target without failure and apply no probability effect —
        // exactly as it treats DECOY today.
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(List.of(targetlessDecoy()));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).shouldHaveNoInteractions();
        then(publisher).should(never()).publish(any());
        then(weaverChainSaga).shouldHaveNoInteractions();
    }

    @Test
    void replay_targetlessDecoyAlongsidePush_leavesPushEffectUnchanged() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(targetlessDecoy(), cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
    }

    @Test
    void replay_push_appliesConfiguredMagnitude() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
    }

    @Test
    void replay_sealBeforePush_alwaysPrecedesRegardlessOfBufferOrder() {
        // Buffer (arrival) order has PUSH before SEAL, but SEAL is tier 2 and PUSH is tier 6 — SEAL must
        // still apply first.
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var other1 = UUID.randomUUID();
        var other2 = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(target, 50), outcome(other1, 30), outcome(other2, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("PUSH", eventId, null, target), specialAction("SEAL", eventId, target)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, target)).isEqualTo(50);
    }

    @Test
    void replay_nullifyCancelsNamedPushRegardlessOfSubmissionOrder_neverReadsTheFutureEvent() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var nullifyingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        nullifyTargets(nullifyingPlayer, List.of(pushingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // NULLIFY was submitted first, but named-player correlation still skips PUSH entirely.
        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_nullifyCancelsNamedSealRegardlessOfSubmissionOrder_neverReadsTheFutureEvent() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var sealingPlayer = UUID.randomUUID();
        var nullifyingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(sealingPlayer, "SEAL", eventId, target),
                        nullifyTargets(nullifyingPlayer, List.of(sealingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_mutualNullify_isDeterministicAndDoesNotCancelAnotherPlayersAction() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var playerA = UUID.randomUUID();
        var playerB = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        nullifyTargets(playerB, List.of(playerA)),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        nullifyTargets(playerA, List.of(playerB))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(60);
    }

    @Test
    void replay_twoNullifiesNamingSameAction_cancelOnlyThatAction() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, outcomeId),
                        nullifyTargets(UUID.randomUUID(), List.of(pushingPlayer)),
                        nullifyTargets(UUID.randomUUID(), List.of(pushingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_gradeTwoNullifyCancelsBothScansBeforeCreatingIntel() {
        var firstScanner = UUID.randomUUID();
        var secondScanner = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        scanListMode(firstScanner, CardGrade.I, List.of(eventId)),
                        nullifyTargets(UUID.randomUUID(), List.of(firstScanner, secondScanner)),
                        scanListMode(secondScanner, CardGrade.I, List.of(eventId))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(scanEntitlements).should(never()).upsert(any(), anyInt(), any(), any());
    }

    @Test
    void replay_gradeTwoNullifyWithNonSubmittingTargetCancelsTheSubmittedAction() {
        var pushingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", UUID.randomUUID(), null, UUID.randomUUID()),
                        nullifyTargets(UUID.randomUUID(), List.of(UUID.randomUUID(), pushingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_nullifyNamingOnlyNonSubmittingPlayers_isACleanNoOp() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        nullifyTargets(UUID.randomUUID(), List.of(UUID.randomUUID(), UUID.randomUUID())),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(60);
    }

    @Test
    void replay_mutualNullifyStillCancelsTheGradeTwoPlaysOtherTarget() {
        var playerA = UUID.randomUUID();
        var playerB = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var firstNullify = nullifyTargets(playerA, List.of(playerB, pushingPlayer));
        var secondNullify = nullifyTargets(playerB, List.of(playerA));
        var push = cardPlayedBy(pushingPlayer, "PUSH", UUID.randomUUID(), null, UUID.randomUUID());
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(firstNullify, push, secondNullify), List.of(secondNullify, push, firstNullify));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);
        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_amplifyDoublesNamedShifterRegardlessOfSubmissionOrder() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var amplifyingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.amplifyMultiplier(CardGrade.II)).willReturn(2.0);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        playerTargetedCard(amplifyingPlayer, "AMPLIFY", pushingPlayer, null),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
    }

    @Test
    void replay_amplify_higherGradeAppliesLargerMultiplier() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var amplifyingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.amplifyMultiplier(CardGrade.III)).willReturn(3.0);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(amplifyingPlayer, "AMPLIFY", CardGrade.III, pushingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // 10 * 3.0 (grade III AMPLIFY) = 30, larger than the grade II baseline's 10 * 2.0 = 20.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(80);
    }

    @Test
    void replay_amplifyTargetingNonShifter_isNoOp() {
        var targetPlayer = UUID.randomUUID();
        var scannedEventId = UUID.randomUUID();
        given(futureEvents.findById(scannedEventId))
                .willReturn(drafted(scannedEventId, outcome(UUID.randomUUID(), 100)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(targetPlayer, "SCAN", scannedEventId, null, null),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", targetPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // AMPLIFY targeting a non-shifter (SCAN) has no probability effect. SCAN itself never mutates —
        // its read of the target's post-round state to build a reveal entitlement is expected.
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_duplicateActionsByPlayer_useTheSameSelectedActionForAllModifiers() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var targetPlayer = UUID.randomUUID();
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(rules.amplifyMultiplier(CardGrade.II)).willReturn(2.0);
        var scannedEventId = UUID.randomUUID();
        given(futureEvents.findById(scannedEventId))
                .willReturn(drafted(scannedEventId, outcome(UUID.randomUUID(), 100)));
        var actions = List.of(
                cardPlayedBy(targetPlayer, "SCAN", scannedEventId, null, null),
                playerTargetedCard(UUID.randomUUID(), "AMPLIFY", targetPlayer, null),
                cardPlayedBy(targetPlayer, "PUSH", eventId, null, outcomeId));

        for (var arrival : List.of(actions, actions.reversed())) {
            var futureEvent = drafted(
                    eventId, outcome(outcomeId, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
            given(futureEvents.findById(eventId)).willReturn(futureEvent);
            given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(arrival);

            handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

            // Canonical order selects the PUSH as the player's action whatever the arrival order, so AMPLIFY doubles
            // it.
            assertThat(probabilityOf(futureEvent, outcomeId)).isEqualTo(70);
        }
    }

    @Test
    void replay_amplifyTargetingCancelledShifter_doesNotTransferToAnotherPlayer() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var cancelledPlayer = UUID.randomUUID();
        var livePlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(cancelledPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", cancelledPlayer, null),
                        nullifyTargets(UUID.randomUUID(), List.of(cancelledPlayer)),
                        cardPlayedBy(livePlayer, "PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(60);
    }

    @ParameterizedTest(name = "push {0} amplified by [{1}] lands at {2}")
    @CsvSource({
        // Only ×3.0 applies (10 -> 30); multiplying (×6.0 = 60) would have clamped at the 90 ceiling.
        "10, II III, 80",
        // Two grade III cards still apply ×3.0 once, never ×9.0.
        "10, III III, 80",
        "10, I III II, 80",
        // 5 * 1.5 = 7.5 rounds half-up to 8 once; compounding (×5.0625 ≈ 25) would have pushed to 75.
        "5, I I I I, 58"
    })
    void replay_severalAmplifiesOnOnePush_applyOnlyTheStrongestMultiplierRoundedOnce(
            int pushShift, String amplifyGrades, int expectedProbability) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent =
                drafted(eventId, outcome(a, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        var grades = List.of(amplifyGrades.split(" ")).stream()
                .map(CardGrade::valueOf)
                .toList();
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(pushShift);
        grades.stream()
                .distinct()
                .forEach(grade -> given(rules.amplifyMultiplier(grade)).willReturn(amplifyMultiplierOf(grade)));
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var actions = new ArrayList<BufferedAction>();
        actions.add(cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a));
        for (int i = 0; i < grades.size(); i++) {
            // Amplifies land on both sides of the Push, so submission order cannot pick the multiplier.
            actions.add(playerTargetedCard(UUID.randomUUID(), "AMPLIFY", grades.get(i), pushingPlayer, null));
        }
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(actions);

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(expectedProbability);
    }

    @Test
    void replay_amplifiedMagnitudeIsRoundedBeforeRallyBoostsIt() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent =
                drafted(eventId, outcome(a, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(5);
        given(rules.amplifyMultiplier(CardGrade.I)).willReturn(1.5);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        rally(UUID.randomUUID(), eventId, a),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", CardGrade.I, pushingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // 5 * 1.5 = 7.5 rounds to 8 first, then Rally makes it 12; rounding only at the end would give 11.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(62);
    }

    @ParameterizedTest(name = "{0} redirects")
    @ValueSource(ints = {2, 3, 4})
    void replay_severalRedirectsOnOneShift_moveItOnce(int redirects) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var actions = new ArrayList<BufferedAction>();
        actions.add(cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a));
        for (int i = 0; i < redirects; i++) {
            actions.add(playerTargetedCard(UUID.randomUUID(), "REDIRECT", pushingPlayer, null));
        }
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(actions);

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // One step a -> b, exactly as a single REDIRECT; chaining two would land on c, three would cycle back to a.
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(40);
    }

    @Test
    void replay_amplifiesOnCollide_haveNoEffect() {
        var amplifiedEventId = UUID.randomUUID();
        var amplifiedX = UUID.randomUUID();
        var amplifiedY = UUID.randomUUID();
        var amplifiedZ = UUID.randomUUID();
        var plainEventId = UUID.randomUUID();
        var plainX = UUID.randomUUID();
        var plainY = UUID.randomUUID();
        var plainZ = UUID.randomUUID();
        var amplifiedCollidingPlayer = UUID.randomUUID();
        var plainCollidingPlayer = UUID.randomUUID();
        var amplified =
                drafted(amplifiedEventId, outcome(amplifiedX, 60), outcome(amplifiedY, 20), outcome(amplifiedZ, 20));
        var plain = drafted(plainEventId, outcome(plainX, 60), outcome(plainY, 20), outcome(plainZ, 20));
        given(futureEvents.findById(amplifiedEventId)).willReturn(amplified);
        given(futureEvents.findById(plainEventId)).willReturn(plain);
        given(rules.amplifyMultiplier(CardGrade.II)).willReturn(2.0);
        given(rules.amplifyMultiplier(CardGrade.III)).willReturn(3.0);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(amplifiedCollidingPlayer, "COLLIDE", amplifiedEventId, amplifiedX, amplifiedY),
                        cardPlayedBy(plainCollidingPlayer, "COLLIDE", plainEventId, plainX, plainY),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", CardGrade.III, amplifiedCollidingPlayer, null),
                        playerTargetedCard(
                                UUID.randomUUID(), "AMPLIFY", CardGrade.II, amplifiedCollidingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // The amplified Collide lands exactly where an unamplified Collide on identical weights does.
        assertThat(probabilityOf(amplified, amplifiedX)).isEqualTo(probabilityOf(plain, plainX));
        assertThat(probabilityOf(amplified, amplifiedY)).isEqualTo(probabilityOf(plain, plainY));
        assertThat(probabilityOf(amplified, amplifiedZ)).isEqualTo(probabilityOf(plain, plainZ));
    }

    @Test
    void replay_corruptInvertsCorrelatedPush_intoSuppress_andConfirmsTookEffect() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(target, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.suppressShift(CardGrade.II)).willReturn(-20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var pushingPlayer = UUID.randomUUID();
        var corruptingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, target),
                        corrupt(corruptingPlayer, pushingPlayer)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, target)).isEqualTo(30);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var confirmed = (CorruptInversionConfirmed) captor.getValue().payload();
        assertThat(confirmed.tookEffect()).isTrue();
        assertThat(confirmed.corruptingPlayerId()).isEqualTo(corruptingPlayer);
        assertThat(confirmed.targetEventId()).isEqualTo(eventId);
        assertThat(confirmed.targetOutcomeId()).isEqualTo(target);
    }

    @Test
    void replay_corruptCorrelatedCardSealed_confirmsTookEffectFalse() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(target, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.suppressShift(CardGrade.II)).willReturn(-20);
        var pushingPlayer = UUID.randomUUID();
        var corruptingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialAction("SEAL", eventId, target),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, target),
                        corrupt(corruptingPlayer, pushingPlayer)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, target)).isEqualTo(50);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var confirmed = (CorruptInversionConfirmed) captor.getValue().payload();
        assertThat(confirmed.tookEffect()).isFalse();
    }

    @Test
    void replay_corruptWithNoMatchingCard_noConfirmationPublished() {
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(corrupt(UUID.randomUUID(), UUID.randomUUID())));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(publisher).should(never()).publish(any());
    }

    @Test
    void replay_mimicCopiesCorrelatedPush_appliesTwoIndependentPushes() {
        var replayedRounds = new HashSet<UUID>();
        processedEvents = (roundId, consumer) -> replayedRounds.add(roundId);
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var pushingPlayer = UUID.randomUUID();
        var mimicPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(
                        List.of(cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a), mimic(mimicPlayer, eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Two independent 20-point pushes from 50 clamp exactly at the configured ceiling of 90.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(90);
        assertThat(probabilityOf(futureEvent, a) + probabilityOf(futureEvent, b) + probabilityOf(futureEvent, c))
                .isEqualTo(100);
        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(buffer).should().findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER);
        then(publisher).should(times(1)).publish(argThat(event -> event.payload() instanceof MimicCopyResolved));
        assertMimicResult(mimicPlayer, eventId, a, true, true);
    }

    @Test
    void replay_mimicOnStalledEvent_reportsCopiedWithoutEffect() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 60), outcome(b, 40));
        futureEvent.markStalled();
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        var pushingPlayer = UUID.randomUUID();
        var mimicPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(
                        List.of(cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a), mimic(mimicPlayer, eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(60);
        assertMimicResult(mimicPlayer, eventId, a, true, false);
    }

    @Test
    void replay_mimicSelectsStrongestQualifyingCardRegardlessOfSubmissionOrder() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.pushShift(CardGrade.III)).willReturn(30);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var weakPlayer = UUID.randomUUID();
        var strongPlayer = UUID.randomUUID();
        var mimicPlayer = UUID.randomUUID();

        for (var weakFirst : List.of(true, false)) {
            var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
            given(futureEvents.findById(eventId)).willReturn(futureEvent);
            var arrival = List.of(
                    cardPlayedByGraded(weakPlayer, "PUSH", CardGrade.I, eventId, null, a),
                    cardPlayedByGraded(strongPlayer, "PUSH", CardGrade.III, eventId, null, a),
                    mimic(mimicPlayer, eventId, a));
            given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                    .willReturn(weakFirst ? arrival : arrival.reversed());

            handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

            // Copying the grade I PUSH instead would fit to 90/5/5.
            assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(90, 3, 7);
        }
    }

    @Test
    void replay_mimicIgnoresStrongerSuppress_copiesPushRegardlessOfOrder() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.suppressShift(CardGrade.III)).willReturn(-30);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);

        for (var pushFirst : List.of(true, false)) {
            var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
            given(futureEvents.findById(eventId)).willReturn(futureEvent);
            var arrival = List.of(
                    cardPlayedByGraded(UUID.randomUUID(), "PUSH", CardGrade.I, eventId, null, a),
                    cardPlayedByGraded(UUID.randomUUID(), "SUPPRESS", CardGrade.III, eventId, null, a),
                    mimic(UUID.randomUUID(), eventId, a));
            given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                    .willReturn(pushFirst ? arrival : arrival.reversed());

            handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

            // The grade III SUPPRESS still applies once as an ordinary card, but MIMIC copies only the
            // grade I PUSH: two +10 pushes against one -30 suppress from 50/30/20.
            assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(40, 36, 24);
        }
    }

    @Test
    void replay_mimicWithOnlySuppress_hasNoEffect() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.suppressShift(CardGrade.II)).willReturn(-20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("SUPPRESS", eventId, null, a), mimic(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Only the SUPPRESS itself applies; a MIMIC naming a suppressed outcome copies nothing.
        assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(30, 42, 28);
    }

    @Test
    void replay_mimicIgnoresSwingAwayFromTheNamedOutcome() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.swingShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("SWING", eventId, a, b), mimic(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Only the SWING away from a applies (10 moved from a to b); MIMIC naming the source copies nothing.
        assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(40, 40, 20);
    }

    @Test
    void replay_mimicCopiesSwingIntoTheNamedOutcome() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.swingShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("SWING", eventId, c, a), mimic(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // The SWING and its copy each move 10 from c to a.
        assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(70, 30, 0);
    }

    @Test
    void replay_mimicCopyIgnoresCorruptOnTheOriginal() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.suppressShift(CardGrade.II)).willReturn(-20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var pushingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        corrupt(UUID.randomUUID(), pushingPlayer),
                        mimic(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // The original resolves inverted (-20) while the copy keeps the submitted +20: they cancel exactly.
        assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(50, 30, 20);
    }

    @Test
    void replay_mimicCopyIgnoresAmplifyOnTheOriginal() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.I)).willReturn(10);
        given(rules.amplifyMultiplier(CardGrade.I)).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var pushingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedByGraded(pushingPlayer, "PUSH", CardGrade.I, eventId, null, a),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", CardGrade.I, pushingPlayer, null),
                        mimic(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // The original applies amplified (+15) while the copy keeps the base +10.
        assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(75, 15, 10);
    }

    @Test
    void replay_mimicDoesNotCopyANullifiedCard() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var nullifyingPlayer = UUID.randomUUID();
        var mimicPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        nullifyTargets(nullifyingPlayer, List.of(pushingPlayer)),
                        mimic(mimicPlayer, eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_mimicAgainstSealedTarget_isBlockedWithoutBreach() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var pushingPlayer = UUID.randomUUID();
        var mimicPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialAction("SEAL", eventId, a),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        mimic(mimicPlayer, eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(50);
        assertMimicResult(mimicPlayer, eventId, a, true, false);
    }

    @Test
    void replay_mimicWithNoCorrelatedCard_hasNoEffect() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var mimicPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(mimic(mimicPlayer, eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
        assertMimicResult(mimicPlayer, eventId, a, false, false);
    }

    @Test
    void replay_nullifiedMimicDoesNotPublishAResult() {
        var mimicPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        mimic(mimicPlayer, UUID.randomUUID(), UUID.randomUUID()),
                        nullifyTargets(UUID.randomUUID(), List.of(mimicPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(publisher).should(never()).publish(argThat(event -> event.payload() instanceof MimicCopyResolved));
    }

    private void assertMimicResult(UUID player, UUID eventId, UUID outcomeId, boolean copied, boolean tookEffect) {
        then(publisher)
                .should()
                .publish(argThat(event -> event.gameId().equals(GAME_ID)
                        && event.payload()
                                .equals(new MimicCopyResolved(
                                        GAME_ID,
                                        ERA_NUMBER,
                                        ROUND_NUMBER,
                                        player,
                                        eventId,
                                        outcomeId,
                                        copied,
                                        tookEffect))));
    }

    @Test
    void replay_rallyBoostsRound1PushToDeclaredOutcome() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(rally(UUID.randomUUID(), eventId, a), cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // 20 * 1.5 = 30, not the unboosted 20.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(80);
    }

    @Test
    void replay_rallyBoostsSwingIntoDeclaredOutcome() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.swingShift(CardGrade.II)).willReturn(10);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(rally(UUID.randomUUID(), eventId, a), cardPlayed("SWING", eventId, c, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // 10 * 1.5 = 15 moved from c into the declared outcome a, not the unboosted 10.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(65);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(5);
    }

    @Test
    void replay_rallyDoesNotBoostASwingAwayFromTheDeclaredOutcome() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.swingShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(rally(UUID.randomUUID(), eventId, a), cardPlayed("SWING", eventId, a, b)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Unboosted 10 moved away from the declared outcome a, not a boosted 15.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(40);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(40);
    }

    @Test
    void replay_rallyDoesNotBoostASuppressTargetingTheDeclaredOutcome() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.suppressShift(CardGrade.II)).willReturn(-20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(rally(UUID.randomUUID(), eventId, a), cardPlayed("SUPPRESS", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Unboosted -20, not a boosted -30.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(30);
    }

    @Test
    void replay_rallyBoostedPushAgainstSealedTarget_isBlockedWithoutBreach() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialAction("SEAL", eventId, a),
                        rally(UUID.randomUUID(), eventId, a),
                        cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(50);
    }

    @Test
    void replay_rallyDoesNotBoostRound2() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER)).willReturn(List.of());
        // A RALLY entry should never reach round 2's buffer in production, but the replay handler still
        // must not consult it defensively (the round-action contract: Round 1 only).
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 2))
                .willReturn(List.of(rally(UUID.randomUUID(), eventId, a), cardPlayed("PUSH", eventId, null, a)));

        replayAfterEarlierRounds(2);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
    }

    @Test
    void replay_mimicCopyLandingOnDeclaredOutcomeIsBoosted() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var pushingPlayer = UUID.randomUUID();
        var mimicPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        rally(UUID.randomUUID(), eventId, a),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        mimic(mimicPlayer, eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Both the ordinary PUSH and MIMIC's copy are boosted: 50 + 30 + 30 clamped at the 90 ceiling.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(90);
    }

    @Test
    void replay_twoRallyDeclarationsOnSameOutcome_boostOnce() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        rally(UUID.randomUUID(), eventId, a),
                        rally(UUID.randomUUID(), eventId, a),
                        cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Still a single 1.5x boost (30), not 2.25x (45) from two declarations.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(80);
    }

    @Test
    void replay_momentumLandsOnRound1OpeningWeightsBeforeSameRoundSeal() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.momentumBonus()).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("SEAL", eventId, a), momentum(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // The Round 1 SEAL locks the already-boosted weight rather than declining the bonus.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(60);
        assertThat(futureEvent.outcomes())
                .filteredOn(Outcome::sealed)
                .extracting(Outcome::outcomeId)
                .containsExactly(a);
    }

    @Test
    void replay_momentumAppliesOnceAndNeverBoostsAMatchingTransfer() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.momentumBonus()).willReturn(10);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(momentum(UUID.randomUUID(), eventId, a), cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // 50 + 10 bonus + unboosted 20; the Rally multiplier is never consulted.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(80);
        then(rules).should(never()).rallyMultiplier();
    }

    @Test
    void replay_momentumAgainstSealedOutcome_isDeclined() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        futureEvent.sealOutcome(a);
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.momentumBonus()).willReturn(10);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(momentum(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(50);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(30);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void replay_momentumIsNeverAppliedByALaterRound(int roundNumber) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        lenient().when(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER)).thenReturn(List.of());
        given(futureEvents.findById(eventId))
                .willReturn(drafted(eventId, outcome(a, 50), outcome(UUID.randomUUID(), 50)));
        // A MOMENTUM entry only ever reaches Round 1's buffer; a later round must still ignore one defensively.
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, roundNumber))
                .willReturn(List.of(momentum(UUID.randomUUID(), eventId, a)));

        replayAfterEarlierRounds(roundNumber);

        then(futureEvents).should(never()).append(any(), any());
    }

    @ParameterizedTest
    @EnumSource(NullifyTargetPosition.class)
    void replay_nullifyNamingTheMomentumDeclarer_cancelsTheBonus(NullifyTargetPosition position) {
        var declarer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        momentum(declarer, UUID.randomUUID(), UUID.randomUUID()),
                        nullifyTargets(UUID.randomUUID(), position.targets(declarer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @ParameterizedTest
    @EnumSource(NullifyTargetPosition.class)
    void replay_cancelledMomentum_leavesOnlyTheOtherActionsAgainstDeclarationTimeWeights(
            NullifyTargetPosition position) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var declarer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 85), outcome(b, 10), outcome(c, 5));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        momentum(declarer, eventId, a),
                        cardPlayed("PUSH", eventId, null, b),
                        cardPlayed("PUSH", eventId, null, c),
                        nullifyTargets(UUID.randomUUID(), position.targets(declarer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var otherActions = List.of(
                new SimultaneousShift(new ProbabilityShift.Push(b), 20),
                new SimultaneousShift(new ProbabilityShift.Push(c), 20));
        var withoutBonus = drafted(eventId, outcome(a, 85), outcome(b, 10), outcome(c, 5));
        withoutBonus.applySimultaneousShifts(otherActions, 0, 90);
        var withBonus = drafted(eventId, outcome(a, 85), outcome(b, 10), outcome(c, 5));
        withBonus.applyShift(new ProbabilityShift.Push(a), 10, 0, 90);
        withBonus.applySimultaneousShifts(otherActions, 0, 90);
        assertThat(futureEvent.outcomes()).isEqualTo(withoutBonus.outcomes()).isNotEqualTo(withBonus.outcomes());
    }

    @Test
    void replay_nullifyNamingAnotherPlayer_leavesTheMomentumBonus() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.momentumBonus()).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        momentum(UUID.randomUUID(), eventId, a),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, b),
                        nullifyTargets(UUID.randomUUID(), List.of(pushingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(60);
    }

    @ParameterizedTest
    @EnumSource(NullifyTargetPosition.class)
    void replay_nullifyNamingTheRallyDeclarer_cancelsTheBoost(NullifyTargetPosition position) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var declarer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        rally(declarer, eventId, a),
                        cardPlayed("PUSH", eventId, null, a),
                        nullifyTargets(UUID.randomUUID(), position.targets(declarer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
        then(rules).should(never()).rallyMultiplier();
    }

    @Test
    void replay_sameWeaverThreadsTwice_offersTheLinksInTargetOrderWhateverTheArrivalOrder() {
        var weaver = UUID.randomUUID();
        var lowerEvent = UUID.fromString("00000000-0000-4000-8000-000000000001");
        var higherEvent = UUID.fromString("00000000-0000-4000-8000-000000000002");
        var outcome = UUID.randomUUID();
        given(futureEvents.findById(any())).willReturn(drafted(UUID.randomUUID(), outcome(outcome, 100)));
        var actions = List.of(
                specialActionBy(weaver, "THREAD", higherEvent, outcome),
                specialActionBy(weaver, "THREAD", lowerEvent, outcome));

        for (var arrival : List.of(actions, actions.reversed())) {
            given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(arrival);
            var order = inOrder(weaverChainSaga);

            handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

            order.verify(weaverChainSaga).playThread(GAME_ID, ERA_NUMBER, weaver, lowerEvent, outcome);
            order.verify(weaverChainSaga).playThread(GAME_ID, ERA_NUMBER, weaver, higherEvent, outcome);
            clearInvocations(weaverChainSaga);
        }
    }

    @Test
    void replay_nullifyNamingADeclarerWithARound1Card_cancelsTheDeclarationWhateverTheArrivalOrder() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var declarer = UUID.randomUUID();
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        var actions = List.of(
                cardPlayedBy(declarer, "PUSH", eventId, null, a),
                nullifyTargets(UUID.randomUUID(), List.of(declarer)),
                rally(declarer, eventId, a));

        for (var arrival : List.of(actions, actions.reversed())) {
            var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
            given(futureEvents.findById(eventId)).willReturn(futureEvent);
            given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(arrival);

            handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

            assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
        }
        then(rules).should(never()).rallyMultiplier();
    }

    @Test
    void replay_tapestryIsArmedBeforeASameRoundAnnihilateRegardlessOfSubmissionOrder() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var futureEvent =
                drafted(eventId, outcome(a, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialAction("ANNIHILATE", eventId, a), specialActionBy(weaver, "TAPESTRY", null, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var inOrder = inOrder(weaverChainSaga);
        inOrder.verify(weaverChainSaga).playTapestry(GAME_ID, ERA_NUMBER, weaver);
        inOrder.verify(weaverChainSaga).annihilateOutcome(GAME_ID, ERA_NUMBER, eventId, a);
    }

    @Test
    void replay_reweaveAndThreadAreJudgedAfterASameRoundAnnihilate() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var reweaver = UUID.randomUUID();
        var threader = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(threader, "THREAD", eventId, a),
                        specialActionBy(reweaver, "REWEAVE", eventId, b),
                        specialAction("ANNIHILATE", eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var inOrder = inOrder(weaverChainSaga);
        inOrder.verify(weaverChainSaga).annihilateOutcome(GAME_ID, ERA_NUMBER, eventId, a);
        inOrder.verify(weaverChainSaga).playReweave(GAME_ID, ERA_NUMBER, reweaver, eventId, b);
        inOrder.verify(weaverChainSaga).playThread(GAME_ID, ERA_NUMBER, threader, eventId, a);
    }

    @ParameterizedTest
    @ValueSource(strings = {"THREAD", "TAPESTRY", "REWEAVE"})
    void replay_nullifyNamingTheWeaver_cancelsTheirSpecial(String specialAction) {
        var weaver = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(weaver, specialAction, UUID.randomUUID(), UUID.randomUUID()),
                        nullifyTargets(UUID.randomUUID(), List.of(weaver))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(weaverChainSaga).shouldHaveNoInteractions();
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_rejectedThread_appliesNoShift() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        given(futureEvents.findById(eventId))
                .willReturn(drafted(eventId, outcome(a, 50), outcome(UUID.randomUUID(), 50)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialActionBy(weaver, "THREAD", eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(weaverChainSaga).should().playThread(GAME_ID, ERA_NUMBER, weaver, eventId, a);
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_acceptedThreadShift_combinesSimultaneouslyWithSameRoundShifts() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 80), outcome(b, 10), outcome(c, 10));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(weaverChainSaga.playThread(GAME_ID, ERA_NUMBER, weaver, eventId, b))
                .willReturn(true);
        given(rules.threadShift()).willReturn(10);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(
                        List.of(cardPlayed("PUSH", eventId, null, a), specialActionBy(weaver, "THREAD", eventId, b)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var expected = drafted(eventId, outcome(a, 80), outcome(b, 10), outcome(c, 10));
        expected.applySimultaneousShifts(
                List.of(
                        new SimultaneousShift(new ProbabilityShift.Push(a), 20),
                        new SimultaneousShift(new ProbabilityShift.Push(b), 10)),
                0,
                90);
        assertThat(futureEvent.outcomes()).isEqualTo(expected.outcomes());
    }

    @Test
    void replay_rallyBoostsARound1ThreadShiftTowardTheDeclaredOutcome() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(weaverChainSaga.playThread(GAME_ID, ERA_NUMBER, weaver, eventId, a))
                .willReturn(true);
        given(rules.threadShift()).willReturn(10);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(
                        List.of(rally(UUID.randomUUID(), eventId, a), specialActionBy(weaver, "THREAD", eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // 10 * 1.5 = 15, not the unboosted 10.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(65);
    }

    @Test
    void replay_zeroThreadShift_stillOpensPendingLinkWithoutMovingProbability() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(weaverChainSaga.playThread(GAME_ID, ERA_NUMBER, weaver, eventId, a))
                .willReturn(true);
        given(rules.threadShift()).willReturn(0);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialActionBy(weaver, "THREAD", eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(weaverChainSaga).should().playThread(GAME_ID, ERA_NUMBER, weaver, eventId, a);
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(50);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(30);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(20);
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_zeroThreadShiftWithRally_staysUnchanged() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(weaverChainSaga.playThread(GAME_ID, ERA_NUMBER, weaver, eventId, a))
                .willReturn(true);
        given(rules.threadShift()).willReturn(0);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(
                        List.of(rally(UUID.randomUUID(), eventId, a), specialActionBy(weaver, "THREAD", eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(weaverChainSaga).should().playThread(GAME_ID, ERA_NUMBER, weaver, eventId, a);
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(50);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(30);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(20);
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_momentumPrecedesARound1ThreadShift() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 80), outcome(b, 15), outcome(c, 5));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(weaverChainSaga.playThread(GAME_ID, ERA_NUMBER, weaver, eventId, b))
                .willReturn(true);
        given(rules.momentumBonus()).willReturn(10);
        given(rules.threadShift()).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(weaver, "THREAD", eventId, b), momentum(UUID.randomUUID(), eventId, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var threadShift = List.of(new SimultaneousShift(new ProbabilityShift.Push(b), 10));
        var momentumFirst = drafted(eventId, outcome(a, 80), outcome(b, 15), outcome(c, 5));
        momentumFirst.applyShift(new ProbabilityShift.Push(a), 10, 0, 90);
        momentumFirst.applySimultaneousShifts(threadShift, 0, 90);
        var threadFirst = drafted(eventId, outcome(a, 80), outcome(b, 15), outcome(c, 5));
        threadFirst.applySimultaneousShifts(threadShift, 0, 90);
        threadFirst.applyShift(new ProbabilityShift.Push(a), 10, 0, 90);
        assertThat(futureEvent.outcomes()).isEqualTo(momentumFirst.outcomes()).isNotEqualTo(threadFirst.outcomes());
    }

    @Test
    void replay_collide_equalizesTwoOutcomes() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("COLLIDE", eventId, a, b)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(40);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(40);
    }

    @Test
    void replay_collide_oddPair_equalizesExactlyMovingRemainderToThird() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 31), outcome(c, 19));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("COLLIDE", eventId, a, b)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(40);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(40);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(20);
    }

    @Test
    void replay_collide_lowerOddPair_tiesWithoutChangingHighest() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 25), outcome(b, 26), outcome(c, 49));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("COLLIDE", eventId, a, b)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(25);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(25);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(50);
    }

    @Test
    void replay_redirectRetargetsNamedPlayersShiftRegardlessOfSubmissionOrder() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var redirectingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(redirectingPlayer, "REDIRECT", pushingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // REDIRECT was submitted before PUSH but still advances its destination from a to b.
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(50);
        assertThat(probabilityOf(futureEvent, a) + probabilityOf(futureEvent, b) + probabilityOf(futureEvent, c))
                .isEqualTo(100);
    }

    @Test
    void replay_redirectTargetingSkippedPlayer_isNoOp() {
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(playerTargetedCard(UUID.randomUUID(), "REDIRECT", UUID.randomUUID(), null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(any());
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_redirectTargetingNonShifter_isNoOp() {
        var targetPlayer = UUID.randomUUID();
        var scannedEventId = UUID.randomUUID();
        given(futureEvents.findById(scannedEventId))
                .willReturn(drafted(scannedEventId, outcome(UUID.randomUUID(), 100)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(targetPlayer, "SCAN", scannedEventId, null, null),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", targetPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // REDIRECT targeting a non-shifter (SCAN) has no probability effect. SCAN itself never mutates —
        // its read of the target's post-round state to build a reveal entitlement is expected.
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_redirectIntoSealedOutcome_isBlockedWithoutBreach() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialAction("SEAL", eventId, b),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", pushingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(50);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(30);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(20);
    }

    @Test
    void replay_redirectWrapsAcrossDeclaredOutcomeOrder() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, c),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", pushingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
    }

    @Test
    void replay_redirectPreservesSwingSourceAndSkipsItWhenSelectingDestination() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var swingingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.swingShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(swingingPlayer, "SWING", eventId, a, b),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", swingingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(40);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(30);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(30);
    }

    @Test
    void replay_nullifiedRedirectLeavesNamedShiftAtSubmittedDestination() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var redirectingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(redirectingPlayer, "REDIRECT", pushingPlayer, null),
                        nullifyTargets(UUID.randomUUID(), List.of(redirectingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
    }

    @Test
    void replay_redirectTargetingCollide_isNoOp() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var collidingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(collidingPlayer, "COLLIDE", eventId, a, b),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", collidingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(40);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(40);
    }

    @Test
    void replay_corruptThenRedirectUsesEffectiveDestinationAndConfirmsSubmittedTarget() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var targetPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.suppressShift(CardGrade.II)).willReturn(-10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(targetPlayer, "PUSH", eventId, null, a),
                        corrupt(UUID.randomUUID(), targetPlayer),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", targetPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, b)).isEqualTo(20);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var confirmed = (CorruptInversionConfirmed) captor.getValue().payload();
        assertThat(confirmed.targetOutcomeId()).isEqualTo(a);
        assertThat(confirmed.tookEffect()).isTrue();
    }

    @Test
    void replay_amplifyAppliesToTheRedirectedShift() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var targetPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.amplifyMultiplier(CardGrade.II)).willReturn(2.0);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(targetPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", targetPlayer, null),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", targetPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, b)).isEqualTo(50);
    }

    @Test
    void replay_rallyBoostsTheRedirectedDestination() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var targetPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.rallyMultiplier()).willReturn(1.5);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        rally(UUID.randomUUID(), eventId, b),
                        cardPlayedBy(targetPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", targetPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, b)).isEqualTo(60);
    }

    @Test
    void replay_mimicKeepsTheSubmittedDestinationWhileTheOriginalIsRedirected() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var targetPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayedBy(targetPlayer, "PUSH", eventId, null, a),
                        mimic(UUID.randomUUID(), eventId, a),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", targetPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // Both measure from 50/30/20: the copy pushes A (+20/-12/-8), the redirected original pushes B (-14/+20/-6).
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(56);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(38);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(6);
    }

    @Test
    void replay_amplifiedShiftIntoSealedOutcome_isBlockedWithoutBreach() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var pushingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.amplifyMultiplier(CardGrade.II)).willReturn(2.0);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialAction("SEAL", eventId, a),
                        cardPlayedBy(pushingPlayer, "PUSH", eventId, null, a),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", pushingPlayer, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(probabilityOf(futureEvent, a)).isEqualTo(50);
        assertThat(probabilityOf(futureEvent, b)).isEqualTo(30);
        assertThat(probabilityOf(futureEvent, c)).isEqualTo(20);
    }

    @ParameterizedTest
    @CsvSource({
        "PUSH, 2",
        "SUPPRESS, 2",
        "SWING, 2",
        "COLLIDE, 2",
        "SEAL, 2",
        "ANNIHILATE, 2",
        "MIMIC, 2",
        "CASCADE, 2",
        "THREAD, 2",
        "REWEAVE, 2",
        "PUSH, 3",
        "SUPPRESS, 3",
        "SWING, 3",
        "COLLIDE, 3",
        "SEAL, 3",
        "ANNIHILATE, 3",
        "MIMIC, 3",
        "CASCADE, 3",
        "THREAD, 3",
        "REWEAVE, 3"
    })
    void replay_eventStalledInEarlierRound_ignoresEveryEffectTier(String effect, int laterRound) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, laterRound - 1))
                .willReturn(List.of(cardPlayed("STALL", eventId, null, null)));
        replayAfterEarlierRounds(laterRound - 1);
        assertThat(futureEvent.stalled()).isTrue();
        var stalledOutcomes = List.copyOf(futureEvent.outcomes());
        clearInvocations(futureEvents, publisher);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, laterRound)).willReturn(eventEffects(effect, eventId, b, a));

        replayAfterEarlierRounds(laterRound);

        assertThat(futureEvent.outcomes()).containsExactlyElementsOf(stalledOutcomes);
        assertThat(futureEvent.collidedPairs()).isEmpty();
        assertThat(futureEvent.stalled()).isTrue();
        then(futureEvents).should(never()).append(any(), any());
        then(weaverChainSaga).shouldHaveNoInteractions();
        then(cascadeCarryForward).shouldHaveNoInteractions();
        if ("MIMIC".equals(effect)) {
            then(publisher)
                    .should()
                    .publish(argThat(event -> event.payload() instanceof MimicCopyResolved result
                            && result.copied()
                            && !result.tookEffect()));
        }
        if (laterRound == 2) {
            then(publisher)
                    .should()
                    .publish(argThat(event ->
                            event.payload().equals(new AdjustedBandsPublished(GAME_ID, ERA_NUMBER, List.of()))));
        }
        then(publisher).should().roundReplayed(GAME_ID, ERA_NUMBER, laterRound);
        then(publisher).shouldHaveNoMoreInteractions();
    }

    @ParameterizedTest
    @CsvSource({
        "PUSH, true",
        "SUPPRESS, true",
        "SWING, true",
        "COLLIDE, true",
        "SEAL, true",
        "ANNIHILATE, true",
        "MIMIC, true",
        "CASCADE, true",
        "MOMENTUM, true",
        "THREAD, true",
        "REWEAVE, true",
        "PUSH, false",
        "SUPPRESS, false",
        "SWING, false",
        "COLLIDE, false",
        "SEAL, false",
        "ANNIHILATE, false",
        "MIMIC, false",
        "CASCADE, false",
        "MOMENTUM, false",
        "THREAD, false",
        "REWEAVE, false"
    })
    void replay_sameRoundStall_preservesEveryEffectTier(String effect, boolean stallFirst) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        stubEffectRules(effect);
        var actions = new ArrayList<>(eventEffects(effect, eventId, b, a));
        actions.add(cardPlayed("STALL", eventId, null, null));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(actions);

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertEffectApplied(effect, futureEvent, a);
        assertThat(futureEvent.stalled()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "PUSH",
                "SUPPRESS",
                "SWING",
                "COLLIDE",
                "SEAL",
                "ANNIHILATE",
                "MIMIC",
                "CASCADE",
                "THREAD",
                "REWEAVE"
            })
    void replay_nullifiedStall_allowsEveryEffectTierInLaterRound(String effect) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var stallingPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(UUID.randomUUID(), 20));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 1))
                .willReturn(List.of(
                        cardPlayedBy(stallingPlayer, "STALL", eventId, null, null),
                        nullifyTargets(UUID.randomUUID(), List.of(stallingPlayer))));
        handler.replay(GAME_ID, ERA_NUMBER, 1);
        assertThat(futureEvent.stalled()).isFalse();
        then(futureEvents).shouldHaveNoInteractions();
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        stubEffectRules(effect);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 3)).willReturn(eventEffects(effect, eventId, b, a));

        replayAfterEarlierRounds(3);

        assertEffectApplied(effect, futureEvent, a);
        assertThat(futureEvent.stalled()).isFalse();
    }

    @Test
    void replay_stalledShifterWithCorruptAndModifiers_producesNoConfirmation() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var shifterPlayer = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(UUID.randomUUID(), 20));
        futureEvent.markStalled();
        var before = List.copyOf(futureEvent.outcomes());
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 3))
                .willReturn(List.of(
                        cardPlayedBy(shifterPlayer, "PUSH", eventId, null, a),
                        corrupt(UUID.randomUUID(), shifterPlayer),
                        playerTargetedCard(UUID.randomUUID(), "AMPLIFY", shifterPlayer, null),
                        playerTargetedCard(UUID.randomUUID(), "REDIRECT", shifterPlayer, null),
                        mimic(UUID.randomUUID(), eventId, a)));

        replayAfterEarlierRounds(3);

        assertThat(futureEvent.outcomes()).containsExactlyElementsOf(before);
        then(futureEvents).should(never()).append(any(), any());
        then(publisher)
                .should()
                .publish(argThat(event -> event.payload() instanceof MimicCopyResolved result
                        && result.copied()
                        && !result.tookEffect()));
        then(publisher).should().roundReplayed(GAME_ID, ERA_NUMBER, 3);
        then(publisher).shouldHaveNoMoreInteractions();
        then(rules).shouldHaveNoInteractions();
    }

    @Test
    void replay_mixedStalledAndActiveTargets_appliesOnlyActiveEffects() {
        var stalledId = UUID.randomUUID();
        var activeId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var stalled = drafted(stalledId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        stalled.markStalled();
        var active = drafted(activeId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(stalledId)).willReturn(stalled);
        given(futureEvents.findById(activeId)).willReturn(active);
        stubEffectRules("PUSH");
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 3))
                .willReturn(List.of(
                        cardPlayed("PUSH", stalledId, null, a),
                        specialAction("ANNIHILATE", stalledId, a),
                        specialAction("CASCADE", stalledId, a),
                        cardPlayed("PUSH", activeId, null, a)));

        replayAfterEarlierRounds(3);

        assertThat(stalled.outcomes()).extracting(Outcome::probability).containsExactly(50, 30, 20);
        assertThat(stalled.outcomes()).allMatch(o -> !o.annihilated() && !o.sealed());
        assertEffectApplied("PUSH", active, a);
        then(futureEvents).should(times(1)).findById(stalledId);
        then(futureEvents).should(never()).append(eq(stalledId), any());
        then(publisher).should().roundReplayed(GAME_ID, ERA_NUMBER, 3);
        then(publisher).shouldHaveNoMoreInteractions();
        then(cascadeCarryForward).shouldHaveNoInteractions();
        then(weaverChainSaga).shouldHaveNoInteractions();
    }

    @Test
    void replay_carriedEventWithClearedStall_appliesEffectsInNextEra() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var futureEvent =
                drafted(eventId, outcome(a, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        futureEvent.markStalled();
        futureEvent.clearStalled();
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        stubEffectRules("PUSH");
        given(buffer.findByRound(GAME_ID, ERA_NUMBER + 1, 1)).willReturn(List.of(cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER + 1, 1);

        assertEffectApplied("PUSH", futureEvent, a);
        assertThat(futureEvent.stalled()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "PUSH",
                "SUPPRESS",
                "SWING",
                "COLLIDE",
                "SEAL",
                "ANNIHILATE",
                "MIMIC",
                "CASCADE",
                "MOMENTUM",
                "THREAD",
                "REWEAVE"
            })
    void replay_reusesLoadedEventAcrossEffectTiers(String effect) {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        stubEffectRules(effect);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 1)).willReturn(eventEffects(effect, eventId, b, a));

        handler.replay(GAME_ID, ERA_NUMBER, 1);

        assertEffectApplied(effect, futureEvent, a);
        then(futureEvents).should().findById(eventId);
    }

    @Test
    void replay_reusesPostEffectStateForScanAndBands() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var player = UUID.randomUUID();
        var history = new ArrayList<Object>(List.of(new FutureEventDrafted(
                eventId, List.of(outcome(a, 32), outcome(UUID.randomUUID(), 34), outcome(UUID.randomUUID(), 34)))));
        given(futureEvents.findById(eventId)).willAnswer(_ -> FutureEvent.replay(eventId, List.copyOf(history)));
        willAnswer(invocation -> {
                    history.add(invocation.getArgument(1));
                    return null;
                })
                .given(futureEvents)
                .append(eq(eventId), any());
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 2))
                .willReturn(List.of(
                        cardPlayed("PUSH", eventId, null, a), cardPlayedBy(player, "SCAN", eventId, null, null)));
        given(scanEntitlements.findByGameAndEra(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new ScanEntitlement(player, eventId)));
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        stubEffectRules("PUSH");
        given(bandRules.bandLowMax()).willReturn(30);
        given(bandRules.bandMediumMax()).willReturn(60);

        replayAfterEarlierRounds(2);

        then(futureEvents).should().findById(eventId);
        then(scanEntitlements).should().upsert(GAME_ID, ERA_NUMBER, player, eventId);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var revealed =
                (ProbabilityStateRevealed) captor.getAllValues().getFirst().payload();
        assertThat(revealed.outcomes())
                .filteredOn(outcome -> outcome.outcomeId().equals(a))
                .extracting(ProbabilityStateRevealed.OutcomeState::probability)
                .containsExactly(42);
        var bands = (AdjustedBandsPublished) captor.getAllValues().getLast().payload();
        assertThat(bandOf(bands.eventStates().getFirst(), a)).isEqualTo(ProbabilityBand.MEDIUM);
        assertThat(probabilityOf(FutureEvent.replay(eventId, history), a)).isEqualTo(42);
    }

    @Test
    void replay_erasureBeforeScanAndBands_reportsTheRealDrawChances() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var player = UUID.randomUUID();
        var history = new ArrayList<Object>(
                List.of(new FutureEventDrafted(eventId, List.of(outcome(a, 33), outcome(b, 33), outcome(c, 34)))));
        given(futureEvents.findById(eventId)).willAnswer(_ -> FutureEvent.replay(eventId, List.copyOf(history)));
        willAnswer(invocation -> {
                    history.add(invocation.getArgument(1));
                    return null;
                })
                .given(futureEvents)
                .append(eq(eventId), any());
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 2))
                .willReturn(List.of(
                        specialAction("ANNIHILATE", eventId, c), cardPlayedBy(player, "SCAN", eventId, null, null)));
        given(scanEntitlements.findByGameAndEra(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new ScanEntitlement(player, eventId)));
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(bandRules.bandLowMax()).willReturn(30);
        given(bandRules.bandMediumMax()).willReturn(60);

        replayAfterEarlierRounds(2);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeast(1)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(payloads)
                .filteredOn(ProbabilityStateRevealed.class::isInstance)
                .singleElement()
                .satisfies(revealed -> assertThat(((ProbabilityStateRevealed) revealed).outcomes())
                        .extracting(
                                ProbabilityStateRevealed.OutcomeState::probability,
                                ProbabilityStateRevealed.OutcomeState::isAnnihilated)
                        .containsExactly(tuple(50, false), tuple(50, false), tuple(0, true)));
        assertThat(payloads)
                .filteredOn(AdjustedBandsPublished.class::isInstance)
                .singleElement()
                .satisfies(published -> {
                    var eventState =
                            ((AdjustedBandsPublished) published).eventStates().getFirst();
                    assertThat(List.of(bandOf(eventState, a), bandOf(eventState, b), bandOf(eventState, c)))
                            .containsExactly(ProbabilityBand.MEDIUM, ProbabilityBand.MEDIUM, ProbabilityBand.LOW);
                });
    }

    @Test
    void replay_reloadsTargetsInLaterRounds() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var outcomes = List.of(outcome(a, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        var active = drafted(eventId, outcomes.toArray(Outcome[]::new));
        var stalled = drafted(eventId, outcomes.toArray(Outcome[]::new));
        stalled.markStalled();
        given(futureEvents.findById(eventId)).willReturn(active, stalled);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 1)).willReturn(List.of(cardPlayed("PUSH", eventId, null, a)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 3)).willReturn(List.of(cardPlayed("PUSH", eventId, null, a)));
        stubEffectRules("PUSH");

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(3);

        assertThat(probabilityOf(active, a)).isEqualTo(60);
        assertThat(probabilityOf(stalled, a)).isEqualTo(50);
        then(futureEvents).should(times(2)).findById(eventId);
        then(futureEvents).should().append(eq(eventId), any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @ExtendWith(OutputCaptureExtension.class)
    void replay_warnsOnceForUnavailableTargetAcrossEffectTiers(boolean resolved, CapturedOutput output) {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        if (resolved) {
            var futureEvent = drafted(eventId, outcome(outcomeId, 100));
            futureEvent.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));
            given(futureEvents.findById(eventId)).willReturn(futureEvent);
        } else {
            given(futureEvents.findById(eventId)).willThrow(new FutureEventNotFoundException(eventId));
        }
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 1))
                .willReturn(List.of(
                        specialAction("SEAL", eventId, outcomeId), cardPlayed("PUSH", eventId, null, outcomeId)));

        handler.replay(GAME_ID, ERA_NUMBER, 1);

        then(futureEvents).should().findById(eventId);
        then(futureEvents).should(never()).append(any(), any());
        assertThat(output.getAll())
                .containsOnlyOnce("Buffered action targets " + (resolved ? "already-resolved" : "unknown")
                        + " FutureEvent " + eventId);
    }

    private static List<BufferedAction> eventEffects(String effect, UUID eventId, UUID source, UUID target) {
        return switch (effect) {
            case "PUSH", "SUPPRESS" -> List.of(cardPlayed(effect, eventId, null, target));
            case "SWING", "COLLIDE" -> List.of(cardPlayed(effect, eventId, source, target));
            case "MIMIC" ->
                List.of(cardPlayed("PUSH", eventId, null, target), mimic(UUID.randomUUID(), eventId, target));
            case "MOMENTUM" -> List.of(momentum(UUID.randomUUID(), eventId, target));
            default -> List.of(specialAction(effect, eventId, target));
        };
    }

    private void stubEffectRules(String effect) {
        switch (effect) {
            case "PUSH", "MIMIC" -> given(rules.pushShift(CardGrade.II)).willReturn(10);
            case "SUPPRESS" -> given(rules.suppressShift(CardGrade.II)).willReturn(-10);
            case "SWING" -> given(rules.swingShift(CardGrade.II)).willReturn(10);
            case "MOMENTUM" -> given(rules.momentumBonus()).willReturn(10);
            case "THREAD" -> {
                given(weaverChainSaga.playThread(eq(GAME_ID), eq(ERA_NUMBER), any(), any(), any()))
                        .willReturn(true);
                given(rules.threadShift()).willReturn(10);
            }
            default -> {
                // These effects have no configured grade-dependent shift magnitude.
            }
        }
        if (List.of("PUSH", "SUPPRESS", "SWING", "COLLIDE", "MIMIC", "MOMENTUM", "THREAD")
                .contains(effect)) {
            given(rules.probabilityFloor()).willReturn(0);
            given(rules.probabilityCeiling()).willReturn(90);
        }
    }

    private void assertEffectApplied(String effect, FutureEvent event, UUID target) {
        switch (effect) {
            case "PUSH", "SWING", "MOMENTUM" ->
                assertThat(probabilityOf(event, target)).isEqualTo(60);
            case "THREAD" -> {
                assertThat(probabilityOf(event, target)).isEqualTo(60);
                then(weaverChainSaga)
                        .should()
                        .playThread(eq(GAME_ID), eq(ERA_NUMBER), any(), eq(event.id()), eq(target));
            }
            case "REWEAVE" ->
                then(weaverChainSaga)
                        .should()
                        .playReweave(eq(GAME_ID), eq(ERA_NUMBER), any(), eq(event.id()), eq(target));
            case "SUPPRESS", "COLLIDE" ->
                assertThat(probabilityOf(event, target)).isEqualTo(40);
            case "MIMIC" -> assertThat(probabilityOf(event, target)).isEqualTo(70);
            case "SEAL" -> assertThat(event.outcomes().getFirst().sealed()).isTrue();
            case "ANNIHILATE" -> {
                assertThat(event.isAnnihilated(target)).isTrue();
                then(weaverChainSaga).should().annihilateOutcome(GAME_ID, ERA_NUMBER, event.id(), target);
                assertThat(annihilationResolutions()).hasSize(1);
            }
            case "CASCADE" ->
                then(cascadeCarryForward).should().arm(eq(GAME_ID), eq(ERA_NUMBER), any(), eq(event.id()), eq(target));
            default -> throw new IllegalArgumentException("Unknown effect: " + effect);
        }
    }

    @Test
    void replay_stall_marksEventStalled() {
        var eventId = UUID.randomUUID();
        var futureEvent = drafted(
                eventId,
                outcome(UUID.randomUUID(), 50),
                outcome(UUID.randomUUID(), 30),
                outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("STALL", eventId, null, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(futureEvent.stalled()).isTrue();
    }

    @Test
    void replay_annihilateTargetingAnAlreadyResolvedEvent_skipsItInsteadOfCrashingTheRound() {
        // game-service does not restrict ANNIHILATE's target to the current era, so a client can legitimately
        // name a past, already-resolved event; FutureEvent.annihilateOutcome throws for one. Regression for a
        // round that used to crash entirely instead of just skipping the one stale action.
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var futureEvent = drafted(
                eventId, outcome(outcomeId, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        futureEvent.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("ANNIHILATE", eventId, outcomeId)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).append(any(), any());
        then(weaverChainSaga).should(never()).annihilateOutcome(any(), anyInt(), any(), any());
    }

    @Test
    void replay_annihilate_notifiesWeaverChainSaga() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var futureEvent =
                drafted(eventId, outcome(target, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("ANNIHILATE", eventId, target)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(weaverChainSaga).should().annihilateOutcome(GAME_ID, ERA_NUMBER, eventId, target);
    }

    @Test
    void replay_foresightThenAnnihilate_routesErasedWeightToTheWrittenOutcome() {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(1, specialAction("FORESIGHT", w.eventId(), w.o3()));
        givenRound(2, specialAction("ANNIHILATE", w.eventId(), w.o1()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);

        assertThat(w.weights()).containsExactly(0, 30, 70);
        then(futureEvents).should().append(w.eventId(), new OutcomeWritten(w.eventId(), w.o3(), 1));
        var published = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(published.capture());
        assertThat(published.getAllValues())
                .extracting(TimelineEventEnvelope::payload)
                .noneMatch(OutcomeWritten.class::isInstance)
                .filteredOn(AnnihilationResolved.class::isInstance)
                .hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void replay_sameRoundForesight_isWrittenBeforeAnnihilateInEitherBufferOrder(boolean foresightFirst) {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        var foresight = specialAction("FORESIGHT", w.eventId(), w.o2());
        var annihilate = specialAction("ANNIHILATE", w.eventId(), w.o1());
        givenRound(2, foresightFirst ? List.of(foresight, annihilate) : List.of(annihilate, foresight));

        replayAfterEarlierRounds(2);

        assertThat(w.weights()).containsExactly(0, 80, 20);
    }

    @Test
    void replay_routedErasure_isCappedAtTheCeiling() {
        var w = writtenOutcomeFixture(70, 25, 5);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(1, specialAction("FORESIGHT", w.eventId(), w.o2()));
        givenRound(2, specialAction("ANNIHILATE", w.eventId(), w.o1()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);

        assertThat(w.weights()).containsExactly(0, 90, 10);
    }

    @Test
    void replay_annihilateWithoutForesight_isProportional() {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(2, specialAction("ANNIHILATE", w.eventId(), w.o1()));

        replayAfterEarlierRounds(2);

        assertThat(w.weights()).containsExactly(0, 60, 40);
    }

    @Test
    void replay_laterForesight_doesNotReachBackToAnEarlierErasure() {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(2, specialAction("ANNIHILATE", w.eventId(), w.o1()));
        givenRound(3, specialAction("FORESIGHT", w.eventId(), w.o3()));

        replayAfterEarlierRounds(2);
        replayAfterEarlierRounds(3);

        assertThat(w.weights()).containsExactly(0, 60, 40);
    }

    @Test
    void replay_foresightAfterTheBetWindow_writesNothingAndRoutesErasureProportionally() {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(
                3,
                List.of(
                        specialAction("FORESIGHT", w.eventId(), w.o1()),
                        specialAction("ANNIHILATE", w.eventId(), w.o1())));

        replayAfterEarlierRounds(3);

        assertThat(w.weights()).containsExactly(0, 60, 40);
        then(futureEvents).should(never()).append(any(), any(OutcomeWritten.class));
    }

    @Test
    void replay_foresightAfterTheBetWindow_doesNotUseUpTheEraAllowance() {
        var first = writtenOutcomeFixture(50, 30, 20);
        var second = writtenOutcomeFixture(50, 30, 20);
        givenEraEvents(first, second);
        givenRound(3, specialAction("FORESIGHT", first.eventId(), first.o3()));
        givenRound(2, specialAction("FORESIGHT", second.eventId(), second.o2()));

        rememberHandoffs().put(new Coordinate(GAME_ID, ERA_NUMBER, 1), Handoff.PROCESSED);
        handler.replay(GAME_ID, ERA_NUMBER, 3);
        then(buffer).should(never()).findByRound(GAME_ID, ERA_NUMBER, 3);
        handler.replay(GAME_ID, ERA_NUMBER, 2);
        then(buffer).should().findByRound(GAME_ID, ERA_NUMBER, 3);

        then(futureEvents).should(never()).append(eq(first.eventId()), any(OutcomeWritten.class));
        then(futureEvents).should().append(second.eventId(), new OutcomeWritten(second.eventId(), second.o2(), 2));
    }

    @Test
    void replay_foresightAfterTheBetWindow_isWrittenWhenTheWindowIsRoundThree() {
        factionBetLatestRound = 3;
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(
                3,
                List.of(
                        specialAction("FORESIGHT", w.eventId(), w.o3()),
                        specialAction("ANNIHILATE", w.eventId(), w.o1())));

        replayAfterEarlierRounds(3);

        assertThat(w.weights()).containsExactly(0, 30, 70);
        then(futureEvents).should().append(w.eventId(), new OutcomeWritten(w.eventId(), w.o3(), 3));
    }

    @ParameterizedTest
    @CsvSource({"1,1,true", "1,2,false", "1,3,false", "2,2,true", "2,3,false", "3,3,true"})
    void replay_foresightWritesOnlyWithinTheBetWindow(int window, int round, boolean written) {
        factionBetLatestRound = window;
        var w = writtenOutcomeFixture(50, 30, 20);
        givenRound(round, specialAction("FORESIGHT", w.eventId(), w.o3()));

        replayAfterEarlierRounds(round);

        if (written) {
            then(futureEvents).should().append(w.eventId(), new OutcomeWritten(w.eventId(), w.o3(), round));
        } else {
            then(futureEvents).should(never()).append(any(), any(OutcomeWritten.class));
        }
    }

    @Test
    void replay_nullifiedForesight_writesNothing() {
        var w = writtenOutcomeFixture(50, 30, 20);
        var prophet = UUID.randomUUID();
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(
                2,
                List.of(
                        specialActionBy(prophet, "FORESIGHT", w.eventId(), w.o3()),
                        nullifyTargets(UUID.randomUUID(), List.of(prophet)),
                        specialAction("ANNIHILATE", w.eventId(), w.o1())));

        replayAfterEarlierRounds(2);

        assertThat(w.weights()).containsExactly(0, 60, 40);
        then(futureEvents).should(never()).append(any(), any(OutcomeWritten.class));
    }

    @Test
    void replay_sealedWrittenOutcome_keepsItsWeight() {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(
                1,
                List.of(specialAction("FORESIGHT", w.eventId(), w.o3()), specialAction("SEAL", w.eventId(), w.o3())));
        givenRound(2, specialAction("ANNIHILATE", w.eventId(), w.o1()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);

        assertThat(w.weights()).containsExactly(0, 80, 20);
    }

    @Test
    void replay_firstForesightStands() {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(1, specialAction("FORESIGHT", w.eventId(), w.o3()));
        givenRound(2, specialAction("FORESIGHT", w.eventId(), w.o2()));
        givenRound(3, specialAction("ANNIHILATE", w.eventId(), w.o1()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);
        replayAfterEarlierRounds(3);

        assertThat(w.weights()).containsExactly(0, 30, 70);
        then(futureEvents).should(never()).append(any(), eq(new OutcomeWritten(w.eventId(), w.o2(), 2)));
    }

    @Test
    void replay_ruleSwitchedOff_keepsProportionalRedistribution() {
        var w = writtenOutcomeFixture(50, 30, 20);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(false);
        givenRound(1, specialAction("FORESIGHT", w.eventId(), w.o3()));
        givenRound(2, specialAction("ANNIHILATE", w.eventId(), w.o1()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);

        assertThat(w.weights()).containsExactly(0, 60, 40);
    }

    @Test
    void replay_secondEventOfTheEra_writesNothingUnderTheDefaultCap() {
        var first = writtenOutcomeFixture(50, 30, 20);
        var second = writtenOutcomeFixture(50, 30, 20);
        givenEraEvents(first, second);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(1, specialAction("FORESIGHT", first.eventId(), first.o3()));
        givenRound(2, specialAction("FORESIGHT", second.eventId(), second.o3()));
        givenRound(3, specialAction("ANNIHILATE", second.eventId(), second.o1()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);
        replayAfterEarlierRounds(3);

        assertThat(second.weights()).containsExactly(0, 60, 40);
        then(futureEvents).should().append(first.eventId(), new OutcomeWritten(first.eventId(), first.o3(), 1));
        then(futureEvents).should(never()).append(eq(second.eventId()), any(OutcomeWritten.class));
    }

    @Test
    void replay_secondEventOfTheEra_isWrittenUnderACapOfTwo() {
        writingsPerEra = 2;
        var first = writtenOutcomeFixture(50, 30, 20);
        var second = writtenOutcomeFixture(50, 30, 20);
        givenEraEvents(first, second);
        given(rules.erasedWeightToWrittenOutcome()).willReturn(true);
        givenRound(1, specialAction("FORESIGHT", first.eventId(), first.o3()));
        givenRound(2, specialAction("FORESIGHT", second.eventId(), second.o3()));
        givenRound(3, specialAction("ANNIHILATE", second.eventId(), second.o1()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);
        replayAfterEarlierRounds(3);

        assertThat(second.weights()).containsExactly(0, 30, 70);
    }

    @Test
    void replay_cancelledFirstForesight_leavesTheAllowanceForALaterOne() {
        var first = writtenOutcomeFixture(50, 30, 20);
        var second = writtenOutcomeFixture(50, 30, 20);
        givenEraEvents(first, second);
        var prophet = UUID.randomUUID();
        givenRound(
                1,
                List.of(
                        specialActionBy(prophet, "FORESIGHT", first.eventId(), first.o3()),
                        nullifyTargets(UUID.randomUUID(), List.of(prophet))));
        givenRound(2, specialActionBy(prophet, "FORESIGHT", second.eventId(), second.o2()));

        handler.replay(GAME_ID, ERA_NUMBER, 1);
        replayAfterEarlierRounds(2);

        then(futureEvents).should(never()).append(eq(first.eventId()), any(OutcomeWritten.class));
        then(futureEvents).should().append(second.eventId(), new OutcomeWritten(second.eventId(), second.o2(), 2));
    }

    private void givenEraEvents(WrittenOutcomeFixture... fixtures) {
        var indexed = new ArrayList<FutureEventEraIndexPort.IndexedEventId>();
        for (int index = 0; index < fixtures.length; index++) {
            indexed.add(new FutureEventEraIndexPort.IndexedEventId(fixtures[index].eventId(), index));
        }
        lenient().when(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER)).thenReturn(List.copyOf(indexed));
    }

    @Test
    void replay_foresightWithoutTargets_writesNothing() {
        givenRound(1, specialAction("FORESIGHT", null, null));

        handler.replay(GAME_ID, ERA_NUMBER, 1);

        then(futureEvents).shouldHaveNoInteractions();
    }

    private WrittenOutcomeFixture writtenOutcomeFixture(int first, int second, int third) {
        var eventId = UUID.randomUUID();
        var o1 = UUID.randomUUID();
        var o2 = UUID.randomUUID();
        var o3 = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(o1, first), outcome(o2, second), outcome(o3, third));
        lenient().when(futureEvents.findById(eventId)).thenReturn(futureEvent);
        lenient().when(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER)).thenReturn(List.of());
        return new WrittenOutcomeFixture(eventId, o1, o2, o3, futureEvent);
    }

    private void givenRound(int roundNumber, BufferedAction action) {
        givenRound(roundNumber, List.of(action));
    }

    private void givenRound(int roundNumber, List<BufferedAction> actions) {
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, roundNumber)).willReturn(actions);
    }

    /** One event whose stored state the mocked repository hands back to every round's replay. */
    private record WrittenOutcomeFixture(UUID eventId, UUID o1, UUID o2, UUID o3, FutureEvent futureEvent) {
        List<Integer> weights() {
            return List.of(
                    probabilityOf(futureEvent, o1), probabilityOf(futureEvent, o2), probabilityOf(futureEvent, o3));
        }
    }

    @Test
    void replay_nullifiedAnnihilate_neverNotifiesWeaverChainSaga() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var annihilatingPlayer = UUID.randomUUID();
        var nullifyingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(annihilatingPlayer, "ANNIHILATE", eventId, target),
                        nullifyTargets(nullifyingPlayer, List.of(annihilatingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(eventId);
        then(weaverChainSaga).should(never()).annihilateOutcome(any(), anyInt(), any(), any());
    }

    @Test
    void replay_annihilateOnSoleLeader_reportsErasedLeader() {
        var eventId = UUID.randomUUID();
        var leader = UUID.randomUUID();
        var player = UUID.randomUUID();
        given(futureEvents.findById(eventId))
                .willReturn(drafted(
                        eventId, outcome(UUID.randomUUID(), 33), outcome(UUID.randomUUID(), 33), outcome(leader, 34)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialActionBy(player, "ANNIHILATE", eventId, leader)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(annihilationResolutions())
                .containsExactly(new AnnihilationResolved(
                        GAME_ID, ERA_NUMBER, ROUND_NUMBER, player, eventId, leader, true, true, false));
    }

    @Test
    void replay_tapestryCanBlockSameRoundAnnihilateWithoutMovingAnyWeight() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var eraser = UUID.randomUUID();
        var event = drafted(eventId, outcome(a, 40), outcome(b, 35), outcome(c, 25));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(eraser, "ANNIHILATE", eventId, b),
                        specialActionBy(weaver, "TAPESTRY", null, null)));
        given(weaverChainSaga.blockAnnihilate(GAME_ID, ERA_NUMBER, eventId, b)).willReturn(true);

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var order = inOrder(weaverChainSaga);
        order.verify(weaverChainSaga).playTapestry(GAME_ID, ERA_NUMBER, weaver);
        order.verify(weaverChainSaga).blockAnnihilate(GAME_ID, ERA_NUMBER, eventId, b);
        then(weaverChainSaga).should(never()).annihilateOutcome(any(), anyInt(), any(), any());
        then(futureEvents).should(never()).append(any(), any());
        assertThat(event.isEligible(b)).isTrue();
        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(40, 35, 25);
        assertThat(annihilationResolutions())
                .containsExactly(new AnnihilationResolved(
                        GAME_ID, ERA_NUMBER, ROUND_NUMBER, eraser, eventId, b, false, false, true));
    }

    @Test
    void replay_tapestryBlocksOnlyTheProtectedOutcomeWhenTwoAnnihilatesShareAnEvent() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var protectedOutcome = UUID.randomUUID();
        var unprotectedOutcome = UUID.randomUUID();
        var blockedEraser = UUID.randomUUID();
        var otherEraser = UUID.randomUUID();
        var event = drafted(eventId, outcome(a, 40), outcome(protectedOutcome, 35), outcome(unprotectedOutcome, 25));
        given(futureEvents.findById(eventId)).willReturn(event);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(blockedEraser, "ANNIHILATE", eventId, protectedOutcome),
                        specialActionBy(otherEraser, "ANNIHILATE", eventId, unprotectedOutcome)));
        given(weaverChainSaga.blockAnnihilate(eq(GAME_ID), eq(ERA_NUMBER), eq(eventId), any(UUID.class)))
                .willAnswer(invocation -> protectedOutcome.equals(invocation.getArgument(3)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(event.isEligible(protectedOutcome)).isTrue();
        assertThat(event.isAnnihilated(unprotectedOutcome)).isTrue();
        assertThat(probabilityOf(event, unprotectedOutcome)).isZero();
        then(weaverChainSaga).should(never()).annihilateOutcome(GAME_ID, ERA_NUMBER, eventId, protectedOutcome);
        then(weaverChainSaga).should().annihilateOutcome(GAME_ID, ERA_NUMBER, eventId, unprotectedOutcome);
        assertThat(annihilationResolutions())
                .containsExactlyInAnyOrder(
                        new AnnihilationResolved(
                                GAME_ID,
                                ERA_NUMBER,
                                ROUND_NUMBER,
                                blockedEraser,
                                eventId,
                                protectedOutcome,
                                false,
                                false,
                                true),
                        new AnnihilationResolved(
                                GAME_ID,
                                ERA_NUMBER,
                                ROUND_NUMBER,
                                otherEraser,
                                eventId,
                                unprotectedOutcome,
                                true,
                                false,
                                false));
    }

    @Test
    void replay_annihilateOnNonLeader_reportsErasedWithoutLead() {
        var eventId = UUID.randomUUID();
        var trailing = UUID.randomUUID();
        given(futureEvents.findById(eventId))
                .willReturn(drafted(
                        eventId,
                        outcome(trailing, 33),
                        outcome(UUID.randomUUID(), 33),
                        outcome(UUID.randomUUID(), 34)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("ANNIHILATE", eventId, trailing)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(annihilationResolutions())
                .extracting(AnnihilationResolved::erased, AnnihilationResolved::wasLeading)
                .containsExactly(tuple(true, false));
    }

    @Test
    void replay_annihilateOnTiedLeader_reportsLeader() {
        var eventId = UUID.randomUUID();
        var tied = UUID.randomUUID();
        given(futureEvents.findById(eventId))
                .willReturn(drafted(
                        eventId, outcome(tied, 40), outcome(UUID.randomUUID(), 40), outcome(UUID.randomUUID(), 20)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("ANNIHILATE", eventId, tied)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(annihilationResolutions())
                .extracting(AnnihilationResolved::erased, AnnihilationResolved::wasLeading)
                .containsExactly(tuple(true, true));
    }

    @Test
    void replay_annihilateOnAlreadyAnnihilatedOutcome_reportsNotErased() {
        var eventId = UUID.randomUUID();
        var erased = UUID.randomUUID();
        given(futureEvents.findById(eventId))
                .willReturn(drafted(
                        eventId,
                        new Outcome(erased, "outcome", 60, false, true),
                        outcome(UUID.randomUUID(), 20),
                        outcome(UUID.randomUUID(), 20)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("ANNIHILATE", eventId, erased)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(annihilationResolutions())
                .extracting(AnnihilationResolved::erased, AnnihilationResolved::wasLeading)
                .containsExactly(tuple(false, false));
    }

    @Test
    void replay_annihilateOfLastEligibleOutcome_rejectedWithoutStateChange() {
        var eventId = UUID.randomUUID();
        var lastLive = UUID.randomUUID();
        var player = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(lastLive, "last", 50),
                                new Outcome(UUID.randomUUID(), "erased-b", 30, false, true),
                                new Outcome(UUID.randomUUID(), "erased-c", 20, false, true)))));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialActionBy(player, "ANNIHILATE", eventId, lastLive)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).append(any(), any());
        then(weaverChainSaga).should(never()).annihilateOutcome(any(), anyInt(), any(), any());
        assertThat(annihilationResolutions()).isEmpty();
        assertThat(specialRejections())
                .extracting(
                        SpecialRejectedEvent::specialAction,
                        SpecialRejectedEvent::playerId,
                        SpecialRejectedEvent::targetEventId,
                        SpecialRejectedEvent::targetOutcomeId,
                        SpecialRejectedEvent::reason)
                .containsExactly(tuple("ANNIHILATE", player, eventId, lastLive, "ERASURE_OUT_OF_BOUNDS"));
    }

    @Test
    void replay_annihilateLeavingDrawableWeight_appliesNormally() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(target, "target", 50),
                                new Outcome(UUID.randomUUID(), "other", 30),
                                new Outcome(UUID.randomUUID(), "erased", 20, false, true)))));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("ANNIHILATE", eventId, target)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should().append(eq(eventId), any(OutcomeAnnihilated.class));
        assertThat(annihilationResolutions())
                .extracting(AnnihilationResolved::erased, AnnihilationResolved::wasLeading)
                .containsExactly(tuple(true, true));
        assertThat(specialRejections()).isEmpty();
    }

    @Test
    void replay_annihilateNamingAlreadyErasedOutcome_silentNoOp() {
        var eventId = UUID.randomUUID();
        var erased = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(erased, "erased", 50, false, true),
                                new Outcome(UUID.randomUUID(), "live-b", 30),
                                new Outcome(UUID.randomUUID(), "live-c", 20)))));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialAction("ANNIHILATE", eventId, erased)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(annihilationResolutions())
                .extracting(AnnihilationResolved::erased, AnnihilationResolved::wasLeading)
                .containsExactly(tuple(false, false));
        assertThat(specialRejections()).isEmpty();
        then(futureEvents).should(never()).append(any(), any());
        then(weaverChainSaga).should(never()).annihilateOutcome(any(), anyInt(), any(), any());
    }

    @Test
    void replay_twoAnnihilatesOnOneEvent_areJudgedTogetherInEitherSubmissionOrder() {
        var eventId = UUID.randomUUID();
        var leader = UUID.randomUUID();
        var trailing = UUID.randomUUID();
        var leaderPlayer = UUID.randomUUID();
        var trailingPlayer = UUID.randomUUID();

        for (var leaderFirst : List.of(true, false)) {
            reset(publisher);
            given(futureEvents.findById(eventId))
                    .willReturn(drafted(
                            eventId, outcome(leader, 34), outcome(trailing, 33), outcome(UUID.randomUUID(), 33)));
            var arrival = List.of(
                    specialActionBy(leaderPlayer, "ANNIHILATE", eventId, leader),
                    specialActionBy(trailingPlayer, "ANNIHILATE", eventId, trailing));
            given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                    .willReturn(leaderFirst ? arrival : arrival.reversed());

            handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

            // Erasing both would leave the third outcome alone at 100%, so neither applies whichever came first.
            assertThat(annihilationResolutions()).isEmpty();
            assertThat(specialRejections())
                    .extracting(SpecialRejectedEvent::playerId, SpecialRejectedEvent::reason)
                    .containsExactlyInAnyOrder(
                            tuple(leaderPlayer, "ERASURE_OUT_OF_BOUNDS"),
                            tuple(trailingPlayer, "ERASURE_OUT_OF_BOUNDS"));
        }
    }

    @Test
    void replay_nullifiedAnnihilate_reportsNoResolution() {
        var eventId = UUID.randomUUID();
        var annihilatingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(annihilatingPlayer, "ANNIHILATE", eventId, UUID.randomUUID()),
                        nullifyTargets(UUID.randomUUID(), List.of(annihilatingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(annihilationResolutions()).isEmpty();
    }

    @Test
    void replay_twoAnnihilatesForLastTwoLiveOutcomes_bothRejectedTogether() {
        var eventId = UUID.randomUUID();
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var firstPlayer = UUID.randomUUID();
        var secondPlayer = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(first, "first", 50),
                                new Outcome(second, "second", 30),
                                new Outcome(UUID.randomUUID(), "erased", 20, false, true)))));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(firstPlayer, "ANNIHILATE", eventId, first),
                        specialActionBy(secondPlayer, "ANNIHILATE", eventId, second)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).append(any(), any());
        then(weaverChainSaga).should(never()).annihilateOutcome(any(), anyInt(), any(), any());
        assertThat(annihilationResolutions()).isEmpty();
        assertThat(specialRejections())
                .extracting(
                        SpecialRejectedEvent::specialAction,
                        SpecialRejectedEvent::playerId,
                        SpecialRejectedEvent::targetOutcomeId,
                        SpecialRejectedEvent::reason)
                .containsExactlyInAnyOrder(
                        tuple("ANNIHILATE", firstPlayer, first, "ERASURE_OUT_OF_BOUNDS"),
                        tuple("ANNIHILATE", secondPlayer, second, "ERASURE_OUT_OF_BOUNDS"));
    }

    @Test
    void replay_cascade_armsCarryForwardWithoutImmediatelyErasingTheOutcome() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var player = UUID.randomUUID();
        given(futureEvents.findById(eventId))
                .willReturn(drafted(
                        eventId, outcome(target, 50), outcome(UUID.randomUUID(), 30), outcome(UUID.randomUUID(), 20)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialActionBy(player, "CASCADE", eventId, target)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(cascadeCarryForward).should().arm(GAME_ID, ERA_NUMBER, player, eventId, target);
        then(futureEvents).should().findById(eventId);
        then(futureEvents).should(never()).append(any(), any());
    }

    @Test
    void replay_cascadeMissingTargetCoordinate_rejectedInsteadOfSilentlySkipped() {
        var player = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(specialActionBy(player, "CASCADE", null, null)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(cascadeCarryForward).should(never()).arm(any(), anyInt(), any(), any(), any());
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var rejected = (SpecialRejectedEvent) captor.getValue().payload();
        assertThat(rejected.specialAction()).isEqualTo("CASCADE");
        assertThat(rejected.playerId()).isEqualTo(player);
        assertThat(rejected.reason()).isEqualTo("MISSING_COORDINATE");
    }

    @Test
    void replay_nullifiedCascade_neverArmsCarryForward() {
        var eventId = UUID.randomUUID();
        var target = UUID.randomUUID();
        var cascadingPlayer = UUID.randomUUID();
        var nullifyingPlayer = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        specialActionBy(cascadingPlayer, "CASCADE", eventId, target),
                        nullifyTargets(nullifyingPlayer, List.of(cascadingPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(cascadeCarryForward).should(never()).arm(any(), anyInt(), any(), any(), any());
    }

    @Test
    void replay_invalidProbabilitySum_publishesResolutionFailed() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        // Outcomes sum to 95, not 100 — a pre-existing invalid state the guard must catch.
        var futureEvent = drafted(eventId, outcome(a, 45), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(10);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("PUSH", eventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var failed = (ResolutionFailed) captor.getValue().payload();
        assertThat(failed.gameId()).isEqualTo(GAME_ID);
        assertThat(failed.eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(failed.affectedEventId()).isEqualTo(eventId);
    }

    @Test
    void replay_collideSwingCappedPushSuppressAndStall_everySubmissionOrderResolvesIdentically() {
        var eventId = UUID.randomUUID();
        var stalledEventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        given(rules.pushShift(CardGrade.III)).willReturn(30);
        given(rules.swingShift(CardGrade.I)).willReturn(15);
        given(rules.suppressShift(CardGrade.II)).willReturn(-20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        List<Supplier<BufferedAction>> actions = List.of(
                () -> cardPlayed("COLLIDE", eventId, b, c),
                () -> cardPlayedByGraded(UUID.randomUUID(), "SWING", CardGrade.I, eventId, a, c),
                () -> cardPlayedByGraded(UUID.randomUUID(), "PUSH", CardGrade.III, eventId, null, a),
                () -> cardPlayed("SUPPRESS", eventId, null, b),
                () -> cardPlayed("STALL", stalledEventId, null, null));

        for (var order : permutations(List.of(0, 1, 2, 3, 4))) {
            var futureEvent = drafted(eventId, outcome(a, 70), outcome(b, 20), outcome(c, 10));
            var stalledEvent = drafted(stalledEventId, outcome(a, 34), outcome(b, 33), outcome(c, 33));
            given(futureEvents.findById(eventId)).willReturn(futureEvent);
            given(futureEvents.findById(stalledEventId)).willReturn(stalledEvent);
            given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                    .willReturn(order.stream()
                            .map(index -> actions.get(index).get())
                            .toList());

            handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

            // Summed alone-effects 93/-18/25 are fitted into [0, 90]: the 18-point deficit is shared by A and C.
            assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(84, 0, 16);
            assertThat(futureEvent.collidedPairs()).isEmpty();
            assertThat(stalledEvent.stalled()).isTrue();
        }
    }

    @Test
    void replay_collideSubmittedLast_doesNotGuaranteeTheTie() {
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(cardPlayed("PUSH", eventId, null, b), cardPlayed("COLLIDE", eventId, a, b)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(26, 60, 14);
        assertThat(futureEvent.collidedPairs()).isEmpty();
        then(publisher).should(never()).publish(any());
    }

    @Test
    void replay_round2_publishesBandedProbabilityForActiveEvents() {
        var eventId = UUID.randomUUID();
        var lowOutcome = UUID.randomUUID();
        var mediumOutcome = UUID.randomUUID();
        var highOutcome = UUID.randomUUID();
        var futureEvent =
                drafted(eventId, outcome(lowOutcome, 5), outcome(mediumOutcome, 33), outcome(highOutcome, 62));
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(bandRules.bandLowMax()).willReturn(30);
        given(bandRules.bandMediumMax()).willReturn(60);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 2)).willReturn(List.of());

        replayAfterEarlierRounds(2);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var payload = (AdjustedBandsPublished) captor.getValue().payload();
        assertThat(payload.gameId()).isEqualTo(GAME_ID);
        assertThat(payload.eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(payload.eventStates()).hasSize(1);
        var eventState = payload.eventStates().getFirst();
        assertThat(eventState.eventId()).isEqualTo(eventId);
        assertThat(bandOf(eventState, lowOutcome)).isEqualTo(ProbabilityBand.LOW);
        assertThat(bandOf(eventState, mediumOutcome)).isEqualTo(ProbabilityBand.MEDIUM);
        assertThat(bandOf(eventState, highOutcome)).isEqualTo(ProbabilityBand.HIGH);
    }

    @Test
    void replay_round2_excludesStalledEvents() {
        var activeEventId = UUID.randomUUID();
        var stalledEventId = UUID.randomUUID();
        var activeEvent = drafted(
                activeEventId,
                outcome(UUID.randomUUID(), 33),
                outcome(UUID.randomUUID(), 33),
                outcome(UUID.randomUUID(), 34));
        var stalledEvent = drafted(
                stalledEventId,
                outcome(UUID.randomUUID(), 33),
                outcome(UUID.randomUUID(), 33),
                outcome(UUID.randomUUID(), 34));
        stalledEvent.markStalled();
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(activeEventId, 0), new IndexedEventId(stalledEventId, 1)));
        given(futureEvents.findById(activeEventId)).willReturn(activeEvent);
        given(futureEvents.findById(stalledEventId)).willReturn(stalledEvent);
        given(bandRules.bandLowMax()).willReturn(30);
        given(bandRules.bandMediumMax()).willReturn(60);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 2)).willReturn(List.of());

        replayAfterEarlierRounds(2);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var payload = (AdjustedBandsPublished) captor.getValue().payload();
        assertThat(payload.eventStates())
                .extracting(AdjustedBandsPublished.EventState::eventId)
                .containsExactly(activeEventId);
    }

    @Test
    void replay_round1_doesNotPublishBandedProbability() {
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(List.of());

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(eraIndex).should(never()).findByGameIdAndEraNumber(any(), anyInt());
        then(publisher).should(never()).publish(any());
    }

    @Test
    void replay_round3_doesNotPublishBandedProbability() {
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, 3)).willReturn(List.of());

        replayAfterEarlierRounds(3);

        then(eraIndex).should(never()).findByGameIdAndEraNumber(any(), anyInt());
        then(publisher).should(never()).publish(any());
    }

    @Test
    void replay_scanListMode_createsOneEntitlementPerSelectedActiveEvent() {
        var player = UUID.randomUUID();
        var event1 = UUID.randomUUID();
        var event2 = UUID.randomUUID();
        given(futureEvents.findById(event1)).willReturn(drafted(event1, outcome(UUID.randomUUID(), 100)));
        given(futureEvents.findById(event2)).willReturn(drafted(event2, outcome(UUID.randomUUID(), 100)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(scanListMode(player, CardGrade.II, List.of(event1, event2))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(scanEntitlements).should().upsert(GAME_ID, ERA_NUMBER, player, event1);
        then(scanEntitlements).should().upsert(GAME_ID, ERA_NUMBER, player, event2);
    }

    @Test
    void replay_gradeIiiScanWithOneAlreadyStalledTarget_createsEntitlementsOnlyForActiveTargets() {
        var player = UUID.randomUUID();
        var active1 = UUID.randomUUID();
        var active2 = UUID.randomUUID();
        var stalledEventId = UUID.randomUUID();
        given(futureEvents.findById(active1)).willReturn(drafted(active1, outcome(UUID.randomUUID(), 100)));
        given(futureEvents.findById(active2)).willReturn(drafted(active2, outcome(UUID.randomUUID(), 100)));
        var stalledEvent = drafted(stalledEventId, outcome(UUID.randomUUID(), 100));
        stalledEvent.markStalled();
        given(futureEvents.findById(stalledEventId)).willReturn(stalledEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(scanListMode(player, CardGrade.III, List.of(active1, active2, stalledEventId))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(scanEntitlements).should().upsert(GAME_ID, ERA_NUMBER, player, active1);
        then(scanEntitlements).should().upsert(GAME_ID, ERA_NUMBER, player, active2);
        then(scanEntitlements).should(never()).upsert(GAME_ID, ERA_NUMBER, player, stalledEventId);
    }

    @Test
    void replay_scanTargetStalledInTheSameRound_createsNoEntitlement() {
        var player = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(UUID.randomUUID(), 100));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayed("STALL", eventId, null, null), scanListMode(player, CardGrade.I, List.of(eventId))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        assertThat(futureEvent.stalled()).isTrue();
        then(scanEntitlements).should(never()).upsert(any(), anyInt(), any(), any());
    }

    @Test
    void replay_nullifyCancelsScan_createsNoEntitlement() {
        var scanningPlayer = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        scanListMode(scanningPlayer, CardGrade.I, List.of(eventId)),
                        nullifyTargets(UUID.randomUUID(), List.of(scanningPlayer))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(futureEvents).should(never()).findById(eventId);
        then(scanEntitlements).should(never()).upsert(any(), anyInt(), any(), any());
    }

    @Test
    void replay_activeEntitlement_publishesRevealEvenOnARoundWithNoActions() {
        var player = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(a, 60), outcome(b, 40));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(scanEntitlements.findByGameAndEra(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new ScanEntitlement(player, eventId)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(List.of());

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var revealed = (ProbabilityStateRevealed) captor.getValue().payload();
        assertThat(revealed.gameId()).isEqualTo(GAME_ID);
        assertThat(revealed.eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(revealed.roundNumber()).isEqualTo(ROUND_NUMBER);
        assertThat(revealed.playerId()).isEqualTo(player);
        assertThat(revealed.eventId()).isEqualTo(eventId);
        assertThat(revealed.outcomes())
                .extracting(
                        ProbabilityStateRevealed.OutcomeState::outcomeId,
                        ProbabilityStateRevealed.OutcomeState::probability)
                .containsExactlyInAnyOrder(tuple(a, 60), tuple(b, 40));
    }

    @Test
    void replay_entitlementForAlreadyStalledEvent_isNotRevealed() {
        var player = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var futureEvent = drafted(eventId, outcome(UUID.randomUUID(), 100));
        futureEvent.markStalled();
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        given(scanEntitlements.findByGameAndEra(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new ScanEntitlement(player, eventId)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(List.of());

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(publisher).should(never()).publish(any());
    }

    @Test
    void replay_twoActiveEntitlements_eachRevealOnlyItsOwnPlayerAndEvent() {
        var playerA = UUID.randomUUID();
        var playerB = UUID.randomUUID();
        var eventA = UUID.randomUUID();
        var eventB = UUID.randomUUID();
        given(futureEvents.findById(eventA)).willReturn(drafted(eventA, outcome(UUID.randomUUID(), 100)));
        given(futureEvents.findById(eventB)).willReturn(drafted(eventB, outcome(UUID.randomUUID(), 100)));
        given(scanEntitlements.findByGameAndEra(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new ScanEntitlement(playerA, eventA), new ScanEntitlement(playerB, eventB)));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER)).willReturn(List.of());

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var revealed = captor.getAllValues().stream()
                .map(e -> (ProbabilityStateRevealed) e.payload())
                .toList();
        assertThat(revealed)
                .extracting(ProbabilityStateRevealed::playerId, ProbabilityStateRevealed::eventId)
                .containsExactlyInAnyOrder(tuple(playerA, eventA), tuple(playerB, eventB));
    }

    @Test
    void replay_pushTargetsUnknownEvent_skipsItAndContinuesTheRound() {
        var knownEventId = UUID.randomUUID();
        var unknownEventId = UUID.randomUUID();
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        var c = UUID.randomUUID();
        var futureEvent = drafted(knownEventId, outcome(a, 50), outcome(b, 30), outcome(c, 20));
        given(futureEvents.findById(knownEventId)).willReturn(futureEvent);
        given(futureEvents.findById(unknownEventId)).willThrow(new FutureEventNotFoundException(unknownEventId));
        given(rules.pushShift(CardGrade.II)).willReturn(20);
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(
                        cardPlayed("PUSH", unknownEventId, null, UUID.randomUUID()),
                        cardPlayed("PUSH", knownEventId, null, a)));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        // The unresolvable target is skipped, not fatal to the round — the other PUSH still applies.
        assertThat(probabilityOf(futureEvent, a)).isEqualTo(70);
    }

    @Test
    void replay_scanTargetsUnknownEvent_skipsItAndStillCreatesEntitlementForKnownTarget() {
        var player = UUID.randomUUID();
        var knownEventId = UUID.randomUUID();
        var unknownEventId = UUID.randomUUID();
        given(futureEvents.findById(knownEventId)).willReturn(drafted(knownEventId, outcome(UUID.randomUUID(), 100)));
        given(futureEvents.findById(unknownEventId)).willThrow(new FutureEventNotFoundException(unknownEventId));
        given(buffer.findByRound(GAME_ID, ERA_NUMBER, ROUND_NUMBER))
                .willReturn(List.of(scanListMode(player, CardGrade.II, List.of(knownEventId, unknownEventId))));

        handler.replay(GAME_ID, ERA_NUMBER, ROUND_NUMBER);

        then(scanEntitlements).should().upsert(GAME_ID, ERA_NUMBER, player, knownEventId);
        then(scanEntitlements).should(never()).upsert(GAME_ID, ERA_NUMBER, player, unknownEventId);
    }

    private static <T> List<List<T>> permutations(List<T> items) {
        if (items.isEmpty()) {
            return List.of(List.of());
        }
        var result = new ArrayList<List<T>>();
        for (int i = 0; i < items.size(); i++) {
            var rest = new ArrayList<>(items);
            var head = rest.remove(i);
            for (var tail : permutations(rest)) {
                var permutation = new ArrayList<T>();
                permutation.add(head);
                permutation.addAll(tail);
                result.add(permutation);
            }
        }
        return result;
    }

    private List<AnnihilationResolved> annihilationResolutions() {
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeast(0)).publish(captor.capture());
        return captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .filter(AnnihilationResolved.class::isInstance)
                .map(AnnihilationResolved.class::cast)
                .toList();
    }

    private List<SpecialRejectedEvent> specialRejections() {
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeast(0)).publish(captor.capture());
        return captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .filter(SpecialRejectedEvent.class::isInstance)
                .map(SpecialRejectedEvent.class::cast)
                .toList();
    }

    private static FutureEvent drafted(UUID id, Outcome... outcomes) {
        return FutureEvent.replay(id, List.of(new FutureEventDrafted(id, List.of(outcomes))));
    }

    private static Outcome outcome(UUID outcomeId, int probability) {
        return new Outcome(outcomeId, "outcome", probability);
    }

    private static int probabilityOf(FutureEvent futureEvent, UUID outcomeId) {
        return futureEvent.outcomes().stream()
                .filter(o -> o.outcomeId().equals(outcomeId))
                .findFirst()
                .orElseThrow()
                .probability();
    }

    private static ProbabilityBand bandOf(AdjustedBandsPublished.EventState eventState, UUID outcomeId) {
        return eventState.outcomes().stream()
                .filter(o -> o.outcomeId().equals(outcomeId))
                .findFirst()
                .orElseThrow()
                .band();
    }

    private static BufferedAction cardPlayed(
            String cardType, UUID targetEventId, UUID sourceOutcomeId, UUID targetOutcomeId) {
        return cardPlayedBy(UUID.randomUUID(), cardType, targetEventId, sourceOutcomeId, targetOutcomeId);
    }

    /**
     * A buffered {@code DECOY} in its post-action-event-6 shape: no target of any kind, only the
     * disguise category the round summary shows — which this service never consults, so it is not
     * stored on the buffered action.
     */
    private static BufferedAction targetlessDecoy() {
        return new BufferedAction(
                ActionKind.CARD_PLAYED,
                "DECOY",
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                null,
                null,
                null,
                null,
                null,
                null,
                CardGrade.II,
                UUID.randomUUID());
    }

    private static BufferedAction cardPlayedBy(
            UUID playerId, String cardType, UUID targetEventId, UUID sourceOutcomeId, UUID targetOutcomeId) {
        return cardPlayedByGraded(playerId, cardType, CardGrade.II, targetEventId, sourceOutcomeId, targetOutcomeId);
    }

    private static BufferedAction cardPlayedByGraded(
            UUID playerId,
            String cardType,
            CardGrade grade,
            UUID targetEventId,
            UUID sourceOutcomeId,
            UUID targetOutcomeId) {
        return new BufferedAction(
                ActionKind.CARD_PLAYED,
                cardType,
                null,
                playerId,
                UUID.randomUUID(),
                targetEventId,
                null,
                sourceOutcomeId,
                targetOutcomeId,
                null,
                null,
                grade,
                UUID.randomUUID());
    }

    private static BufferedAction playerTargetedCard(
            UUID playerId, String cardType, CardGrade grade, UUID targetPlayerId, UUID targetOutcomeId) {
        return new BufferedAction(
                ActionKind.CARD_PLAYED,
                cardType,
                null,
                playerId,
                UUID.randomUUID(),
                null,
                null,
                null,
                targetOutcomeId,
                targetPlayerId,
                null,
                grade,
                UUID.randomUUID());
    }

    private static BufferedAction playerTargetedCard(
            UUID playerId, String cardType, UUID targetPlayerId, UUID targetOutcomeId) {
        return playerTargetedCard(playerId, cardType, CardGrade.II, targetPlayerId, targetOutcomeId);
    }

    private static BufferedAction nullifyTargets(UUID playerId, List<UUID> targets) {
        return new BufferedAction(
                ActionKind.CARD_PLAYED,
                "NULLIFY",
                null,
                playerId,
                UUID.randomUUID(),
                null,
                null,
                null,
                null,
                null,
                targets,
                targets.size() == 1 ? CardGrade.I : CardGrade.II,
                UUID.randomUUID());
    }

    private static BufferedAction specialAction(String specialAction, UUID targetEventId, UUID targetOutcomeId) {
        return specialActionBy(UUID.randomUUID(), specialAction, targetEventId, targetOutcomeId);
    }

    private static BufferedAction forecast(
            UUID player, ForesightMode mode, UUID event, UUID outcome, Reservation reservation) {
        return new BufferedAction(
                ActionKind.SPECIAL_ACTION_PLAYED,
                null,
                "FORESIGHT",
                player,
                null,
                event,
                null,
                null,
                outcome,
                null,
                null,
                null,
                UUID.randomUUID(),
                mode,
                reservation);
    }

    private static BufferedAction specialActionBy(
            UUID playerId, String specialAction, UUID targetEventId, UUID targetOutcomeId) {
        return new BufferedAction(
                ActionKind.SPECIAL_ACTION_PLAYED,
                null,
                specialAction,
                playerId,
                null,
                targetEventId,
                null,
                null,
                targetOutcomeId,
                null,
                null,
                null,
                UUID.randomUUID());
    }

    private static BufferedAction corrupt(UUID corruptingPlayerId, UUID targetPlayerId) {
        return new BufferedAction(
                ActionKind.SPECIAL_ACTION_PLAYED,
                null,
                "CORRUPT",
                corruptingPlayerId,
                null,
                null,
                null,
                null,
                null,
                targetPlayerId,
                null,
                null,
                UUID.randomUUID());
    }

    private static BufferedAction mimic(UUID playerId, UUID targetEventId, UUID targetOutcomeId) {
        return new BufferedAction(
                ActionKind.SPECIAL_ACTION_PLAYED,
                null,
                "MIMIC",
                playerId,
                null,
                targetEventId,
                null,
                null,
                targetOutcomeId,
                null,
                null,
                null,
                UUID.randomUUID());
    }

    private static BufferedAction rally(UUID playerId, UUID targetEventId, UUID targetOutcomeId) {
        return specialActionBy(playerId, "RALLY", targetEventId, targetOutcomeId);
    }

    /** The configured AMPLIFY multipliers from application-test.yml. */
    private static double amplifyMultiplierOf(CardGrade grade) {
        return switch (grade) {
            case I -> 1.5;
            case II -> 2.0;
            case III -> 3.0;
        };
    }

    private static BufferedAction momentum(UUID playerId, UUID targetEventId, UUID targetOutcomeId) {
        return specialActionBy(playerId, "MOMENTUM", targetEventId, targetOutcomeId);
    }

    private static BufferedAction scanListMode(UUID playerId, CardGrade grade, List<UUID> targetEventIds) {
        return new BufferedAction(
                ActionKind.CARD_PLAYED,
                "SCAN",
                null,
                playerId,
                UUID.randomUUID(),
                null,
                targetEventIds,
                null,
                null,
                null,
                null,
                grade,
                UUID.randomUUID());
    }

    /** Grade I names only the declarer; grade II names them first or second. */
    enum NullifyTargetPosition {
        GRADE_I_ONLY,
        GRADE_II_FIRST,
        GRADE_II_SECOND;

        List<UUID> targets(UUID declarer) {
            return switch (this) {
                case GRADE_I_ONLY -> List.of(declarer);
                case GRADE_II_FIRST -> List.of(declarer, UUID.randomUUID());
                case GRADE_II_SECOND -> List.of(UUID.randomUUID(), declarer);
            };
        }
    }
}
