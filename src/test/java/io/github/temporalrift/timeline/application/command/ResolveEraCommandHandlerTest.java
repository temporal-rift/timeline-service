package io.github.temporalrift.timeline.application.command;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.random.RandomGenerator;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.github.temporalrift.timeline.application.port.in.OpenParadoxResolutionPhaseUseCase;
import io.github.temporalrift.timeline.application.port.in.SettleCascadeCarryForwardUseCase;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.event.ChainLinkThreaded;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.OutcomeApplied;
import io.github.temporalrift.timeline.domain.event.ParadoxDetected;
import io.github.temporalrift.timeline.domain.event.ProbabilityStateCalculated;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.WeaverChainStarted;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.futureevent.ParadoxType;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.IndexedEventId;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ParadoxDetectionRulesPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.StubExecutionEntropy;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainSagaRepository;
import io.github.temporalrift.timeline.domain.saga.ParadoxResolutionPhase.PendingParadox;
import io.github.temporalrift.timeline.domain.saga.WeaverChainSagaState;
import io.github.temporalrift.timeline.domain.saga.WeaverChainSagaStatus;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverChain;

@ExtendWith(MockitoExtension.class)
class ResolveEraCommandHandlerTest {

    private static final UUID GAME_ID = UUID.randomUUID();
    private static final int ERA_NUMBER = 1;

    @Mock
    FutureEventEraIndexPort eraIndex;

    @Mock
    RoundHandoffPort handoffs;

    @Mock
    FutureEventRepository futureEvents;

    @Mock
    SettleCascadeCarryForwardUseCase settleCascades;

    @Mock
    TimelineEventPublisher publisher;

    @Mock
    OpenParadoxResolutionPhaseUseCase openParadoxResolutionPhase;

    @Mock
    WeaverChainSagaRepository chainSagas;

    @Mock
    WeaverChainRepository chains;

    @Mock
    WeaverChainSagaUseCase weaverChainSaga;

    @Mock
    RandomGenerator random;

    private final Clock clock = Clock.fixed(Instant.parse("2026-07-31T00:00:00Z"), ZoneOffset.UTC);

    private ResolveEraCommandHandler handler;

    @BeforeEach
    void setUp() {
        handler = new ResolveEraCommandHandler(
                eraIndex,
                handoffs,
                futureEvents,
                settleCascades,
                publisher,
                openParadoxResolutionPhase,
                chainSagas,
                chains,
                weaverChainSaga,
                new ParadoxDetectionRulesPort() {
                    @Override
                    public boolean fateContradiction() {
                        return true;
                    }

                    @Override
                    public boolean chainConflict() {
                        return true;
                    }
                },
                clock,
                StubExecutionEntropy.using(random));
        given(chainSagas.findOpenByGame(any())).willReturn(List.of());
    }

    @Test
    void resolve_threeUnresolvedEvents_publishesEraResolutionCompletedAfterAllOutcomeAppliedInRevealOrder() {
        var eventId0 = UUID.randomUUID();
        var eventId1 = UUID.randomUUID();
        var eventId2 = UUID.randomUUID();
        var outcomeId0 = UUID.randomUUID();
        var outcomeId1 = UUID.randomUUID();
        var outcomeId2 = UUID.randomUUID();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(
                        new IndexedEventId(eventId0, 0),
                        new IndexedEventId(eventId1, 1),
                        new IndexedEventId(eventId2, 2)));
        given(futureEvents.findById(eventId0)).willReturn(draftedFutureEvent(eventId0, outcomeId0));
        given(futureEvents.findById(eventId1)).willReturn(draftedFutureEvent(eventId1, outcomeId1));
        given(futureEvents.findById(eventId2)).willReturn(draftedFutureEvent(eventId2, outcomeId2));

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(5)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();

        assertThat(payloads.get(0)).isInstanceOf(ProbabilityStateCalculated.class);
        assertThat(payloads.subList(1, 4))
                .allSatisfy(payload -> assertThat(payload).isInstanceOf(OutcomeApplied.class));

        var eraResolutionCompleted = (EraResolutionCompleted) payloads.get(4);
        assertThat(eraResolutionCompleted.gameId()).isEqualTo(GAME_ID);
        assertThat(eraResolutionCompleted.eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(eraResolutionCompleted.terminalResolutions())
                .containsExactly(
                        new TerminalResolution(
                                eventId0, 0, TerminalResolution.TerminalState.OUTCOME_APPLIED, outcomeId0),
                        new TerminalResolution(
                                eventId1, 1, TerminalResolution.TerminalState.OUTCOME_APPLIED, outcomeId1),
                        new TerminalResolution(
                                eventId2, 2, TerminalResolution.TerminalState.OUTCOME_APPLIED, outcomeId2));
    }

    @Test
    void resolve_stalledEvent_settlesArmedCascadesAgainstItsStalledTerminal() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(stalledFutureEvent(eventId, outcomeId));

        handler.resolve(GAME_ID, ERA_NUMBER);

        then(settleCascades)
                .should()
                .settle(
                        GAME_ID,
                        ERA_NUMBER,
                        List.of(new TerminalResolution(eventId, 0, TerminalResolution.TerminalState.STALLED, null)));
    }

    @Test
    void resolve_paradoxedEvent_leavesItsArmedCascadesForThePhaseClose() {
        var eventId = UUID.randomUUID();
        var annihilatedHighest = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(annihilatedHighest, "highest", 100, false, true),
                                new Outcome(UUID.randomUUID(), "second", 0)))));

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        givenOpenEchoesBackItsPendingParadoxes();

        handler.resolve(GAME_ID, ERA_NUMBER);

        then(settleCascades).should().settle(GAME_ID, ERA_NUMBER, List.of());
    }

    @Test
    void resolve_allEventsAlreadyResolved_publishesNothing() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(resolvedFutureEvent(eventId, outcomeId));

        handler.resolve(GAME_ID, ERA_NUMBER);

        then(publisher).should(never()).publish(any());
    }

    @Test
    void resolve_stalledEvent_excludedFromOutcomeAppliedAndReportedAsStalled() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var futureEvent = stalledFutureEvent(eventId, outcomeId);

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var eraResolutionCompleted = (EraResolutionCompleted) captor.getValue().payload();
        assertThat(eraResolutionCompleted.terminalResolutions())
                .containsExactly(new TerminalResolution(eventId, 0, TerminalResolution.TerminalState.STALLED, null));
        then(eraIndex).should().add(eventId, GAME_ID, ERA_NUMBER + 1, 0);
        then(weaverChainSaga).should().expireWinnerlessPendingLink(GAME_ID, ERA_NUMBER, eventId);
    }

    @Test
    void resolve_stalledEvent_clearsStalledStateSoTheCarriedEventResolvesNormallyNextEra() {
        // Regression: without clearing, the same FutureEvent would still report stalled() == true when
        // resolve() runs again for eraNumber + 1, carrying it forward forever instead of resolving it.
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var futureEvent = stalledFutureEvent(eventId, outcomeId);

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);

        handler.resolve(GAME_ID, ERA_NUMBER);

        assertThat(futureEvent.stalled()).isFalse();
    }

    @Test
    void resolve_carriedEventNoLongerStalled_resolvesNormallyInTheNextEra() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var nextEraNumber = ERA_NUMBER + 1;
        var futureEvent = draftedFutureEvent(eventId, outcomeId);

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, nextEraNumber))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);

        handler.resolve(GAME_ID, nextEraNumber);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        var terminalResolution = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .filter(EraResolutionCompleted.class::isInstance)
                .map(EraResolutionCompleted.class::cast)
                .findFirst()
                .orElseThrow()
                .terminalResolutions()
                .getFirst();
        assertThat(terminalResolution.terminalState()).isEqualTo(TerminalResolution.TerminalState.OUTCOME_APPLIED);
        assertThat(terminalResolution.winningOutcomeId()).isEqualTo(outcomeId);
    }

    @Test
    void resolve_mixOfStalledAndResolved_bothReportedInRevealOrder() {
        var stalledEventId = UUID.randomUUID();
        var resolvedEventId = UUID.randomUUID();
        var resolvedOutcomeId = UUID.randomUUID();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(stalledEventId, 0), new IndexedEventId(resolvedEventId, 1)));
        given(futureEvents.findById(stalledEventId)).willReturn(stalledFutureEvent(stalledEventId, UUID.randomUUID()));
        given(futureEvents.findById(resolvedEventId))
                .willReturn(draftedFutureEvent(resolvedEventId, resolvedOutcomeId));

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        var eraResolutionCompleted = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .filter(EraResolutionCompleted.class::isInstance)
                .map(EraResolutionCompleted.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(eraResolutionCompleted.terminalResolutions())
                .containsExactly(
                        new TerminalResolution(stalledEventId, 0, TerminalResolution.TerminalState.STALLED, null),
                        new TerminalResolution(
                                resolvedEventId,
                                1,
                                TerminalResolution.TerminalState.OUTCOME_APPLIED,
                                resolvedOutcomeId));
    }

    @Test
    void resolve_stalledEventAlreadyCarriedForward_doesNotRepublish() {
        var eventId = UUID.randomUUID();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER + 1))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));

        handler.resolve(GAME_ID, ERA_NUMBER);

        // Already known to be carried forward — resolving it again would be wasted work.
        then(futureEvents).should(never()).findById(eventId);
        then(publisher).should(never()).publish(any());
        then(eraIndex).should(never()).add(any(), any(), ArgumentMatchers.eq(ERA_NUMBER + 1), anyInt());
        then(weaverChainSaga).should(never()).expireWinnerlessPendingLink(any(), anyInt(), any());
    }

    @Test
    void resolve_calledTwiceForSameEra_secondCallDoesNotResolveTheCarriedEvent() {
        // Regression: addStalled clears stalled() as part of carrying the event forward, so by the second
        // call futureEvent.stalled() is already false. Without an alreadyCarriedForward guard ahead of the
        // resolved()/stalled() checks, the second call would fall through to the else branch and resolve
        // the event in eraNumber — cancelling the one-era delay and double-reporting it.
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var futureEvent = stalledFutureEvent(eventId, outcomeId);
        var carriedForwardIndex = new ArrayList<IndexedEventId>();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER + 1))
                .willAnswer(inv -> List.copyOf(carriedForwardIndex));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        willAnswer(inv -> {
                    carriedForwardIndex.add(new IndexedEventId(eventId, 0));
                    return null;
                })
                .given(eraIndex)
                .add(eventId, GAME_ID, ERA_NUMBER + 1, 0);

        handler.resolve(GAME_ID, ERA_NUMBER);
        handler.resolve(GAME_ID, ERA_NUMBER);

        assertThat(futureEvent.resolved()).isFalse();
        then(publisher).should(times(1)).publish(any());
        then(weaverChainSaga).should(times(1)).expireWinnerlessPendingLink(GAME_ID, ERA_NUMBER, eventId);
    }

    @Test
    void resolve_sealedAndAnnihilatedOutcomes_reportedInProbabilityStateCalculated() {
        var eventId = UUID.randomUUID();
        var sealedOutcomeId = UUID.randomUUID();
        var annihilatedOutcomeId = UUID.randomUUID();
        var plainOutcomeId = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(sealedOutcomeId, "sealed", 20),
                                new Outcome(annihilatedOutcomeId, "annihilated", 30),
                                new Outcome(plainOutcomeId, "plain", 50)))));
        futureEvent.sealOutcome(sealedOutcomeId);
        futureEvent.annihilateOutcome(annihilatedOutcomeId, 0, 90);

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        var probabilityStateCalculated = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .filter(ProbabilityStateCalculated.class::isInstance)
                .map(ProbabilityStateCalculated.class::cast)
                .findFirst()
                .orElseThrow();
        var outcomeStates = probabilityStateCalculated.eventStates().getFirst().outcomes();
        assertThat(outcomeStates)
                .filteredOn(o -> o.outcomeId().equals(sealedOutcomeId))
                .singleElement()
                .satisfies(o -> {
                    assertThat(o.isSealed()).isTrue();
                    assertThat(o.isAnnihilated()).isFalse();
                });
        assertThat(outcomeStates)
                .filteredOn(o -> o.outcomeId().equals(annihilatedOutcomeId))
                .singleElement()
                .satisfies(o -> {
                    assertThat(o.isAnnihilated()).isTrue();
                    assertThat(o.isSealed()).isFalse();
                });
        assertThat(outcomeStates)
                .filteredOn(o -> o.outcomeId().equals(plainOutcomeId))
                .singleElement()
                .satisfies(o -> {
                    assertThat(o.isSealed()).isFalse();
                    assertThat(o.isAnnihilated()).isFalse();
                });
    }

    @Test
    void resolve_annihilatedLeaderWithEligibleWeightLeft_drawsAmongEligibleWithoutParadox() {
        var eventId = UUID.randomUUID();
        var annihilatedHighest = UUID.randomUUID();
        var eligibleSecond = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(annihilatedHighest, "highest", 60, false, true),
                                new Outcome(eligibleSecond, "second", 40)))));

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(payloads).noneMatch(ParadoxDetected.class::isInstance);
        assertThat(futureEvent.resolution())
                .hasValueSatisfying(r -> assertThat(r.winningOutcomeId()).isEqualTo(eligibleSecond));
    }

    @Test
    void resolve_annihilationLeavingNoEligibleWeight_publishesParadoxInsteadOfResolving() {
        var eventId = UUID.randomUUID();
        var annihilatedHighest = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(annihilatedHighest, "highest", 100, false, true),
                                new Outcome(UUID.randomUUID(), "second", 0)))));

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        givenOpenEchoesBackItsPendingParadoxes();

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(payloads).noneMatch(OutcomeApplied.class::isInstance);
        var paradoxDetected = payloads.stream()
                .filter(ParadoxDetected.class::isInstance)
                .map(ParadoxDetected.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(paradoxDetected.paradoxes()).singleElement().satisfies(paradox -> {
            assertThat(paradox.type()).isEqualTo(ParadoxType.IMPOSSIBLE_ERASURE);
            assertThat(paradox.affectedOutcomeIds()).containsExactly(annihilatedHighest);
        });
    }

    @Test
    void resolve_oneParadoxedAndTwoNormalEvents_defersEraResolutionCompletedAndOpensAResolutionPhase() {
        var paradoxedEventId = UUID.randomUUID();
        var annihilatedOutcomeId = UUID.randomUUID();
        var paradoxedEvent = FutureEvent.replay(
                paradoxedEventId,
                List.of(new FutureEventDrafted(
                        paradoxedEventId,
                        List.of(
                                new Outcome(annihilatedOutcomeId, "annihilated", 100, false, true),
                                new Outcome(UUID.randomUUID(), "second", 0)))));

        var eventId1 = UUID.randomUUID();
        var eventId2 = UUID.randomUUID();
        var outcomeId1 = UUID.randomUUID();
        var outcomeId2 = UUID.randomUUID();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(
                        new IndexedEventId(paradoxedEventId, 0),
                        new IndexedEventId(eventId1, 1),
                        new IndexedEventId(eventId2, 2)));
        given(futureEvents.findById(paradoxedEventId)).willReturn(paradoxedEvent);
        given(futureEvents.findById(eventId1)).willReturn(draftedFutureEvent(eventId1, outcomeId1));
        given(futureEvents.findById(eventId2)).willReturn(draftedFutureEvent(eventId2, outcomeId2));
        givenOpenEchoesBackItsPendingParadoxes();

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();

        var paradoxDetected = payloads.stream()
                .filter(ParadoxDetected.class::isInstance)
                .map(ParadoxDetected.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(paradoxDetected.gameId()).isEqualTo(GAME_ID);
        assertThat(paradoxDetected.eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(paradoxDetected.paradoxes()).hasSize(1);
        var paradox = paradoxDetected.paradoxes().getFirst();
        assertThat(paradox.type()).isEqualTo(ParadoxType.IMPOSSIBLE_ERASURE);
        assertThat(paradox.affectedEventId()).isEqualTo(paradoxedEventId);
        assertThat(paradox.affectedOutcomeIds()).containsExactly(annihilatedOutcomeId);

        var outcomeAppliedEventIds = payloads.stream()
                .filter(OutcomeApplied.class::isInstance)
                .map(OutcomeApplied.class::cast)
                .map(OutcomeApplied::eventId)
                .toList();
        assertThat(outcomeAppliedEventIds).containsExactly(eventId1, eventId2);

        // The barrier is not published directly anymore — a resolution phase is opened instead, carrying
        // the terminal resolutions already produced this cycle plus the pending paradox with its revealIndex.
        assertThat(payloads).noneMatch(EraResolutionCompleted.class::isInstance);
        var expectedTerminalResolutions = List.of(
                new TerminalResolution(eventId1, 1, TerminalResolution.TerminalState.OUTCOME_APPLIED, outcomeId1),
                new TerminalResolution(eventId2, 2, TerminalResolution.TerminalState.OUTCOME_APPLIED, outcomeId2));
        then(openParadoxResolutionPhase)
                .should()
                .open(
                        GAME_ID,
                        ERA_NUMBER,
                        List.of(new PendingParadox(
                                paradox.paradoxId(),
                                paradox.type(),
                                paradox.affectedOutcomeIds(),
                                paradoxedEventId,
                                0)),
                        expectedTerminalResolutions);
    }

    @Test
    void resolve_noParadoxes_publishesNoParadoxDetected() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(draftedFutureEvent(eventId, outcomeId));

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        assertThat(captor.getAllValues().stream().map(TimelineEventEnvelope::payload))
                .noneMatch(ParadoxDetected.class::isInstance);
    }

    @Test
    void resolve_paradoxedEvent_staysUnresolvedSoASubsequentCallReEvaluatesIt() {
        var eventId = UUID.randomUUID();
        var annihilatedOutcomeId = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(annihilatedOutcomeId, "annihilated", 100, false, true),
                                new Outcome(UUID.randomUUID(), "second", 0)))));

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        givenOpenEchoesBackItsPendingParadoxes();

        handler.resolve(GAME_ID, ERA_NUMBER);

        assertThat(futureEvent.resolved()).isFalse();
        assertThat(futureEvent.stalled()).isFalse();

        // A second call for the same era re-detects the still-unresolved paradox instead of skipping the event.
        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        assertThat(captor.getAllValues().stream().map(TimelineEventEnvelope::payload))
                .allMatch(ParadoxDetected.class::isInstance);
        // Each call still asks to open a resolution phase — ResolveEraCommandHandler doesn't itself guard
        // against a duplicate open; ParadoxResolutionSaga's own (gameId, eraNumber) idempotency does.
        then(openParadoxResolutionPhase).should(times(2)).open(eq(GAME_ID), eq(ERA_NUMBER), any(), any());
    }

    @Test
    void resolve_annihilatedPendingLink_publishesChainConflictParadox() {
        var eventId = UUID.randomUUID();
        var pendingOutcomeId = UUID.randomUUID();
        // Annihilating the pending outcome leaves eligible weight, so it trips only CHAIN_CONFLICT.
        var futureEvent = FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(pendingOutcomeId, "pending", 30),
                                new Outcome(UUID.randomUUID(), "second", 45),
                                new Outcome(UUID.randomUUID(), "third", 25)))));
        futureEvent.annihilateOutcome(pendingOutcomeId, 0, 90);

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        givenActiveChainWithPendingLink(eventId, pendingOutcomeId);
        givenOpenEchoesBackItsPendingParadoxes();

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        var paradoxDetected = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .filter(ParadoxDetected.class::isInstance)
                .map(ParadoxDetected.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(paradoxDetected.paradoxes()).singleElement().satisfies(paradox -> {
            assertThat(paradox.type()).isEqualTo(ParadoxType.CHAIN_CONFLICT);
            assertThat(paradox.affectedEventId()).isEqualTo(eventId);
            assertThat(paradox.affectedOutcomeIds()).containsExactly(pendingOutcomeId);
        });
    }

    @Test
    void resolve_pendingLinkNotAnnihilated_publishesNoParadox() {
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var futureEvent = draftedFutureEvent(eventId, outcomeId);

        given(eraIndex.findByGameIdAndEraNumber(GAME_ID, ERA_NUMBER))
                .willReturn(List.of(new IndexedEventId(eventId, 0)));
        given(futureEvents.findById(eventId)).willReturn(futureEvent);
        givenActiveChainWithPendingLink(eventId, outcomeId);

        handler.resolve(GAME_ID, ERA_NUMBER);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        assertThat(captor.getAllValues().stream().map(TimelineEventEnvelope::payload))
                .noneMatch(ParadoxDetected.class::isInstance);
    }

    private void givenActiveChainWithPendingLink(UUID eventId, UUID pendingOutcomeId) {
        var chainId = UUID.randomUUID();
        given(chainSagas.findOpenByGame(GAME_ID))
                .willReturn(List.of(new WeaverChainSagaState(
                        chainId, GAME_ID, UUID.randomUUID(), WeaverChainSagaStatus.OPEN, false, null, null, null)));
        given(chains.findById(chainId)).willReturn(chainWithPendingLink(chainId, eventId, pendingOutcomeId));
    }

    private static WeaverChain chainWithPendingLink(UUID chainId, UUID eventId, UUID outcomeId) {
        return WeaverChain.replay(
                chainId,
                List.of(
                        new WeaverChainStarted(chainId, UUID.randomUUID(), GAME_ID),
                        new ChainLinkThreaded(chainId, eventId, outcomeId, ERA_NUMBER)));
    }

    /**
     * Simulates a newly-created phase that keeps exactly the proposed pending paradoxes — the common case these
     * tests care about. {@link OpenParadoxResolutionPhaseUseCase#open} always returns the phase's authoritative
     * ids, so a test must stub it before any assertion that relies on {@code ParadoxDetected}'s
     * published paradoxIds.
     */
    private void givenOpenEchoesBackItsPendingParadoxes() {
        given(openParadoxResolutionPhase.open(any(), anyInt(), any(), any()))
                .willAnswer(invocation -> invocation.getArgument(2));
    }

    private static FutureEvent stalledFutureEvent(UUID eventId, UUID outcomeId) {
        var event = draftedFutureEvent(eventId, outcomeId);
        event.markStalled();
        return event;
    }

    private static FutureEvent draftedFutureEvent(UUID eventId, UUID outcomeId) {
        return FutureEvent.replay(
                eventId, List.of(new FutureEventDrafted(eventId, List.of(new Outcome(outcomeId, "d", 100)))));
    }

    private static FutureEvent resolvedFutureEvent(UUID eventId, UUID outcomeId) {
        var outcomes = List.of(new Outcome(outcomeId, "d", 100));
        return FutureEvent.replay(
                eventId,
                List.of(
                        new FutureEventDrafted(eventId, outcomes),
                        new OutcomeApplied(GAME_ID, ERA_NUMBER, eventId, outcomeId, outcomes, List.of())));
    }
}
