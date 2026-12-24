package io.github.temporalrift.timeline.application.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.random.RandomGenerator;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.github.temporalrift.timeline.application.port.in.SettleCascadeCarryForwardUseCase;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.event.ChainLinkThreaded;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.OutcomeApplied;
import io.github.temporalrift.timeline.domain.event.OutcomesCollided;
import io.github.temporalrift.timeline.domain.event.ParadoxCascaded;
import io.github.temporalrift.timeline.domain.event.ParadoxDetected;
import io.github.temporalrift.timeline.domain.event.ParadoxResolutionPhaseStarted;
import io.github.temporalrift.timeline.domain.event.ParadoxResolved;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.WeaverChainStarted;
import io.github.temporalrift.timeline.domain.futureevent.CardGrade;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.futureevent.ParadoxType;
import io.github.temporalrift.timeline.domain.port.out.EraPlayersPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ParadoxDetectionRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ParadoxResolutionPhaseRepository.CreateResult;
import io.github.temporalrift.timeline.domain.port.out.ParadoxResolutionRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityRulesPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.StubExecutionEntropy;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainSagaRepository;
import io.github.temporalrift.timeline.domain.saga.ParadoxResolutionPhase;
import io.github.temporalrift.timeline.domain.saga.ParadoxResolutionPhase.PendingParadox;
import io.github.temporalrift.timeline.domain.saga.ParadoxResolutionPhase.Submission;
import io.github.temporalrift.timeline.domain.saga.ParadoxResolutionPhaseStatus;
import io.github.temporalrift.timeline.domain.saga.WeaverChainSagaState;
import io.github.temporalrift.timeline.domain.saga.WeaverChainSagaStatus;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverChain;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

@ExtendWith(MockitoExtension.class)
class ParadoxResolutionSagaImplTest {

    private static final UUID GAME_ID = UUID.randomUUID();
    private static final int ERA_NUMBER = 1;
    private static final int TIMER_SECONDS = 60;

    @Mock
    ParadoxResolutionPhaseStateManager stateManager;

    @Mock
    FutureEventRepository futureEvents;

    @Mock
    FutureEventEraIndexPort eraIndex;

    @Mock
    RoundHandoffPort handoffs;

    @Mock
    EraPlayersPort eraPlayers;

    @Mock
    TimelineEventPublisher publisher;

    @Mock
    ParadoxResolutionRulesPort rules;

    @Mock
    ProbabilityRulesPort probabilityRules;

    @Mock
    WeaverChainSagaRepository chainSagas;

    @Mock
    WeaverChainRepository chains;

    @Mock
    WeaverChainSagaUseCase weaverChainSaga;

    @Mock
    SettleCascadeCarryForwardUseCase settleCascades;

    @Mock
    RandomGenerator random;

    private final Clock clock = Clock.fixed(Instant.parse("2026-08-09T00:00:00Z"), ZoneOffset.UTC);

    private ParadoxResolutionSagaImpl saga;

    @BeforeEach
    void setUp() {
        saga = sagaWithContest(true);
        lenient().when(chainSagas.findOpenByGame(any())).thenReturn(List.of());
    }

    private ParadoxResolutionSagaImpl sagaWithContest(boolean detonateContestsStabilize) {
        return new ParadoxResolutionSagaImpl(
                stateManager,
                futureEvents,
                eraIndex,
                handoffs,
                eraPlayers,
                publisher,
                rules,
                probabilityRules,
                chainSagas,
                chains,
                weaverChainSaga,
                settleCascades,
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
                () -> detonateContestsStabilize,
                clock,
                StubExecutionEntropy.using(random));
    }

    @Test
    void openPhase_newEra_persistsAndPublishesPhaseStarted() {
        given(rules.paradoxResolutionTimerSeconds()).willReturn(TIMER_SECONDS);
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var pending = List.of(new PendingParadox(
                paradoxId, ParadoxType.IMPOSSIBLE_ERASURE, List.of(UUID.randomUUID()), affectedEventId, 0));
        var playerIds = List.of(UUID.randomUUID(), UUID.randomUUID());
        given(eraPlayers.find(GAME_ID, ERA_NUMBER)).willReturn(Optional.of(playerIds));
        given(stateManager.createIfAbsent(any()))
                .willAnswer(invocation -> new CreateResult(invocation.getArgument(0), true));

        var result = saga.openPhase(GAME_ID, ERA_NUMBER, pending, List.of());

        assertThat(result.created()).isTrue();
        assertThat(result.phase().gameId()).isEqualTo(GAME_ID);
        assertThat(result.phase().eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(result.phase().pendingParadoxes()).isEqualTo(pending);
        assertThat(result.phase().rosterKnown()).isTrue();
        assertThat(result.phase().pendingPlayerIds()).isEqualTo(playerIds);
        assertThat(result.phase().submissions()).isEmpty();
        assertThat(result.phase().timerExpiresAt()).isEqualTo(clock.instant().plusSeconds(TIMER_SECONDS));

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should().publish(captor.capture());
        var payload = (ParadoxResolutionPhaseStarted) captor.getValue().payload();
        assertThat(payload.gameId()).isEqualTo(GAME_ID);
        assertThat(payload.eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(payload.paradoxIds()).containsExactly(paradoxId);
        assertThat(payload.affectedEventIds()).containsExactly(affectedEventId);
        assertThat(payload.timerSeconds()).isEqualTo(TIMER_SECONDS);
    }

    @Test
    void openPhase_alreadyOpenForEra_returnsExistingPhaseAndPublishesNothing() {
        given(rules.paradoxResolutionTimerSeconds()).willReturn(TIMER_SECONDS);
        var existingPending = List.of(new PendingParadox(
                UUID.randomUUID(), ParadoxType.IMPOSSIBLE_ERASURE, List.of(UUID.randomUUID()), UUID.randomUUID(), 0));
        var existingPhase = ParadoxResolutionPhase.withKnownRoster(
                UUID.randomUUID(),
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                existingPending,
                List.of(),
                List.of(),
                List.of(),
                clock.instant().plusSeconds(999));
        given(stateManager.createIfAbsent(any())).willReturn(new CreateResult(existingPhase, false));

        var proposedPending = List.of(new PendingParadox(
                UUID.randomUUID(), ParadoxType.IMPOSSIBLE_ERASURE, List.of(UUID.randomUUID()), UUID.randomUUID(), 0));
        var result = saga.openPhase(GAME_ID, ERA_NUMBER, proposedPending, List.of());

        assertThat(result.created()).isFalse();
        assertThat(result.phase()).isEqualTo(existingPhase);
        then(publisher).should(never()).publish(any());
    }

    @Test
    void openPhase_rosterNotPersistedYet_opensWithAnUnknownRosterRatherThanAnEmptyOne() {
        // Missing or parked era initialization must not read as "nobody left to submit".
        given(rules.paradoxResolutionTimerSeconds()).willReturn(TIMER_SECONDS);
        var pending = List.of(new PendingParadox(
                UUID.randomUUID(), ParadoxType.IMPOSSIBLE_ERASURE, List.of(UUID.randomUUID()), UUID.randomUUID(), 0));
        given(eraPlayers.find(GAME_ID, ERA_NUMBER)).willReturn(Optional.empty());
        given(stateManager.createIfAbsent(any()))
                .willAnswer(invocation -> new CreateResult(invocation.getArgument(0), true));

        var result = saga.openPhase(GAME_ID, ERA_NUMBER, pending, List.of());

        assertThat(result.phase().rosterKnown()).isFalse();
        assertThat(result.phase().pendingPlayerIds()).isEmpty();
        assertThat(result.phase().allPlayersSubmitted()).isFalse();
    }

    @Test
    void handlePlayerSubmitted_phaseRosterStillUnknown_doesNotClose() {
        var submission = new Submission(UUID.randomUUID(), "PUSH", CardGrade.II, UUID.randomUUID(), UUID.randomUUID());
        var unknownRosterPhase = ParadoxResolutionPhase.withUnknownRoster(
                UUID.randomUUID(),
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(unknownRosterPhase));

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(publisher).should(never()).publish(any());
        then(stateManager).should(never()).complete(any());
    }

    @Test
    void handleTimerExpiry_singlePendingParadoxUntouched_stillCascadesAndCarriesEventForward() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var futureEvent = impossibleErasureFutureEvent(affectedEventId, annihilatedId);
        var resolvedTerminalResolutions = List.of(new TerminalResolution(
                UUID.randomUUID(), 1, TerminalResolution.TerminalState.OUTCOME_APPLIED, UUID.randomUUID()));
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.IMPOSSIBLE_ERASURE, List.of(annihilatedId), affectedEventId, 0)),
                resolvedTerminalResolutions,
                List.of(),
                List.of(),
                clock.instant());

        given(stateManager.findBySagaIdWithLock(sagaId)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handleTimerExpiry(sagaId);

        then(stateManager).should().complete(phase);
        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);
        then(weaverChainSaga).should().expireWinnerlessPendingLink(GAME_ID, ERA_NUMBER, affectedEventId);
        then(weaverChainSaga).should(never()).breakChainOnCascadedParadox(any(), anyInt(), any(), any(), any());

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();

        var cascaded = (ParadoxCascaded) payloads.get(0);
        assertThat(cascaded.paradoxIds()).containsExactly(paradoxId);
        assertThat(cascaded.paradoxIds()).containsExactly(paradoxId);
        assertThat(cascaded.affectedEventId()).isEqualTo(affectedEventId);
        assertThat(cascaded.carryForwardProbabilityState()).isEqualTo(futureEvent.outcomes());

        var barrier = (EraResolutionCompleted) payloads.get(1);
        assertThat(barrier.terminalResolutions())
                .containsExactly(
                        new TerminalResolution(affectedEventId, 0, TerminalResolution.TerminalState.CASCADED, null),
                        resolvedTerminalResolutions.getFirst());
        then(settleCascades).should().settle(GAME_ID, ERA_NUMBER, barrier.terminalResolutions());
    }

    @Test
    void handleTimerExpiry_chainConflictPersists_cascadesInsteadOfResolvingAndBreaksChain() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var pendingOutcomeId = UUID.randomUUID();
        var futureEvent = cleanFutureEvent(affectedEventId, pendingOutcomeId, UUID.randomUUID());
        futureEvent.annihilateOutcome(pendingOutcomeId, 0, 90);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.CHAIN_CONFLICT, List.of(pendingOutcomeId), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(),
                clock.instant());

        given(stateManager.findBySagaIdWithLock(sagaId)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        givenActiveChainWithPendingLink(affectedEventId, pendingOutcomeId);

        saga.handleTimerExpiry(sagaId);

        then(stateManager).should().complete(phase);
        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);
        var chainOrder = inOrder(weaverChainSaga);
        chainOrder
                .verify(weaverChainSaga)
                .breakChainOnCascadedParadox(GAME_ID, ERA_NUMBER, affectedEventId, pendingOutcomeId, paradoxId);
        chainOrder.verify(weaverChainSaga).expireWinnerlessPendingLink(GAME_ID, ERA_NUMBER, affectedEventId);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();

        var cascaded = (ParadoxCascaded) payloads.get(0);
        assertThat(cascaded.paradoxIds()).containsExactly(paradoxId);
        assertThat(cascaded.paradoxIds()).containsExactly(paradoxId);
        assertThat(cascaded.affectedEventId()).isEqualTo(affectedEventId);

        var barrier = (EraResolutionCompleted) payloads.get(1);
        assertThat(barrier.terminalResolutions())
                .containsExactly(
                        new TerminalResolution(affectedEventId, 0, TerminalResolution.TerminalState.CASCADED, null));
        assertThat(payloads).noneMatch(OutcomeApplied.class::isInstance);
    }

    @Test
    void handleTimerExpiry_chainConflictStabilized_resolvesByDrawWithoutConfirmingOrBreaking() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var pendingOutcomeId = UUID.randomUUID();
        var futureEvent = cleanFutureEvent(affectedEventId, pendingOutcomeId, UUID.randomUUID());
        futureEvent.annihilateOutcome(pendingOutcomeId, 0, 90);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.CHAIN_CONFLICT, List.of(pendingOutcomeId), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(new Submission(UUID.randomUUID(), "STABILIZE", null, affectedEventId, null)),
                clock.instant());

        given(stateManager.findBySagaIdWithLock(sagaId)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        givenActiveChainWithPendingLink(affectedEventId, pendingOutcomeId);

        saga.handleTimerExpiry(sagaId);

        then(weaverChainSaga).should(never()).breakChainOnCascadedParadox(any(), anyInt(), any(), any(), any());
        then(weaverChainSaga).should(never()).expireWinnerlessPendingLink(any(), anyInt(), any());

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(payloads)
                .anyMatch(ParadoxResolved.class::isInstance)
                .anyMatch(OutcomeApplied.class::isInstance)
                .anyMatch(EraResolutionCompleted.class::isInstance);
        var applied = payloads.stream()
                .filter(OutcomeApplied.class::isInstance)
                .map(OutcomeApplied.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(applied.winningOutcomeId()).isNotEqualTo(pendingOutcomeId);
        then(weaverChainSaga)
                .should()
                .resolvePendingLink(
                        GAME_ID, ERA_NUMBER, affectedEventId, applied.winningOutcomeId(), Set.of(pendingOutcomeId));
    }

    @Test
    void handleTimerExpiry_multiplePendingParadoxesUntouched_cascadesEachOne() {
        var sagaId = UUID.randomUUID();
        var eventId0 = UUID.randomUUID();
        var eventId1 = UUID.randomUUID();
        var annihilatedId0 = UUID.randomUUID();
        var annihilatedId1 = UUID.randomUUID();
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(
                        new PendingParadox(
                                UUID.randomUUID(),
                                ParadoxType.IMPOSSIBLE_ERASURE,
                                List.of(annihilatedId0),
                                eventId0,
                                0),
                        new PendingParadox(
                                UUID.randomUUID(),
                                ParadoxType.IMPOSSIBLE_ERASURE,
                                List.of(annihilatedId1),
                                eventId1,
                                1)),
                List.of(),
                List.of(),
                List.of(),
                clock.instant());

        given(stateManager.findBySagaIdWithLock(sagaId)).willReturn(Optional.of(phase));
        given(futureEvents.findById(eventId0)).willReturn(impossibleErasureFutureEvent(eventId0, annihilatedId0));
        given(futureEvents.findById(eventId1)).willReturn(impossibleErasureFutureEvent(eventId1, annihilatedId1));

        saga.handleTimerExpiry(sagaId);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(payloads.subList(0, 2)).allSatisfy(p -> assertThat(p).isInstanceOf(ParadoxCascaded.class));
        var barrier = (EraResolutionCompleted) payloads.get(2);
        assertThat(barrier.terminalResolutions())
                .extracting(TerminalResolution::eventId)
                .containsExactly(eventId0, eventId1);
    }

    @Test
    void handleTimerExpiry_phaseAlreadyCompleted_doesNothing() {
        var sagaId = UUID.randomUUID();
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.COMPLETED,
                List.of(new PendingParadox(
                        UUID.randomUUID(),
                        ParadoxType.IMPOSSIBLE_ERASURE,
                        List.of(UUID.randomUUID()),
                        UUID.randomUUID(),
                        0)),
                List.of(),
                List.of(),
                List.of(),
                clock.instant());
        given(stateManager.findBySagaIdWithLock(sagaId)).willReturn(Optional.of(phase));

        saga.handleTimerExpiry(sagaId);

        then(publisher).should(never()).publish(any());
        then(stateManager).should(never()).complete(any());
        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
    }

    @Test
    void handleTimerExpiry_phaseNotFound_doesNothing() {
        var sagaId = UUID.randomUUID();
        given(stateManager.findBySagaIdWithLock(sagaId)).willReturn(Optional.empty());

        saga.handleTimerExpiry(sagaId);

        then(publisher).should(never()).publish(any());
    }

    @Test
    void handlePlayerSubmitted_notAllSubmittedYet_doesNotClose() {
        var submission = new Submission(UUID.randomUUID(), "PUSH", CardGrade.II, UUID.randomUUID(), UUID.randomUUID());
        var stillPendingPhase = ParadoxResolutionPhase.withKnownRoster(
                UUID.randomUUID(),
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(),
                List.of(),
                List.of(UUID.randomUUID()),
                List.of(submission),
                clock.instant());
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(stillPendingPhase));

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(publisher).should(never()).publish(any());
        then(stateManager).should(never()).complete(any());
    }

    @Test
    void handlePlayerSubmitted_phaseNotAcceptingSubmissions_doesNothing() {
        var submission = new Submission(UUID.randomUUID(), "PUSH", CardGrade.II, UUID.randomUUID(), UUID.randomUUID());
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.empty());

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(publisher).should(never()).publish(any());
        then(stateManager).should(never()).complete(any());
    }

    @Test
    void handlePlayerSubmitted_allSubmitted_appliedCardClearsParadox_publishesResolvedThenOutcomeApplied() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var playerId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 20, 40, 40, false);
        var submission = new Submission(playerId, "SUPPRESS", CardGrade.II, affectedEventId, outcomeIds.get(1));
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.DEAD_HEAT, outcomeIds.subList(1, 3), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(stateManager).should().complete(phase);
        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();

        var resolved = (ParadoxResolved) payloads.get(0);
        assertThat(resolved.paradoxId()).isEqualTo(paradoxId);
        assertThat(resolved.resolvedByPlayerIds()).containsExactly(playerId);

        assertThat(payloads.get(1)).isInstanceOf(OutcomeApplied.class);

        var barrier = (EraResolutionCompleted) payloads.get(2);
        assertThat(barrier.terminalResolutions())
                .extracting(TerminalResolution::terminalState)
                .containsExactly(TerminalResolution.TerminalState.OUTCOME_APPLIED);
        then(settleCascades).should().settle(GAME_ID, ERA_NUMBER, barrier.terminalResolutions());
    }

    @Test
    void handlePlayerSubmitted_lastPlayerPasses_closesEarlyWithoutApplyingOrCreditingThePass() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var shifterId = UUID.randomUUID();
        var passerId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 20, 40, 40, false);
        var suppress = new Submission(shifterId, "SUPPRESS", CardGrade.II, affectedEventId, outcomeIds.get(1));
        var pass = Submission.passBy(passerId);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.DEAD_HEAT, outcomeIds.subList(1, 3), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(suppress, pass),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, pass)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, pass);

        then(stateManager).should().complete(phase);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var resolved = (ParadoxResolved) captor.getAllValues().getFirst().payload();
        assertThat(resolved.resolvedByPlayerIds()).containsExactly(shifterId);
    }

    @Test
    void handlePlayerSubmitted_everyPlayerPasses_closesEarlyAndCascadesExactlyAsTheTimerWould() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var futureEvent = impossibleErasureFutureEvent(affectedEventId, annihilatedId);
        var pass = Submission.passBy(UUID.randomUUID());
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.IMPOSSIBLE_ERASURE, List.of(annihilatedId), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(pass),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, pass)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, pass);

        then(stateManager).should().complete(phase);
        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var cascaded = (ParadoxCascaded) captor.getAllValues().getFirst().payload();
        assertThat(cascaded.paradoxIds()).containsExactly(paradoxId);
        assertThat(cascaded.detonatedByPlayerIds()).isEmpty();
        assertThat(captor.getAllValues().get(1).payload()).isInstanceOf(EraResolutionCompleted.class);
    }

    @Test
    void handlePlayerSubmitted_shiftsAroundAnErasedOutcome_neverMoveItsWeight() {
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var pushingPlayer = UUID.randomUUID();
        var suppressingPlayer = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 0, 50, 50, true);
        var push = new Submission(pushingPlayer, "PUSH", CardGrade.II, affectedEventId, outcomeIds.get(0));
        var suppress = new Submission(suppressingPlayer, "SUPPRESS", CardGrade.II, affectedEventId, outcomeIds.get(1));
        var phase = ParadoxResolutionPhase.withKnownRoster(
                UUID.randomUUID(),
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        UUID.randomUUID(), ParadoxType.DEAD_HEAT, outcomeIds.subList(1, 3), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(push, suppress),
                clock.instant());
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, suppress)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.pushShift(CardGrade.II)).willReturn(20);
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, suppress);

        // The Push on the erased outcome is declined; the Suppress moves its 10 points only to the eligible third.
        assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(0, 40, 60);
        assertThat(publishedPayloads(3).get(0)).isInstanceOf(ParadoxResolved.class);
    }

    @Test
    void handlePlayerSubmitted_twoShiftersClearTogether_creditsBothInPlayerIdOrderRegardlessOfSubmissionOrder() {
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var firstPlayer = UUID.randomUUID();
        var secondPlayer = UUID.randomUUID();
        var first = new Submission(firstPlayer, "SUPPRESS", CardGrade.II, affectedEventId, outcomeIds.get(1));
        var second = new Submission(secondPlayer, "SUPPRESS", CardGrade.II, affectedEventId, outcomeIds.get(1));
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);
        var expected = firstPlayer.compareTo(secondPlayer) < 0
                ? List.of(firstPlayer, secondPlayer)
                : List.of(secondPlayer, firstPlayer);

        for (var order : List.of(List.of(first, second), List.of(second, first))) {
            var phase = ParadoxResolutionPhase.withKnownRoster(
                    UUID.randomUUID(),
                    GAME_ID,
                    ERA_NUMBER,
                    ParadoxResolutionPhaseStatus.WAITING,
                    List.of(new PendingParadox(
                            UUID.randomUUID(), ParadoxType.DEAD_HEAT, outcomeIds.subList(1, 3), affectedEventId, 0)),
                    List.of(),
                    List.of(),
                    order,
                    clock.instant());
            given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, order.getLast()))
                    .willReturn(Optional.of(phase));
            given(futureEvents.findById(affectedEventId))
                    .willReturn(deadHeatFutureEvent(affectedEventId, outcomeIds, 20, 40, 40, false));
            clearInvocations(publisher);

            saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, order.getLast());

            var resolved = (ParadoxResolved) publishedPayloads(3).get(0);
            assertThat(resolved.resolvedByPlayerIds()).isEqualTo(expected);
        }
    }

    @Test
    void handlePlayerSubmitted_gradeSpecificPushMagnitude_appliesConfiguredValueForThatGrade() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var firstOutcomeId = UUID.randomUUID();
        var secondOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(
                affectedEventId, List.of(firstOutcomeId, secondOutcomeId, thirdOutcomeId), 20, 40, 40, false);
        var submission = new Submission(playerId, "PUSH", CardGrade.III, affectedEventId, firstOutcomeId);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.DEAD_HEAT,
                        List.of(secondOutcomeId, thirdOutcomeId),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.pushShift(CardGrade.III)).willReturn(30);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        // The target outcome's own probability deterministically reflects the grade III-configured +30, not
        // the grade II baseline's +20 — independent of how the corresponding decrease redistributes.
        assertThat(futureEvent.outcomes().stream()
                        .filter(o -> o.outcomeId().equals(firstOutcomeId))
                        .findFirst()
                        .orElseThrow()
                        .probability())
                .isEqualTo(50);
    }

    @Test
    void handlePlayerSubmitted_cappedPushAndSuppressOnOneEvent_resolveIdenticallyInEitherSubmissionOrder() {
        var affectedEventId = UUID.randomUUID();
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var third = UUID.randomUUID();
        var push = new Submission(UUID.randomUUID(), "PUSH", CardGrade.II, affectedEventId, first);
        var suppress = new Submission(UUID.randomUUID(), "SUPPRESS", CardGrade.II, affectedEventId, first);
        given(probabilityRules.pushShift(CardGrade.II)).willReturn(20);
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-20);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        for (var order : List.of(List.of(push, suppress), List.of(suppress, push))) {
            var futureEvent = FutureEvent.replay(
                    affectedEventId,
                    List.of(new FutureEventDrafted(
                            affectedEventId,
                            List.of(
                                    new Outcome(first, "first", 80),
                                    new Outcome(second, "second", 12),
                                    new Outcome(third, "third", 8)))));
            var phase = ParadoxResolutionPhase.withKnownRoster(
                    UUID.randomUUID(),
                    GAME_ID,
                    ERA_NUMBER,
                    ParadoxResolutionPhaseStatus.WAITING,
                    List.of(new PendingParadox(
                            UUID.randomUUID(), ParadoxType.IMPOSSIBLE_ERASURE, List.of(), affectedEventId, 0)),
                    List.of(),
                    List.of(),
                    order,
                    clock.instant());
            given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, order.getLast()))
                    .willReturn(Optional.of(phase));
            given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

            saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, order.getLast());

            // The PUSH alone can only add 10 below the ceiling; the SUPPRESS alone removes 20.
            assertThat(futureEvent.outcomes()).extracting(Outcome::probability).containsExactly(70, 18, 12);
        }
    }

    @Test
    void handlePlayerSubmitted_allSubmitted_appliedCardDoesNotClearParadox_stillCascades() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var secondOutcomeId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var futureEvent = twoErasuresFutureEvent(affectedEventId, annihilatedId, secondOutcomeId, UUID.randomUUID());
        // Pushing the other annihilated outcome takes its point from the first one; the eligible outcome stays at 0.
        var submission = new Submission(playerId, "PUSH", CardGrade.II, affectedEventId, secondOutcomeId);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.IMPOSSIBLE_ERASURE,
                        List.of(annihilatedId, secondOutcomeId),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.pushShift(CardGrade.II)).willReturn(1);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(payloads.get(0)).isInstanceOf(ParadoxCascaded.class);
        assertThat(payloads.get(1)).isInstanceOf(EraResolutionCompleted.class);
    }

    @Test
    void handlePlayerSubmitted_pushAgainstSealedOutcomeIsBlockedWithoutBreach_eventResolves() {
        // A PUSH naming a sealed outcome is declined with weights unchanged and records no breach, so it
        // cannot keep the event from resolving once the tracked IMPOSSIBLE_ERASURE clears — the suppressed
        // annihilated outcome's freed amount goes entirely to "third" since the sealed outcome absorbs none.
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var sealedOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();
        var pushingPlayerId = UUID.randomUUID();
        var suppressingPlayerId = UUID.randomUUID();
        var futureEvent = FutureEvent.replay(
                affectedEventId,
                List.of(new FutureEventDrafted(
                        affectedEventId,
                        List.of(
                                new Outcome(annihilatedId, "annihilated", 50, false, true),
                                new Outcome(sealedOutcomeId, "sealed", 30, true, false),
                                new Outcome(thirdOutcomeId, "third", 20)))));
        // Blocked by the seal (no probability change) — then clears the erasure by suppressing the annihilated
        // outcome; the sealed outcome is untouched by the redistribution since it's sealed, so the freed amount
        // goes entirely to "third".
        var blockedSubmission = new Submission(pushingPlayerId, "PUSH", CardGrade.II, affectedEventId, sealedOutcomeId);
        var suppressSubmission =
                new Submission(suppressingPlayerId, "SUPPRESS", CardGrade.II, affectedEventId, annihilatedId);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.IMPOSSIBLE_ERASURE, List.of(annihilatedId), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(blockedSubmission, suppressSubmission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, suppressSubmission))
                .willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.pushShift(CardGrade.II)).willReturn(20);
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-30);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, suppressSubmission);

        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
        then(stateManager).should().complete(phase);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        // The original IMPOSSIBLE_ERASURE finding cleared...
        var resolved = (ParadoxResolved) payloads.get(0);
        assertThat(resolved.paradoxId()).isEqualTo(paradoxId);
        // ...and with no other paradox in its place, the event resolves normally (the weighted draw's winner
        // is random, so only the terminal state and event are asserted, never the winning outcome).
        assertThat(payloads.get(1)).isInstanceOf(OutcomeApplied.class);
        var barrier = (EraResolutionCompleted) payloads.get(2);
        assertThat(barrier.terminalResolutions()).singleElement().satisfies(terminal -> {
            assertThat(terminal.eventId()).isEqualTo(affectedEventId);
            assertThat(terminal.terminalState()).isEqualTo(TerminalResolution.TerminalState.OUTCOME_APPLIED);
        });
    }

    @Test
    void handlePlayerSubmitted_clearsOriginalFindingButCreatesDeadHeat_announcesAndCascades() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var firstOutcomeId = UUID.randomUUID();
        var secondOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var outcomes = List.of(
                new Outcome(firstOutcomeId, "first", 20),
                new Outcome(secondOutcomeId, "second", 40, true, false),
                new Outcome(thirdOutcomeId, "third", 40));
        var futureEvent = FutureEvent.replay(
                affectedEventId,
                List.of(
                        new FutureEventDrafted(affectedEventId, outcomes),
                        new OutcomesCollided(affectedEventId, outcomes, secondOutcomeId, thirdOutcomeId),
                        new OutcomesCollided(affectedEventId, outcomes, firstOutcomeId, secondOutcomeId)));
        // With the second outcome sealed, suppressing the third moves all 20 points to the first: the original tie
        // clears, and the first and sealed second now lead tied at 40 as another collided pair — a new dead heat.
        var submission = new Submission(playerId, "SUPPRESS", CardGrade.II, affectedEventId, thirdOutcomeId);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.DEAD_HEAT,
                        List.of(secondOutcomeId, thirdOutcomeId),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-20);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(4)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(((ParadoxResolved) payloads.get(0)).paradoxId()).isEqualTo(paradoxId);
        var detected = (ParadoxDetected) payloads.get(1);
        assertThat(detected.paradoxes()).singleElement().satisfies(paradox -> {
            assertThat(paradox.type()).isEqualTo(ParadoxType.DEAD_HEAT);
            assertThat(paradox.affectedEventId()).isEqualTo(affectedEventId);
        });
        var cascaded = (ParadoxCascaded) payloads.get(2);
        assertThat(cascaded.paradoxIds())
                .containsExactly(detected.paradoxes().getFirst().paradoxId());
        assertThat(payloads).noneMatch(OutcomeApplied.class::isInstance);
        var barrier = (EraResolutionCompleted) payloads.get(3);
        assertThat(barrier.terminalResolutions())
                .containsExactly(
                        new TerminalResolution(affectedEventId, 0, TerminalResolution.TerminalState.CASCADED, null));
    }

    @Test
    void closeEvent_twoFindingsOnOneEvent_onlyTheClearedOneIsResolved() {
        // A fresh finding is matched to an original one per finding, so clearing the dead heat must not also clear
        // the chain conflict on the same event.
        var sagaId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var deadHeatParadoxId = UUID.randomUUID();
        var chainParadoxId = UUID.randomUUID();
        var secondOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(
                affectedEventId, List.of(annihilatedId, secondOutcomeId, thirdOutcomeId), 0, 50, 50, true);
        var submission = new Submission(playerId, "SUPPRESS", CardGrade.II, affectedEventId, secondOutcomeId);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(
                        new PendingParadox(
                                deadHeatParadoxId,
                                ParadoxType.DEAD_HEAT,
                                List.of(secondOutcomeId, thirdOutcomeId),
                                affectedEventId,
                                0),
                        new PendingParadox(
                                chainParadoxId,
                                ParadoxType.CHAIN_CONFLICT,
                                List.of(annihilatedId),
                                affectedEventId,
                                0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        givenActiveChainWithPendingLink(affectedEventId, annihilatedId);
        given(probabilityRules.suppressShift(CardGrade.II)).willReturn(-10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();

        assertThat(payloads)
                .filteredOn(ParadoxResolved.class::isInstance)
                .extracting(p -> ((ParadoxResolved) p).paradoxId())
                .containsExactly(deadHeatParadoxId);
        assertThat(payloads)
                .filteredOn(ParadoxCascaded.class::isInstance)
                .flatExtracting(p -> ((ParadoxCascaded) p).paradoxIds())
                .containsExactly(chainParadoxId);
    }

    @Test
    void handlePlayerSubmitted_stabilizeTargetsEvent_resolvesDespiteStillParadoxed() {
        // STABILIZE suppresses re-detection entirely for its targeted event — the event resolves even
        // though its outcome state (untouched, since STABILIZE isn't a probability shift) would still trip
        // DEAD_HEAT on a fresh detection.
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var stabilizingPlayerId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 20, 40, 40, false);
        var submission = new Submission(stabilizingPlayerId, "STABILIZE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.DEAD_HEAT, outcomeIds.subList(1, 3), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(((ParadoxResolved) payloads.get(0)).resolvedByPlayerIds()).containsExactly(stabilizingPlayerId);
        assertThat(payloads.get(1)).isInstanceOf(OutcomeApplied.class);
        var barrier = (EraResolutionCompleted) payloads.get(2);
        assertThat(barrier.terminalResolutions())
                .extracting(TerminalResolution::terminalState)
                .containsExactly(TerminalResolution.TerminalState.OUTCOME_APPLIED);
    }

    @ParameterizedTest
    @CsvSource({"0, 0", "23, 0", "24, 1", "61, 1", "62, 2", "99, 2"})
    void handlePlayerSubmitted_stabilizeLeavesDeadHeat_weightedDrawOverUnchangedWeightsPicksWinner(
            int roll, int expectedWinnerIndex) {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var stabilizingPlayerId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 24, 38, 38, false);
        var submission = new Submission(stabilizingPlayerId, "STABILIZE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.DEAD_HEAT,
                        List.of(outcomeIds.get(1), outcomeIds.get(2)),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(random.nextInt(anyInt())).willReturn(roll);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        var expectedWinnerId = outcomeIds.get(expectedWinnerIndex);
        var payloads = publishedPayloads(3);
        var resolved = (ParadoxResolved) payloads.get(0);
        assertThat(resolved.paradoxId()).isEqualTo(paradoxId);
        assertThat(resolved.resolvedByPlayerIds()).containsExactly(stabilizingPlayerId);
        var outcomeApplied = (OutcomeApplied) payloads.get(1);
        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(expectedWinnerId);
        assertThat(outcomeApplied.finalOutcomes())
                .extracting(Outcome::probability)
                .containsExactly(24, 38, 38);
        var barrier = (EraResolutionCompleted) payloads.get(2);
        assertThat(barrier.terminalResolutions())
                .containsExactly(new TerminalResolution(
                        affectedEventId, 0, TerminalResolution.TerminalState.OUTCOME_APPLIED, expectedWinnerId));
        then(weaverChainSaga)
                .should()
                .resolvePendingLink(GAME_ID, ERA_NUMBER, affectedEventId, expectedWinnerId, Set.of());
        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
    }

    @ParameterizedTest
    @CsvSource({"0, 1", "39, 1", "40, 2", "79, 2"})
    void handlePlayerSubmitted_stabilizeLeavesDeadHeatBesideAnnihilatedOutcome_tiedLeadersSplitTheDraw(
            int roll, int expectedWinnerIndex) {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 20, 40, 40, true);
        var submission = new Submission(UUID.randomUUID(), "STABILIZE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.DEAD_HEAT,
                        List.of(outcomeIds.get(1), outcomeIds.get(2)),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(random.nextInt(anyInt())).willReturn(roll);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        var outcomeApplied = (OutcomeApplied) publishedPayloads(3).get(1);
        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(outcomeIds.get(expectedWinnerIndex));
    }

    @Test
    void handlePlayerSubmitted_twoDeadHeatEventsOnlyOneStabilized_stabilizedResolvesOtherCascades() {
        var sagaId = UUID.randomUUID();
        var stabilizedParadoxId = UUID.randomUUID();
        var untouchedParadoxId = UUID.randomUUID();
        var stabilizedEventId = UUID.randomUUID();
        var untouchedEventId = UUID.randomUUID();
        var stabilizedOutcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var untouchedOutcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var stabilizingPlayerId = UUID.randomUUID();
        var submission = new Submission(stabilizingPlayerId, "STABILIZE", CardGrade.I, stabilizedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(
                        new PendingParadox(
                                stabilizedParadoxId,
                                ParadoxType.DEAD_HEAT,
                                List.of(stabilizedOutcomeIds.get(1), stabilizedOutcomeIds.get(2)),
                                stabilizedEventId,
                                0),
                        new PendingParadox(
                                untouchedParadoxId,
                                ParadoxType.DEAD_HEAT,
                                List.of(untouchedOutcomeIds.get(1), untouchedOutcomeIds.get(2)),
                                untouchedEventId,
                                1)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(stabilizedEventId))
                .willReturn(deadHeatFutureEvent(stabilizedEventId, stabilizedOutcomeIds, 24, 38, 38, false));
        given(futureEvents.findById(untouchedEventId))
                .willReturn(deadHeatFutureEvent(untouchedEventId, untouchedOutcomeIds, 24, 38, 38, false));
        given(random.nextInt(anyInt())).willReturn(70);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        var payloads = publishedPayloads(4);
        assertThat(((ParadoxResolved) payloads.get(0)).paradoxId()).isEqualTo(stabilizedParadoxId);
        assertThat(((OutcomeApplied) payloads.get(1)).winningOutcomeId()).isEqualTo(stabilizedOutcomeIds.get(2));
        assertThat(((ParadoxCascaded) payloads.get(2)).paradoxIds()).containsExactly(untouchedParadoxId);
        assertThat(((EraResolutionCompleted) payloads.get(3)).terminalResolutions())
                .containsExactly(
                        new TerminalResolution(
                                stabilizedEventId,
                                0,
                                TerminalResolution.TerminalState.OUTCOME_APPLIED,
                                stabilizedOutcomeIds.get(2)),
                        new TerminalResolution(untouchedEventId, 1, TerminalResolution.TerminalState.CASCADED, null));
        then(eraIndex).should().add(untouchedEventId, GAME_ID, ERA_NUMBER + 1, 1);
        then(eraIndex).should(never()).add(eq(stabilizedEventId), any(), anyInt(), anyInt());
    }

    @Test
    void handlePlayerSubmitted_stabilizeLeavesDeadHeatOnPendingChainLink_drawnWinnerConfirmsLink() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var pendingOutcomeId = outcomeIds.get(1);
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 24, 38, 38, false);
        var submission = new Submission(UUID.randomUUID(), "STABILIZE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.DEAD_HEAT,
                        List.of(pendingOutcomeId, outcomeIds.get(2)),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        givenActiveChainWithPendingLink(affectedEventId, pendingOutcomeId);
        given(random.nextInt(anyInt())).willReturn(30);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(weaverChainSaga)
                .should()
                .resolvePendingLink(GAME_ID, ERA_NUMBER, affectedEventId, pendingOutcomeId, Set.of());
        then(weaverChainSaga).should(never()).breakChainOnCascadedParadox(any(), anyInt(), any(), any(), any());
        assertThat(((OutcomeApplied) publishedPayloads(3).get(1)).winningOutcomeId())
                .isEqualTo(pendingOutcomeId);
    }

    @Test
    void handlePlayerSubmitted_stabilizeAfterPush_creditsStabilizingPlayer() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var firstOutcomeId = UUID.randomUUID();
        var secondOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();
        var stabilizingPlayerId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(
                affectedEventId, List.of(firstOutcomeId, secondOutcomeId, thirdOutcomeId), 20, 40, 40, false);
        var push = new Submission(UUID.randomUUID(), "PUSH", CardGrade.I, affectedEventId, secondOutcomeId);
        var stabilize = new Submission(stabilizingPlayerId, "STABILIZE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.DEAD_HEAT,
                        List.of(secondOutcomeId, thirdOutcomeId),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(push, stabilize),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, stabilize)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);
        given(probabilityRules.pushShift(CardGrade.I)).willReturn(10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, stabilize);

        var resolved = (ParadoxResolved) publishedPayloads(3).get(0);
        assertThat(resolved.resolvedByPlayerIds()).containsExactly(stabilizingPlayerId);
    }

    private List<Object> publishedPayloads(int expectedCount) {
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(expectedCount)).publish(captor.capture());
        return captor.getAllValues().stream()
                .<Object>map(TimelineEventEnvelope::payload)
                .toList();
    }

    /** The second and third outcomes were equalized by a Collide this era. */
    private static FutureEvent deadHeatFutureEvent(
            UUID eventId, List<UUID> outcomeIds, int first, int second, int third, boolean firstAnnihilated) {
        var outcomes = List.of(
                new Outcome(outcomeIds.get(0), "first", first, false, firstAnnihilated),
                new Outcome(outcomeIds.get(1), "second", second),
                new Outcome(outcomeIds.get(2), "third", third));
        return FutureEvent.replay(
                eventId,
                List.of(
                        new FutureEventDrafted(eventId, outcomes),
                        new OutcomesCollided(eventId, outcomes, outcomeIds.get(1), outcomeIds.get(2))));
    }

    @Test
    void handlePlayerSubmitted_stabilizeTargetsEventWhoseEligibleOutcomeHasNoWeight_cascadesInsteadOfThrowing() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var secondOutcomeId = UUID.randomUUID();
        var futureEvent = twoErasuresFutureEvent(affectedEventId, annihilatedId, secondOutcomeId, UUID.randomUUID());
        var submission = new Submission(UUID.randomUUID(), "STABILIZE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.IMPOSSIBLE_ERASURE,
                        List.of(annihilatedId, secondOutcomeId),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);
        var payloads = publishedPayloads(2);
        assertThat(((ParadoxCascaded) payloads.get(0)).paradoxIds()).containsExactly(paradoxId);
        assertThat(payloads).noneMatch(ParadoxResolved.class::isInstance).noneMatch(OutcomeApplied.class::isInstance);
    }

    @Test
    void handlePlayerSubmitted_stabilizeTargetsEventWithNoEligibleOutcome_cascadesInsteadOfThrowing() {
        // No outcome is eligible to resolve() — STABILIZE must not force that draw; fresh detection still
        // runs and the event cascades exactly as it would with no STABILIZE submitted.
        var sagaId = UUID.randomUUID();
        var stabilizingPlayerId = UUID.randomUUID();
        var firstOutcomeId = UUID.randomUUID();
        var secondOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var futureEvent =
                allOutcomesAnnihilatedFutureEvent(affectedEventId, firstOutcomeId, secondOutcomeId, thirdOutcomeId);
        var submission = new Submission(stabilizingPlayerId, "STABILIZE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId,
                        ParadoxType.IMPOSSIBLE_ERASURE,
                        List.of(firstOutcomeId, secondOutcomeId, thirdOutcomeId),
                        affectedEventId,
                        0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(stateManager).should().complete(phase);
        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        var cascaded = (ParadoxCascaded) payloads.get(0);
        assertThat(cascaded.paradoxIds()).containsExactly(paradoxId);
        assertThat(payloads).noneMatch(ParadoxResolved.class::isInstance).noneMatch(OutcomeApplied.class::isInstance);
        var barrier = (EraResolutionCompleted) payloads.get(1);
        assertThat(barrier.terminalResolutions())
                .containsExactly(
                        new TerminalResolution(affectedEventId, 0, TerminalResolution.TerminalState.CASCADED, null));
    }

    @Test
    void handlePlayerSubmitted_detonateOnStillCascadingEvent_recordsDetonatingPlayer() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var detonatingPlayerId = UUID.randomUUID();
        var futureEvent = impossibleErasureFutureEvent(affectedEventId, annihilatedId);
        // DETONATE doesn't clear the paradox itself (no probability effect) — the event still cascades.
        var submission = new Submission(detonatingPlayerId, "DETONATE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.IMPOSSIBLE_ERASURE, List.of(annihilatedId), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(submission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submission);

        then(eraIndex).should().add(affectedEventId, GAME_ID, ERA_NUMBER + 1, 0);
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var cascaded = (ParadoxCascaded) captor.getAllValues().get(0).payload();
        assertThat(cascaded.detonatedByPlayerIds()).containsExactly(detonatingPlayerId);
    }

    @Test
    void handlePlayerSubmitted_multipleDetonatesOnSameEvent_deduplicatedIntoOneSet() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var annihilatedId = UUID.randomUUID();
        var firstDetonator = UUID.randomUUID();
        var secondDetonator = UUID.randomUUID();
        var futureEvent = impossibleErasureFutureEvent(affectedEventId, annihilatedId);
        var firstSubmission = new Submission(firstDetonator, "DETONATE", CardGrade.I, affectedEventId, null);
        var secondSubmission = new Submission(secondDetonator, "DETONATE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.IMPOSSIBLE_ERASURE, List.of(annihilatedId), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(firstSubmission, secondSubmission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, secondSubmission)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, secondSubmission);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(2)).publish(captor.capture());
        var cascaded = (ParadoxCascaded) captor.getAllValues().get(0).payload();
        assertThat(cascaded.detonatedByPlayerIds()).containsExactlyInAnyOrder(firstDetonator, secondDetonator);
    }

    @Test
    void objectivePushBreaksDeadHeatWithoutStabilize() {
        var id = UUID.randomUUID();
        var outcomes = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var event = deadHeatFutureEvent(id, outcomes, 20, 40, 40, false);
        var push = new Submission(UUID.randomUUID(), "PUSH", CardGrade.I, id, outcomes.getLast());
        var phase = objectiveDeadHeat(id, outcomes, List.of(push));
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, push)).willReturn(Optional.of(phase));
        given(futureEvents.findById(id)).willReturn(event);
        given(probabilityRules.pushShift(CardGrade.I)).willReturn(10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);
        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, push);
        assertThat(event.resolved()).isTrue();
        var trace = ArgumentCaptor.forClass(EraContributions.class);
        then(eraIndex).should().saveContributions(eq(GAME_ID), eq(ERA_NUMBER), trace.capture());
        var reactive = trace.getValue().phases().getFirst();
        assertThat(reactive.reactive()).isTrue();
        assertThat(reactive.effects().getFirst().player()).isEqualTo(push.playerId());
        assertThat(reactive.effects().getFirst().gain()).isEqualTo(10);
        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
    }

    @Test
    void objectiveReactiveCrossingConsumesUnusedFulfillmentBeforeRedetection() {
        var id = UUID.randomUUID();
        var outcomes = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var written = outcomes.get(1);
        var player = UUID.randomUUID();
        var event = deadHeatFutureEvent(id, outcomes, 15, 61, 24, false);
        var suppress = new Submission(UUID.randomUUID(), "SUPPRESS", CardGrade.I, id, written);
        var phase = objectiveDeadHeat(id, outcomes, List.of(suppress));
        var armed = new Writing(player, id, written, 61);
        var spent = new Writing(player, id, written, null);
        given(eraIndex.writing(GAME_ID, ERA_NUMBER)).willReturn(Optional.of(armed), Optional.of(spent));
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, suppress)).willReturn(Optional.of(phase));
        given(futureEvents.findById(id)).willReturn(event);
        given(probabilityRules.suppressShift(CardGrade.I)).willReturn(-10);
        given(probabilityRules.probabilityFloor()).willReturn(0);
        given(probabilityRules.probabilityCeiling()).willReturn(90);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, suppress);

        then(eraIndex).should().saveWriting(GAME_ID, ERA_NUMBER, spent);
        assertThat(event.outcomes().get(1).probability()).isEqualTo(61);
        assertThat(event.resolved()).isTrue();
    }

    @ParameterizedTest
    @CsvSource({"0,1,false", "1,1,true", "1,2,false"})
    void objectiveTieRequiresPositiveNonLosingSupport(int support, int opposition, boolean drawn) {
        var id = UUID.randomUUID();
        var outcomes = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var event = deadHeatFutureEvent(id, outcomes, 20, 40, 40, false);
        var submissions = new ArrayList<Submission>();
        for (int i = 0; i < support + opposition; i++) {
            submissions.add(
                    new Submission(UUID.randomUUID(), i < support ? "STABILIZE" : "DETONATE", CardGrade.I, id, null));
        }
        var phase = objectiveDeadHeat(id, outcomes, submissions);
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, submissions.getLast()))
                .willReturn(Optional.of(phase));
        given(futureEvents.findById(id)).willReturn(event);
        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, submissions.getLast());
        assertThat(event.resolved()).isEqualTo(drawn);
        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
    }

    private ParadoxResolutionPhase objectiveDeadHeat(UUID id, List<UUID> outcomes, List<Submission> submissions) {
        given(eraIndex.objectiveEras(GAME_ID)).willReturn(5);
        given(handoffs.lock(any()))
                .willReturn(new RoundHandoffPort.Handoff(
                        true, new RoundHandoffPort.FrozenRound(List.of(), java.util.Set.of()), true, false));
        given(eraIndex.connections(GAME_ID, ERA_NUMBER))
                .willReturn(
                        Optional.of(WeaverConnections.atOpening(WeaverConnections.Lineage.EMPTY, Map.of(), List.of())));
        return ParadoxResolutionPhase.withKnownRoster(
                UUID.randomUUID(),
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(UUID.randomUUID(), ParadoxType.DEAD_HEAT, outcomes.subList(1, 3), id, 0)),
                List.of(),
                List.of(),
                submissions,
                clock.instant());
    }

    @Test
    void handlePlayerSubmitted_stabilizeAndDetonateSameEvent_stabilizeWinsNoCascadeNoDetonation() {
        var sagaId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var affectedEventId = UUID.randomUUID();
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var stabilizingPlayerId = UUID.randomUUID();
        var detonatingPlayerId = UUID.randomUUID();
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 20, 40, 40, false);
        var stabilizeSubmission = new Submission(stabilizingPlayerId, "STABILIZE", CardGrade.I, affectedEventId, null);
        var detonateSubmission = new Submission(detonatingPlayerId, "DETONATE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                sagaId,
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.DEAD_HEAT, outcomeIds.subList(1, 3), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(stabilizeSubmission, detonateSubmission),
                clock.instant());

        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, detonateSubmission))
                .willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        saga.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, detonateSubmission);

        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(times(3)).publish(captor.capture());
        var payloads = captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .toList();
        assertThat(payloads).noneMatch(ParadoxCascaded.class::isInstance);
        assertThat(payloads.get(0)).isInstanceOf(ParadoxResolved.class);
    }

    @Test
    void handlePlayerSubmitted_stabilizeOutnumberedByDetonate_cascades() {
        var publications = closeWithOneStabilizeAndTwoDetonates(saga);

        assertThat(publications).noneMatch(ParadoxResolved.class::isInstance);
        assertThat(publications)
                .filteredOn(ParadoxCascaded.class::isInstance)
                .singleElement()
                .satisfies(cascaded -> assertThat(((ParadoxCascaded) cascaded).detonatedByPlayerIds())
                        .containsExactlyInAnyOrder(FIRST_DETONATOR, SECOND_DETONATOR));
        then(eraIndex).should().add(CONTESTED_EVENT, GAME_ID, ERA_NUMBER + 1, 0);
        assertThat(terminalStates(publications)).containsExactly(TerminalResolution.TerminalState.CASCADED);
    }

    @Test
    void handlePlayerSubmitted_contestOff_singleStabilizeStillClears() {
        var publications = closeWithOneStabilizeAndTwoDetonates(sagaWithContest(false));

        assertThat(publications).noneMatch(ParadoxCascaded.class::isInstance);
        assertThat(publications.getFirst()).isInstanceOf(ParadoxResolved.class);
        then(eraIndex).should(never()).add(any(), any(), anyInt(), anyInt());
        assertThat(terminalStates(publications)).containsExactly(TerminalResolution.TerminalState.OUTCOME_APPLIED);
    }

    private static final UUID CONTESTED_EVENT = UUID.randomUUID();
    private static final UUID FIRST_DETONATOR = UUID.randomUUID();
    private static final UUID SECOND_DETONATOR = UUID.randomUUID();

    private static List<TerminalResolution.TerminalState> terminalStates(List<Object> publications) {
        return publications.stream()
                .filter(EraResolutionCompleted.class::isInstance)
                .map(EraResolutionCompleted.class::cast)
                .flatMap(barrier -> barrier.terminalResolutions().stream())
                .map(TerminalResolution::terminalState)
                .toList();
    }

    private List<Object> closeWithOneStabilizeAndTwoDetonates(ParadoxResolutionSagaImpl underTest) {
        var paradoxId = UUID.randomUUID();
        var affectedEventId = CONTESTED_EVENT;
        var outcomeIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        var futureEvent = deadHeatFutureEvent(affectedEventId, outcomeIds, 20, 40, 40, false);
        var stabilize = new Submission(UUID.randomUUID(), "STABILIZE", CardGrade.I, affectedEventId, null);
        var firstDetonate = new Submission(FIRST_DETONATOR, "DETONATE", CardGrade.I, affectedEventId, null);
        var secondDetonate = new Submission(SECOND_DETONATOR, "DETONATE", CardGrade.I, affectedEventId, null);
        var phase = ParadoxResolutionPhase.withKnownRoster(
                UUID.randomUUID(),
                GAME_ID,
                ERA_NUMBER,
                ParadoxResolutionPhaseStatus.WAITING,
                List.of(new PendingParadox(
                        paradoxId, ParadoxType.DEAD_HEAT, outcomeIds.subList(1, 3), affectedEventId, 0)),
                List.of(),
                List.of(),
                List.of(stabilize, firstDetonate, secondDetonate),
                clock.instant());
        given(stateManager.markSubmitted(GAME_ID, ERA_NUMBER, secondDetonate)).willReturn(Optional.of(phase));
        given(futureEvents.findById(affectedEventId)).willReturn(futureEvent);

        underTest.handlePlayerSubmitted(GAME_ID, ERA_NUMBER, secondDetonate);

        var captor = ArgumentCaptor.forClass(TimelineEventEnvelope.class);
        then(publisher).should(atLeastOnce()).publish(captor.capture());
        return captor.getAllValues().stream()
                .map(TimelineEventEnvelope::payload)
                .map(Object.class::cast)
                .toList();
    }

    /** The annihilated outcome holds all the weight, leaving nothing to draw — triggers IMPOSSIBLE_ERASURE. */
    private static FutureEvent impossibleErasureFutureEvent(UUID eventId, UUID annihilatedOutcomeId) {
        return FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(annihilatedOutcomeId, "annihilated", 100, false, true),
                                new Outcome(UUID.randomUUID(), "second", 0),
                                new Outcome(UUID.randomUUID(), "third", 0)))));
    }

    /** Two annihilated outcomes hold all the weight; the eligible third sits at 0 — trips IMPOSSIBLE_ERASURE. */
    private static FutureEvent twoErasuresFutureEvent(
            UUID eventId, UUID firstOutcomeId, UUID secondOutcomeId, UUID thirdOutcomeId) {
        return FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(firstOutcomeId, "first", 60, false, true),
                                new Outcome(secondOutcomeId, "second", 40, false, true),
                                new Outcome(thirdOutcomeId, "third", 0)))));
    }

    /** All three outcomes annihilated — no eligible outcome remains, trips IMPOSSIBLE_ERASURE. */
    private static FutureEvent allOutcomesAnnihilatedFutureEvent(
            UUID eventId, UUID firstOutcomeId, UUID secondOutcomeId, UUID thirdOutcomeId) {
        return FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(firstOutcomeId, "first", 50, false, true),
                                new Outcome(secondOutcomeId, "second", 30, false, true),
                                new Outcome(thirdOutcomeId, "third", 20, false, true)))));
    }

    /** Three distinct non-tied outcomes — triggers no paradox on its own, only via chain state. */
    private static FutureEvent cleanFutureEvent(UUID eventId, UUID firstOutcomeId, UUID secondOutcomeId) {
        return FutureEvent.replay(
                eventId,
                List.of(new FutureEventDrafted(
                        eventId,
                        List.of(
                                new Outcome(firstOutcomeId, "first", 40),
                                new Outcome(secondOutcomeId, "second", 35),
                                new Outcome(UUID.randomUUID(), "third", 25)))));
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
}
