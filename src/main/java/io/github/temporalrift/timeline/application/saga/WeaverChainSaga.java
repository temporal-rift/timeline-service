package io.github.temporalrift.timeline.application.saga;

import java.time.Clock;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.event.ChainBrokenEvent;
import io.github.temporalrift.timeline.domain.event.ChainCompleted;
import io.github.temporalrift.timeline.domain.event.ChainCompletedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkAddedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkInvalidatedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkThreadedEvent;
import io.github.temporalrift.timeline.domain.event.ChainProtectionArmedEvent;
import io.github.temporalrift.timeline.domain.event.ChainProtectionConsumedEvent;
import io.github.temporalrift.timeline.domain.event.ChainReAnchored;
import io.github.temporalrift.timeline.domain.event.ChainReAnchoredEvent;
import io.github.temporalrift.timeline.domain.event.InvalidationCause;
import io.github.temporalrift.timeline.domain.event.SpecialRejectedEvent;
import io.github.temporalrift.timeline.domain.event.ThreadRejectedEvent;
import io.github.temporalrift.timeline.domain.event.WeaverChainEvent;
import io.github.temporalrift.timeline.domain.event.WeaverChainStarted;
import io.github.temporalrift.timeline.domain.execution.EntropyCoordinate;
import io.github.temporalrift.timeline.domain.execution.IdentityKind;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.FutureEventNotFoundException;
import io.github.temporalrift.timeline.domain.port.out.ExecutionEntropy;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ParadoxDetectionRulesPort;
import io.github.temporalrift.timeline.domain.port.out.TapestryRulesPort;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRulesPort;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainSagaRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.saga.WeaverChainSagaState;
import io.github.temporalrift.timeline.domain.saga.WeaverChainSagaStatus;
import io.github.temporalrift.timeline.domain.weaverchain.ChainLink;
import io.github.temporalrift.timeline.domain.weaverchain.InvalidChainLinkException;
import io.github.temporalrift.timeline.domain.weaverchain.LinkEraNotSuccessiveException;
import io.github.temporalrift.timeline.domain.weaverchain.NoPendingLinkException;
import io.github.temporalrift.timeline.domain.weaverchain.TapestryProtection;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverChain;

/**
 * Cross-era saga driving the {@code WeaverChain} aggregate from Weaver special plays. The saga stays open
 * across era boundaries until the third link completes it, or the game ends. All state is durable: chain
 * links in the aggregate stream, orchestration flags in the saga table — a restart resumes from what is
 * persisted, with no in-memory timers or caches.
 */
@Service
class WeaverChainSaga implements WeaverChainSagaUseCase {

    private static final String AGGREGATE_TYPE = "WeaverChain";

    private static final String SPECIAL_TAPESTRY = "TAPESTRY";
    private static final String SPECIAL_REWEAVE = "REWEAVE";

    private static final String REASON_MISSING_COORDINATE = "MISSING_COORDINATE";
    private static final String REASON_INVALID_COORDINATE = "INVALID_COORDINATE";
    private static final String REASON_ALREADY_PENDING = "ALREADY_PENDING";
    private static final String REASON_ALREADY_LINKED = "EVENT_ALREADY_LINKED";
    private static final String REASON_LINK_ERA_NOT_SUCCESSIVE = "LINK_ERA_NOT_SUCCESSIVE";
    private static final String REASON_CHAIN_ALREADY_COMPLETED = "CHAIN_ALREADY_COMPLETED";

    private static final String REASON_NO_ACTIVE_CHAIN = "NO_ACTIVE_CHAIN";
    private static final String REASON_CHAIN_TOO_SHORT = "CHAIN_TOO_SHORT";
    private static final String REASON_ALREADY_USED_THIS_ERA = "ALREADY_USED_THIS_ERA";
    private static final String REASON_TARGET_ALREADY_LINKED = "TARGET_ALREADY_LINKED";
    private static final String REASON_NO_PENDING_LINK = "NO_PENDING_LINK";

    private final WeaverChainRepository chains;
    private final WeaverChainSagaRepository sagas;
    private final FutureEventRepository futureEvents;
    private final FutureEventEraIndexPort eraIndex;
    private final TimelineEventPublisher publisher;
    private final ExecutionEntropy entropy;
    private final WeaverChainRulesPort rules;
    private final TapestryRulesPort tapestryRules;
    private final ParadoxDetectionRulesPort paradoxRules;
    private final WeaverPublicationStore publications;
    private final Clock clock;

    // The two ExecutionEntropy beans are conditional on opposite values of game.simulation.enabled,
    // so exactly one exists in any context.
    @SuppressWarnings("java:S9352")
    WeaverChainSaga(
            WeaverChainRepository chains,
            WeaverChainSagaRepository sagas,
            FutureEventRepository futureEvents,
            FutureEventEraIndexPort eraIndex,
            TimelineEventPublisher publisher,
            ExecutionEntropy entropy,
            WeaverChainRulesPort rules,
            TapestryRulesPort tapestryRules,
            ParadoxDetectionRulesPort paradoxRules,
            WeaverPublicationStore publications,
            Clock clock) {
        this.publications = publications;
        this.chains = chains;
        this.sagas = sagas;
        this.futureEvents = futureEvents;
        this.eraIndex = eraIndex;
        this.publisher = publisher;
        this.entropy = entropy;
        this.rules = rules;
        this.tapestryRules = tapestryRules;
        this.paradoxRules = paradoxRules;
        this.clock = clock;
    }

    @Override
    @Transactional
    public boolean playThread(UUID gameId, int eraNumber, UUID playerId, UUID eventId, UUID outcomeId) {
        publications.lock(gameId);
        var coordinate = new OutcomeCoordinate(eventId, outcomeId);
        return sagas.findCompletedByGameAndPlayer(gameId, playerId)
                .map(completed -> {
                    publishThreadRejected(
                            gameId,
                            eraNumber,
                            completed.chainId(),
                            playerId,
                            coordinate,
                            REASON_CHAIN_ALREADY_COMPLETED);
                    return false;
                })
                .orElseGet(() -> playThreadWithoutCompletedChain(gameId, eraNumber, playerId, coordinate));
    }

    private boolean playThreadWithoutCompletedChain(
            UUID gameId, int eraNumber, UUID playerId, OutcomeCoordinate coordinate) {
        var saga = sagas.findOpenByGameAndPlayer(gameId, playerId).orElse(null);
        var rejectionReason = validateThread(gameId, eraNumber, coordinate);
        if (rejectionReason != null) {
            publishThreadRejected(
                    gameId, eraNumber, saga == null ? null : saga.chainId(), playerId, coordinate, rejectionReason);
            return false;
        }
        return acceptThread(gameId, eraNumber, playerId, saga, coordinate);
    }

    /** The causal-link validity rules THREAD alone can check before touching the chain aggregate. */
    private String validateThread(UUID gameId, int eraNumber, OutcomeCoordinate coordinate) {
        if (coordinate.eventId() == null || coordinate.outcomeId() == null) {
            return REASON_MISSING_COORDINATE;
        }
        if (!isValidCurrentEraCoordinate(gameId, eraNumber, coordinate.eventId(), coordinate.outcomeId())) {
            return REASON_INVALID_COORDINATE;
        }
        return null;
    }

    /** Opens (or starts) a pending link once THREAD's coordinate is known valid. */
    private boolean acceptThread(
            UUID gameId, int eraNumber, UUID playerId, WeaverChainSagaState saga, OutcomeCoordinate coordinate) {
        UUID chainId = saga == null ? newChainId(gameId, playerId) : saga.chainId();
        if (saga == null) {
            chains.append(chainId, new WeaverChainStarted(chainId, playerId, gameId));
            sagas.save(new WeaverChainSagaState(
                    chainId, gameId, playerId, WeaverChainSagaStatus.OPEN, false, null, null, null));
        }
        var chain = chains.findById(chainId);
        try {
            var fact = chain.threadPendingLink(coordinate.eventId(), coordinate.outcomeId(), eraNumber);
            chains.append(chainId, fact);
        } catch (InvalidChainLinkException e) {
            var reason = threadRejectionReason(chain, e);
            publishThreadRejected(gameId, eraNumber, chainId, playerId, coordinate, reason);
            return false;
        }
        publisher.publish(TimelineEventEnvelope.create(
                chainId,
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainLinkThreadedEvent(
                        gameId, eraNumber, chainId, playerId, coordinate.eventId(), coordinate.outcomeId()),
                clock));
        return true;
    }

    /** The weaver's next chain ordinal in this game, so a chain rebuilt after a break never reuses a stream. */
    private UUID newChainId(UUID gameId, UUID playerId) {
        var ordinal = sagas.findAllByGameAndPlayer(gameId, playerId).size();
        return entropy.identity(
                IdentityKind.WEAVER_CHAIN,
                EntropyCoordinate.none().player(playerId).slot(ordinal));
    }

    private static String threadRejectionReason(WeaverChain chain, InvalidChainLinkException rejection) {
        if (rejection instanceof LinkEraNotSuccessiveException) {
            return REASON_LINK_ERA_NOT_SUCCESSIVE;
        }
        return chain.pendingLink() != null ? REASON_ALREADY_PENDING : REASON_ALREADY_LINKED;
    }

    /**
     * The coordinate names a current-era, not-yet-resolved, not-already-annihilated outcome — the only claim
     * this saga can itself verify. An annihilated outcome can never win, so it is as dead a bet as an already-
     * resolved one; accepting it would open a pending link with no path to Tapestry protection (the reactive
     * check in {@link #annihilateOutcome} only fires at the moment of annihilation, which has already passed).
     */
    private boolean isValidCurrentEraCoordinate(UUID gameId, int eraNumber, UUID eventId, UUID outcomeId) {
        var currentEraEventIds = eraIndex.findByGameIdAndEraNumber(gameId, eraNumber).stream()
                .map(FutureEventEraIndexPort.IndexedEventId::eventId)
                .collect(Collectors.toSet());
        if (!currentEraEventIds.contains(eventId)) {
            return false;
        }
        final FutureEvent futureEvent;
        try {
            futureEvent = futureEvents.findById(eventId);
        } catch (FutureEventNotFoundException _) {
            return false;
        }
        if (futureEvent.resolved()) {
            return false;
        }
        return futureEvent.outcomes().stream().anyMatch(o -> o.outcomeId().equals(outcomeId) && !o.annihilated());
    }

    @Override
    @Transactional
    public void playTapestry(UUID gameId, int eraNumber, UUID playerId) {
        publications.lock(gameId);
        var saga = sagas.findOpenByGameAndPlayer(gameId, playerId).orElse(null);
        if (saga == null) {
            publishSpecialRejected(
                    gameId,
                    eraNumber,
                    playerId,
                    SPECIAL_TAPESTRY,
                    null,
                    OutcomeCoordinate.NONE,
                    REASON_NO_ACTIVE_CHAIN);
            return;
        }
        if (Integer.valueOf(eraNumber).equals(saga.tapestryUsedEra())) {
            publishSpecialRejected(
                    gameId,
                    eraNumber,
                    playerId,
                    SPECIAL_TAPESTRY,
                    saga.chainId(),
                    OutcomeCoordinate.NONE,
                    REASON_ALREADY_USED_THIS_ERA);
            return;
        }
        var chain = chains.findById(saga.chainId());
        if (eraIndex.objectiveEras(gameId) > 0
                && (chain.pendingLink() == null || chain.pendingLink().eraNumber() != eraNumber)) {
            publishSpecialRejected(
                    gameId,
                    eraNumber,
                    playerId,
                    SPECIAL_TAPESTRY,
                    saga.chainId(),
                    OutcomeCoordinate.NONE,
                    REASON_NO_PENDING_LINK);
            return;
        }
        if (chain.length() < 2) {
            publishSpecialRejected(
                    gameId,
                    eraNumber,
                    playerId,
                    SPECIAL_TAPESTRY,
                    saga.chainId(),
                    OutcomeCoordinate.NONE,
                    REASON_CHAIN_TOO_SHORT);
            return;
        }
        sagas.save(new WeaverChainSagaState(
                saga.chainId(),
                gameId,
                playerId,
                WeaverChainSagaStatus.OPEN,
                true,
                eraNumber,
                saga.reweaveUsedEra(),
                saga.breakGuardEra()));
        publisher.publish(TimelineEventEnvelope.create(
                saga.chainId(),
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainProtectionArmedEvent(gameId, eraNumber, saga.chainId(), playerId),
                clock));
    }

    @Override
    @Transactional
    public void playReweave(UUID gameId, int eraNumber, UUID playerId, UUID targetEventId, UUID targetOutcomeId) {
        publications.lock(gameId);
        var saga = sagas.findOpenByGameAndPlayer(gameId, playerId).orElse(null);
        var target = new OutcomeCoordinate(targetEventId, targetOutcomeId);
        if (saga == null) {
            publishSpecialRejected(gameId, eraNumber, playerId, SPECIAL_REWEAVE, null, target, REASON_NO_ACTIVE_CHAIN);
            return;
        }
        var chain = chains.findById(saga.chainId());
        var rejectionReason = validateReweave(gameId, eraNumber, saga, chain, target);
        if (rejectionReason != null) {
            publishSpecialRejected(
                    gameId, eraNumber, playerId, SPECIAL_REWEAVE, saga.chainId(), target, rejectionReason);
            return;
        }
        acceptReweave(gameId, eraNumber, playerId, saga, chain, target);
    }

    /** The REWEAVE rules checked before the chain re-aims; a pending link is required before the target is judged. */
    private String validateReweave(
            UUID gameId, int eraNumber, WeaverChainSagaState saga, WeaverChain chain, OutcomeCoordinate target) {
        if (Integer.valueOf(eraNumber).equals(saga.reweaveUsedEra())) {
            return REASON_ALREADY_USED_THIS_ERA;
        }
        if (target.eventId() == null || target.outcomeId() == null) {
            return REASON_MISSING_COORDINATE;
        }
        var pending = chain.pendingLink();
        if (pending == null || pending.eraNumber() != eraNumber) {
            return REASON_NO_PENDING_LINK;
        }
        if (!isValidCurrentEraCoordinate(gameId, eraNumber, target.eventId(), target.outcomeId())) {
            return REASON_INVALID_COORDINATE;
        }
        return null;
    }

    /** Moves the chain's pending link to REWEAVE's live target; the link stays pending and the chain cannot grow. */
    private void acceptReweave(
            UUID gameId,
            int eraNumber,
            UUID playerId,
            WeaverChainSagaState saga,
            WeaverChain chain,
            OutcomeCoordinate target) {
        final ChainReAnchored fact;
        try {
            fact = chain.reAimPendingLink(target.eventId(), target.outcomeId(), eraNumber);
        } catch (InvalidChainLinkException e) {
            publishSpecialRejected(
                    gameId,
                    eraNumber,
                    playerId,
                    SPECIAL_REWEAVE,
                    saga.chainId(),
                    target,
                    reweaveRejectionReason(chain, target, e));
            return;
        }
        chains.append(saga.chainId(), fact);
        sagas.save(new WeaverChainSagaState(
                saga.chainId(),
                gameId,
                playerId,
                WeaverChainSagaStatus.OPEN,
                eraIndex.objectiveEras(gameId) == 0 && saga.tapestryProtected(),
                saga.tapestryUsedEra(),
                eraNumber,
                saga.breakGuardEra()));
        publisher.publish(TimelineEventEnvelope.create(
                saga.chainId(),
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainReAnchoredEvent(
                        gameId,
                        eraNumber,
                        saga.chainId(),
                        playerId,
                        fact.discardedEventId(),
                        fact.discardedOutcomeId(),
                        fact.eventId(),
                        fact.outcomeId(),
                        chain.length()),
                clock));
    }

    private static String reweaveRejectionReason(
            WeaverChain chain, OutcomeCoordinate target, InvalidChainLinkException rejection) {
        if (rejection instanceof NoPendingLinkException) {
            return REASON_NO_PENDING_LINK;
        }
        return chain.links().stream().anyMatch(link -> link.eventId().equals(target.eventId()))
                ? REASON_TARGET_ALREADY_LINKED
                : REASON_INVALID_COORDINATE;
    }

    private void publishChainCompleted(UUID gameId, WeaverChainSagaState saga, WeaverChain completed) {
        publisher.publish(TimelineEventEnvelope.create(
                saga.chainId(),
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainCompletedEvent(
                        gameId,
                        completed.links().getLast().eraNumber(),
                        saga.chainId(),
                        saga.playerId(),
                        toEntries(completed.links())),
                clock));
    }

    @Override
    @Transactional
    public boolean protectsPending(UUID gameId, int eraNumber, UUID eventId, UUID outcomeId) {
        publications.lock(gameId);
        return sagas.findOpenByGame(gameId).stream()
                .filter(saga -> isProtectionArmed(saga, eraNumber))
                .anyMatch(saga -> matchesPendingLink(chains.findById(saga.chainId()), eraNumber, eventId, outcomeId));
    }

    @Override
    @Transactional
    public boolean blockAnnihilate(UUID gameId, int eraNumber, UUID targetEventId, UUID targetOutcomeId) {
        publications.lock(gameId);
        if (eraIndex.objectiveEras(gameId) == 0 && tapestryRules.protection() != TapestryProtection.BLOCKS_ERASURE) {
            return false;
        }
        boolean blocked = false;
        for (var saga : sagas.findOpenByGame(gameId)) {
            if (isProtectionArmed(saga, eraNumber)
                    && matchesPendingLink(chains.findById(saga.chainId()), eraNumber, targetEventId, targetOutcomeId)) {
                consumeProtection(saga, gameId, eraNumber, targetEventId, targetOutcomeId, saga.breakGuardEra());
                blocked = true;
            }
        }
        return blocked;
    }

    @Override
    @Transactional
    public void annihilateOutcome(UUID gameId, int eraNumber, UUID targetEventId, UUID targetOutcomeId) {
        publications.lock(gameId);
        for (var saga : sagas.findOpenByGame(gameId)) {
            reactToErasure(saga, gameId, eraNumber, targetEventId, targetOutcomeId);
        }
    }

    private void reactToErasure(WeaverChainSagaState saga, UUID gameId, int eraNumber, UUID eventId, UUID outcomeId) {
        var chain = chains.findById(saga.chainId());
        var pending = chain.pendingLink();
        if (pending != null && pending.eraNumber() < eraNumber) {
            expirePendingLink(gameId, eraNumber, saga, chain);
        }
        if (!matchesPendingLink(chain, eraNumber, eventId, outcomeId)) {
            return;
        }
        if (eraIndex.objectiveEras(gameId) > 0) {
            clearPendingLink(gameId, eraNumber, saga, chain, InvalidationCause.OUTCOME_ANNIHILATED);
            return;
        }
        var protection = tapestryRules.protection();
        boolean protectedNow = isProtectionArmed(saga, eraNumber);
        boolean absorbs = protectedNow && protection == TapestryProtection.ABSORBS;
        boolean chainConflict = paradoxRules.chainConflict();
        if (protectedNow && protection != TapestryProtection.BLOCKS_ERASURE) {
            Integer breakGuard = !absorbs && chainConflict ? Integer.valueOf(eraNumber) : saga.breakGuardEra();
            consumeProtection(saga, gameId, eraNumber, eventId, outcomeId, breakGuard);
        }
        if (absorbs) {
            clearPendingLink(gameId, eraNumber, saga, chain, InvalidationCause.ANNIHILATE_ABSORBED);
        } else if (!chainConflict) {
            clearPendingLink(gameId, eraNumber, saga, chain, InvalidationCause.OUTCOME_ANNIHILATED);
        }
    }

    private static boolean matchesPendingLink(WeaverChain chain, int eraNumber, UUID eventId, UUID outcomeId) {
        var pending = chain.pendingLink();
        return pending != null
                && pending.eraNumber() == eraNumber
                && pending.eventId().equals(eventId)
                && pending.outcomeId().equals(outcomeId);
    }

    private static boolean isProtectionArmed(WeaverChainSagaState saga, int eraNumber) {
        return saga.tapestryProtected() && Integer.valueOf(eraNumber).equals(saga.tapestryUsedEra());
    }

    private void consumeProtection(
            WeaverChainSagaState saga, UUID gameId, int eraNumber, UUID eventId, UUID outcomeId, Integer breakGuard) {
        sagas.save(new WeaverChainSagaState(
                saga.chainId(),
                gameId,
                saga.playerId(),
                WeaverChainSagaStatus.OPEN,
                false,
                saga.tapestryUsedEra(),
                saga.reweaveUsedEra(),
                breakGuard));
        publisher.publish(TimelineEventEnvelope.create(
                saga.chainId(),
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainProtectionConsumedEvent(
                        gameId, eraNumber, saga.chainId(), saga.playerId(), eventId, outcomeId),
                clock));
    }

    @Override
    @Transactional
    public void resolvePendingLink(
            UUID gameId, int eraNumber, UUID eventId, UUID winningOutcomeId, Set<UUID> annihilatedOutcomeIds) {
        publications.lock(gameId);
        for (var saga : sagas.findOpenByGame(gameId)) {
            resolvePendingLinkForSaga(saga, gameId, eraNumber, eventId, winningOutcomeId, annihilatedOutcomeIds);
        }
    }

    /**
     * Erasures processed with Chain Conflict disabled clear the pending link immediately. A pending link that
     * reaches the draw with an erased outcome clears as {@code CHAIN_CONFLICT_CLEARED}. A link whose outcome
     * stayed eligible and lost clears as {@code RESOLVED_DIFFERENTLY}.
     */
    private void resolvePendingLinkForSaga(
            WeaverChainSagaState saga,
            UUID gameId,
            int eraNumber,
            UUID eventId,
            UUID winningOutcomeId,
            Set<UUID> annihilatedOutcomeIds) {
        var chain = chains.findById(saga.chainId());
        var pending = chain.pendingLink();
        if (pending == null || !pending.eventId().equals(eventId)) {
            return;
        }
        if (pending.eraNumber() != eraNumber) {
            if (pending.eraNumber() < eraNumber) {
                expirePendingLink(gameId, eraNumber, saga, chain);
            }
            return;
        }
        if (pending.outcomeId().equals(winningOutcomeId)) {
            confirmPendingLink(gameId, saga);
        } else if (annihilatedOutcomeIds.contains(pending.outcomeId())) {
            clearPendingLink(gameId, eraNumber, saga, chain, InvalidationCause.CHAIN_CONFLICT_CLEARED);
        } else {
            clearPendingLink(gameId, eraNumber, saga, chain, InvalidationCause.RESOLVED_DIFFERENTLY);
        }
    }

    @Override
    @Transactional
    public void expireWinnerlessPendingLink(UUID gameId, int eraNumber, UUID eventId) {
        publications.lock(gameId);
        for (var saga : sagas.findOpenByGame(gameId)) {
            var chain = chains.findById(saga.chainId());
            var pending = chain.pendingLink();
            if (pending == null || !pending.eventId().equals(eventId) || pending.eraNumber() != eraNumber) {
                continue;
            }
            expirePendingLink(gameId, eraNumber, saga, chain);
        }
    }

    @Override
    @Transactional
    public void breakChainOnCascadedParadox(UUID gameId, int eraNumber, UUID eventId, UUID outcomeId, UUID paradoxId) {
        publications.lock(gameId);
        for (var saga : sagas.findOpenByGame(gameId)) {
            breakChainForSaga(saga, gameId, eraNumber, eventId, outcomeId, paradoxId);
        }
    }

    private void breakChainForSaga(
            WeaverChainSagaState saga, UUID gameId, int eraNumber, UUID eventId, UUID outcomeId, UUID paradoxId) {
        var chain = chains.findById(saga.chainId());
        var pending = chain.pendingLink();
        if (pending == null
                || !pending.eventId().equals(eventId)
                || !pending.outcomeId().equals(outcomeId)) {
            return;
        }
        if (pending.eraNumber() != eraNumber) {
            if (pending.eraNumber() < eraNumber) {
                expirePendingLink(gameId, eraNumber, saga, chain);
            }
            return;
        }
        if (Integer.valueOf(eraNumber).equals(saga.breakGuardEra())) {
            // Tapestry protection was consumed against this link this era: the paradox stood, but the chain holds.
            clearPendingLink(gameId, eraNumber, saga, chain, InvalidationCause.CHAIN_CONFLICT_CLEARED);
            return;
        }
        breakChain(saga, gameId, eraNumber, paradoxId, chain);
    }

    private void breakChain(WeaverChainSagaState saga, UUID gameId, int eraNumber, UUID paradoxId, WeaverChain chain) {
        var chainLengthAtBreak = chain.length();
        var broken = chain.breakChain("CHAIN_CONFLICT paradox cascaded unresolved");
        chains.append(saga.chainId(), broken);
        sagas.save(new WeaverChainSagaState(
                saga.chainId(),
                gameId,
                saga.playerId(),
                WeaverChainSagaStatus.BROKEN,
                false,
                saga.tapestryUsedEra(),
                saga.reweaveUsedEra(),
                saga.breakGuardEra()));
        publisher.publish(TimelineEventEnvelope.create(
                saga.chainId(),
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainBrokenEvent(gameId, eraNumber, saga.chainId(), saga.playerId(), paradoxId, chainLengthAtBreak),
                clock));
    }

    /** Confirms the given saga's chain's pending link, publishing {@code ChainLinkAdded} (+ {@code ChainCompleted}). */
    private void confirmPendingLink(UUID gameId, WeaverChainSagaState saga) {
        var chain = chains.findById(saga.chainId());
        var pending = chain.pendingLink();
        var beforeLength = chain.length();
        List<WeaverChainEvent> facts = chain.confirmPendingLink(rules.completionLength());
        chains.appendAll(saga.chainId(), facts);
        var grown = chains.findById(saga.chainId());
        UUID previousLinkEventId =
                beforeLength == 0 ? null : grown.links().get(beforeLength - 1).eventId();
        publisher.publish(TimelineEventEnvelope.create(
                saga.chainId(),
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainLinkAddedEvent(
                        gameId,
                        saga.chainId(),
                        saga.playerId(),
                        pending.eventId(),
                        pending.outcomeId(),
                        grown.length(),
                        previousLinkEventId,
                        pending.eraNumber()),
                clock));
        if (facts.stream().anyMatch(ChainCompleted.class::isInstance)) {
            sagas.save(new WeaverChainSagaState(
                    saga.chainId(),
                    gameId,
                    saga.playerId(),
                    WeaverChainSagaStatus.COMPLETED,
                    false,
                    saga.tapestryUsedEra(),
                    saga.reweaveUsedEra(),
                    saga.breakGuardEra()));
            publishChainCompleted(gameId, saga, grown);
        }
    }

    /** Clears the given saga's chain's pending link, publishing {@code ChainLinkInvalidated} (no penalty). */
    private void clearPendingLink(
            UUID gameId, int eraNumber, WeaverChainSagaState saga, WeaverChain chain, InvalidationCause cause) {
        var fact = chain.clearPendingLink();
        chains.append(saga.chainId(), fact);
        var current = chains.findById(saga.chainId());
        publisher.publish(TimelineEventEnvelope.create(
                saga.chainId(),
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ChainLinkInvalidatedEvent(
                        gameId,
                        eraNumber,
                        saga.chainId(),
                        saga.playerId(),
                        fact.eventId(),
                        fact.outcomeId(),
                        current.length(),
                        cause),
                clock));
    }

    /** Expires a pending prediction and disarms protection armed in its era. */
    private void expirePendingLink(UUID gameId, int eraNumber, WeaverChainSagaState saga, WeaverChain chain) {
        var pendingEra = chain.pendingLink().eraNumber();
        clearPendingLink(gameId, eraNumber, saga, chain, InvalidationCause.NO_WINNER);
        if (saga.tapestryProtected() && Integer.valueOf(pendingEra).equals(saga.tapestryUsedEra())) {
            sagas.save(new WeaverChainSagaState(
                    saga.chainId(),
                    gameId,
                    saga.playerId(),
                    WeaverChainSagaStatus.OPEN,
                    false,
                    saga.tapestryUsedEra(),
                    saga.reweaveUsedEra(),
                    saga.breakGuardEra()));
        }
    }

    @Override
    @Transactional
    public void endGame(UUID gameId) {
        publications.lock(gameId);
        for (var saga : sagas.findOpenByGame(gameId)) {
            var chain = chains.findById(saga.chainId());
            if (chain.pendingLink() != null) {
                clearPendingLink(gameId, chain.pendingLink().eraNumber(), saga, chain, InvalidationCause.GAME_ENDED);
            }
            sagas.save(new WeaverChainSagaState(
                    saga.chainId(),
                    gameId,
                    saga.playerId(),
                    WeaverChainSagaStatus.ENDED,
                    false,
                    saga.tapestryUsedEra(),
                    saga.reweaveUsedEra(),
                    saga.breakGuardEra()));
        }
    }

    private static List<ChainCompletedEvent.ChainLinkEntry> toEntries(List<ChainLink> links) {
        return links.stream()
                .map(link -> new ChainCompletedEvent.ChainLinkEntry(link.eventId(), link.outcomeId(), link.eraNumber()))
                .toList();
    }

    private void publishThreadRejected(
            UUID gameId, int eraNumber, UUID chainId, UUID playerId, OutcomeCoordinate coordinate, String reason) {
        publisher.publish(TimelineEventEnvelope.create(
                chainId == null ? playerId : chainId,
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new ThreadRejectedEvent(
                        gameId, eraNumber, chainId, playerId, coordinate.eventId(), coordinate.outcomeId(), reason),
                clock));
    }

    private void publishSpecialRejected(
            UUID gameId,
            int eraNumber,
            UUID playerId,
            String specialAction,
            UUID chainId,
            OutcomeCoordinate target,
            String reason) {
        publisher.publish(TimelineEventEnvelope.create(
                chainId == null ? playerId : chainId,
                AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new SpecialRejectedEvent(
                        gameId,
                        eraNumber,
                        playerId,
                        specialAction,
                        chainId,
                        target.eventId(),
                        target.outcomeId(),
                        reason),
                clock));
    }

    /** A (possibly unvalidated, possibly null) event/outcome pair — reduces the parameter count of the
     * rejection-publishing helpers shared by THREAD, TAPESTRY and REWEAVE. */
    private record OutcomeCoordinate(UUID eventId, UUID outcomeId) {
        private static final OutcomeCoordinate NONE = new OutcomeCoordinate(null, null);
    }
}
