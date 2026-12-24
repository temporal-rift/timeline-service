package io.github.temporalrift.timeline.application.command;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.application.port.in.ReplayRoundActionsUseCase;
import io.github.temporalrift.timeline.application.port.in.ResolveEraUseCase;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.event.AdjustedBandsPublished;
import io.github.temporalrift.timeline.domain.event.AnnihilationResolved;
import io.github.temporalrift.timeline.domain.event.CorruptInversionConfirmed;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.MimicCopyResolved;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.ProbabilityStateRevealed;
import io.github.temporalrift.timeline.domain.event.ResolutionFailed;
import io.github.temporalrift.timeline.domain.event.RoundResolutionSettled;
import io.github.temporalrift.timeline.domain.event.SpecialRejectedEvent;
import io.github.temporalrift.timeline.domain.event.ThreadRejectedEvent;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.futureevent.CardGrade;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions;
import io.github.temporalrift.timeline.domain.futureevent.ErasureRedistribution;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.FutureEventNotFoundException;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.futureevent.ProbabilityBand;
import io.github.temporalrift.timeline.domain.futureevent.ProbabilityShift;
import io.github.temporalrift.timeline.domain.futureevent.RevisionReplay;
import io.github.temporalrift.timeline.domain.futureevent.SimultaneousShift;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.FactionBetWindowRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ForesightRulesPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityBandRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityRulesPort;
import io.github.temporalrift.timeline.domain.port.out.ProcessedEventPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ForesightMode;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;
import io.github.temporalrift.timeline.domain.port.out.ScanEntitlementPort;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.ThreadStatus;

/**
 * Replays one round's buffered actions in strict priority-tier order: {@code NULLIFY -> (Round 1) MOMENTUM -> SEAL ->
 * TAPESTRY -> FORESIGHT writing -> ANNIHILATE -> CASCADE -> REWEAVE -> THREAD -> CORRUPT -> MIMIC -> AMPLIFY ->
 * remaining cards}, all in
 * one in-process pass. The remaining cards, MIMIC copies, and accepted THREAD shifts resolve simultaneously per
 * event, so no result depends on submission timestamp. Every player-targeted
 * correlation ({@code NULLIFY}, {@code AMPLIFY}, {@code REDIRECT}, and {@code CORRUPT}) is resolved once up front from
 * the complete round buffer.
 */
@Service
class ReplayRoundActionsCommandHandler implements ReplayRoundActionsUseCase {

    private static final Logger log = LoggerFactory.getLogger(ReplayRoundActionsCommandHandler.class);

    private static final String FUTURE_EVENT_AGGREGATE_TYPE = "FutureEvent";
    private static final String ERA_AGGREGATE_TYPE = "Era";

    private static final String CARD_TYPE_PUSH = "PUSH";
    private static final String CARD_TYPE_SUPPRESS = "SUPPRESS";
    private static final String CARD_TYPE_SWING = "SWING";
    private static final String CARD_TYPE_COLLIDE = "COLLIDE";
    private static final String CARD_TYPE_REDIRECT = "REDIRECT";
    private static final String CARD_TYPE_STALL = "STALL";

    private static final String SPECIAL_ACTION_MIMIC = "MIMIC";
    private static final String SPECIAL_ACTION_CASCADE = "CASCADE";
    private static final String SPECIAL_ACTION_ANNIHILATE = "ANNIHILATE";
    private static final String SPECIAL_ACTION_MOMENTUM = "MOMENTUM";
    private static final String SPECIAL_ACTION_RALLY = "RALLY";
    private static final String SPECIAL_ACTION_TAPESTRY = "TAPESTRY";
    private static final String SPECIAL_ACTION_REWEAVE = "REWEAVE";
    private static final String SPECIAL_ACTION_THREAD = "THREAD";
    private static final String SPECIAL_ACTION_FORESIGHT = "FORESIGHT";

    /**
     * A round's actions resolve simultaneously, so submission time and transport ids never order them. A declaration
     * is made in the window before Round 1, so it precedes its declarer's Round 1 action; the rest follow identities.
     */
    private static final Comparator<BufferedAction> SIMULTANEOUS_ORDER = Comparator.comparing(
                    (BufferedAction action) -> !isDeclaration(action))
            .thenComparing(BufferedAction::playerId)
            .thenComparing(BufferedAction::kind)
            .thenComparing(BufferedAction::cardType, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(BufferedAction::specialAction, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(BufferedAction::cardInstanceId, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(BufferedAction::targetEventId, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(BufferedAction::targetOutcomeId, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(BufferedAction::targetPlayerId, Comparator.nullsFirst(Comparator.naturalOrder()));

    /** Eligible for AMPLIFY's doubling and NULLIFY's cancellation like any other remaining-tier card. */
    private static final Set<String> AMPLIFIABLE_SHIFTER_TYPES =
            Set.of(CARD_TYPE_PUSH, CARD_TYPE_SUPPRESS, CARD_TYPE_SWING, CARD_TYPE_COLLIDE);

    /** REDIRECT applies only to directional shifts; COLLIDE equalizes a pair and has no destination to retarget. */
    private static final Set<String> REDIRECTABLE_SHIFTER_TYPES =
            Set.of(CARD_TYPE_PUSH, CARD_TYPE_SUPPRESS, CARD_TYPE_SWING);

    /** CORRUPT correlates only to these — COLLIDE is never invertible by it. */
    private static final Set<String> CORRUPT_INVERTIBLE_TYPES =
            Set.of(CARD_TYPE_PUSH, CARD_TYPE_SUPPRESS, CARD_TYPE_SWING);

    /**
     * MIMIC correlates only to inward transfers — a {@code PUSH} targeting the named outcome, or a {@code SWING}
     * whose destination is the named outcome. This is the same destination-based eligibility Rally uses: a
     * {@code SUPPRESS} has no destination outcome (it moves weight away), and a {@code SWING} away from the named
     * outcome never qualifies, so a Mimic always raises what it names or does nothing.
     */
    private static final Set<String> DIRECT_TRANSFER_TYPES = Set.of(CARD_TYPE_PUSH, CARD_TYPE_SWING);

    private final RoundActionBufferPort buffer;
    private static final int FINAL_ROUND = 3;
    private final ResolveEraUseCase resolveEra;
    private final RoundHandoffPort handoffs;
    private final ProcessedEventPort processedEvents;
    private final FutureEventRepository futureEvents;
    private final FutureEventEraIndexPort eraIndex;
    private final ScanEntitlementPort scanEntitlements;
    private final CascadeCarryForwardPort cascadeCarryForward;
    private final ProbabilityRulesPort rules;
    private final ProbabilityBandRulesPort bandRules;
    private final ForesightRulesPort foresightRules;
    private final FactionBetWindowRulesPort factionBetWindow;
    private final TimelineEventPublisher publisher;
    private final WeaverChainSagaUseCase weaverChainSaga;
    private final Clock clock;

    ReplayRoundActionsCommandHandler(
            RoundActionBufferPort buffer,
            RoundHandoffPort handoffs,
            ResolveEraUseCase resolveEra,
            ProcessedEventPort processedEvents,
            FutureEventRepository futureEvents,
            FutureEventEraIndexPort eraIndex,
            ScanEntitlementPort scanEntitlements,
            CascadeCarryForwardPort cascadeCarryForward,
            ProbabilityRulesPort rules,
            ProbabilityBandRulesPort bandRules,
            ForesightRulesPort foresightRules,
            FactionBetWindowRulesPort factionBetWindow,
            TimelineEventPublisher publisher,
            WeaverChainSagaUseCase weaverChainSaga,
            Clock clock) {
        this.buffer = buffer;
        this.handoffs = handoffs;
        this.resolveEra = resolveEra;
        this.processedEvents = processedEvents;
        this.futureEvents = futureEvents;
        this.eraIndex = eraIndex;
        this.scanEntitlements = scanEntitlements;
        this.cascadeCarryForward = cascadeCarryForward;
        this.rules = rules;
        this.bandRules = bandRules;
        this.foresightRules = foresightRules;
        this.factionBetWindow = factionBetWindow;
        this.publisher = publisher;
        this.weaverChainSaga = weaverChainSaga;
        this.clock = clock;
    }

    @Override
    @Transactional
    public void retireThrough(UUID gameId, int eraNumber) {
        handoffs.retireThrough(gameId, eraNumber);
    }

    @Override
    @Transactional
    public void selectTwoSlot(UUID gameId) {
        handoffs.selectTwoSlot(gameId);
    }

    @Override
    @Transactional
    public void receive(Coordinate coordinate, FrozenRound input) {
        advance(coordinate, state -> state.receive(input));
    }

    @Override
    @Transactional
    public void requestResolution(UUID gameId, int eraNumber) {
        if (handoffs.isTwoSlot(gameId) || eraIndex.objectiveEras(gameId) > 0) {
            advance(new Coordinate(gameId, eraNumber, FINAL_ROUND), Handoff::requestResolution);
        } else {
            advanceSingleSlot(new Coordinate(gameId, eraNumber, FINAL_ROUND), Handoff::requestResolution);
        }
    }

    private void advance(Coordinate coordinate, UnaryOperator<Handoff> transition) {
        var current = handoffs.lock(coordinate);
        var next = transition.apply(current);
        if (next.equals(current)) {
            return;
        }
        int maxEras = next.ready() ? eraIndex.objectiveEras(coordinate.gameId()) : 0;
        if (maxEras > 0) {
            requireObjectiveRound(coordinate, next.input(), maxEras);
            if (coordinate.roundNumber() > 1
                    && !handoffs.lock(new Coordinate(
                                    coordinate.gameId(), coordinate.eraNumber(), coordinate.roundNumber() - 1))
                            .settled()) {
                handoffs.save(coordinate, next);
                return;
            }
        }
        finishRound(coordinate, next, maxEras > 0 ? ReplayMode.OBJECTIVE : ReplayMode.TWO_SLOT);
        if (maxEras > 0) {
            drainReadyRounds(coordinate, maxEras);
        }
    }

    /** The game lock covers all rounds. A restricted delivery can lag several public closes. */
    private void drainReadyRounds(Coordinate settled, int maxEras) {
        for (int round = settled.roundNumber() + 1; round <= FINAL_ROUND; round++) {
            var key = new Coordinate(settled.gameId(), settled.eraNumber(), round);
            var pending = handoffs.lock(key);
            if (!pending.ready()) {
                return;
            }
            requireObjectiveRound(key, pending.input(), maxEras);
            finishRound(key, pending, ReplayMode.OBJECTIVE);
        }
    }

    private void finishRound(Coordinate coordinate, Handoff next, ReplayMode mode) {
        if (next.ready()) {
            var gameId = coordinate.gameId();
            settle(gameId, coordinate.eraNumber(), coordinate.roundNumber(), next.input(), mode);
            publisher.publish(TimelineEventEnvelope.create(
                    gameId,
                    ERA_AGGREGATE_TYPE,
                    gameId,
                    TimelineEventEnvelope.SCHEMA_VERSION_V1,
                    new RoundResolutionSettled(gameId, coordinate.eraNumber(), coordinate.roundNumber()),
                    clock));
            next = next.finish();
        }
        handoffs.save(coordinate, next);
        // Either arrival can complete the pair. Both transitions hold the same round lock.
        if (next.settled() && next.resolutionRequested()) {
            resolveEra.resolve(coordinate.gameId(), coordinate.eraNumber());
        }
    }

    @Override
    @Transactional
    public void replay(UUID gameId, int eraNumber, int roundNumber) {
        if (handoffs.isTwoSlot(gameId) || eraIndex.objectiveEras(gameId) > 0) {
            advance(new Coordinate(gameId, eraNumber, roundNumber), Handoff::close);
            return;
        }
        advanceSingleSlot(new Coordinate(gameId, eraNumber, roundNumber), Handoff::close);
    }

    /** The game lock protects the entire drain, including a request that arrived before any close. */
    private void advanceSingleSlot(Coordinate key, UnaryOperator<Handoff> transition) {
        var current = handoffs.lock(key);
        var next = transition.apply(current);
        if (next.equals(current)) {
            return;
        }
        handoffs.save(key, next);
        for (int round = 1; round <= FINAL_ROUND; round++) {
            var coordinate = new Coordinate(key.gameId(), key.eraNumber(), round);
            var state = round == key.roundNumber() ? next : handoffs.lock(coordinate);
            if (!state.closed()) {
                return;
            }
            if (!state.settled()) {
                replaySingleSlot(coordinate);
                handoffs.save(coordinate, state.finish());
            }
            if (round == FINAL_ROUND && state.resolutionRequested()) {
                resolveEra.resolve(key.gameId(), key.eraNumber());
            }
        }
    }

    private void replaySingleSlot(Coordinate coordinate) {
        if (!processedEvents.claim(coordinate.replayId(), Coordinate.REPLAY_CONSUMER)) {
            return;
        }
        var gameId = coordinate.gameId();
        int eraNumber = coordinate.eraNumber();
        int roundNumber = coordinate.roundNumber();
        var actions = buffer.findByRound(gameId, eraNumber, roundNumber).stream()
                .sorted(SIMULTANEOUS_ORDER)
                .toList();
        settle(
                gameId,
                eraNumber,
                roundNumber,
                new FrozenRound(actions, computeNullifyCancellations(actions, indexActionsByPlayer(actions))),
                ReplayMode.SINGLE_SLOT);
    }

    private enum ReplayMode {
        SINGLE_SLOT,
        TWO_SLOT,
        OBJECTIVE
    }

    private void requireObjectiveRound(Coordinate coordinate, FrozenRound input, int maxEras) {
        int era = coordinate.eraNumber();
        int round = coordinate.roundNumber();
        var gameId = coordinate.gameId();
        var opening =
                eraIndex.opening(gameId, era).orElseThrow(() -> new IllegalStateException("Missing objective opening"));
        var active = opening.events().stream()
                .map(EraOpeningPublished.Event::eventId)
                .collect(Collectors.toSet());
        if (era > maxEras || round < 1 || round > FINAL_ROUND) {
            throw new IllegalArgumentException("Invalid objective round");
        }
        validateDenialWindow(input, round, era == maxEras);
        validateForesightWindow(input, round, era == maxEras);
        for (var action : input.actions()) {
            if ((action.targetEventId() != null && !active.contains(action.targetEventId()))
                    || !active.containsAll(action.targetEventIds())) {
                throw new IllegalArgumentException("Target outside the active era");
            }
        }
    }

    private static void validateForesightWindow(FrozenRound input, int round, boolean finalEra) {
        for (var action : input.actions()) {
            if (!isSpecial(action, SPECIAL_ACTION_FORESIGHT)) {
                continue;
            }
            var mode = action.foresightMode();
            if (mode == null || !mode.allowedIn(round, finalEra)) {
                throw new IllegalArgumentException("Invalid Foresight mode for objective round");
            }
        }
    }

    private static void validateDenialWindow(FrozenRound input, int round, boolean finalEra) {
        var stalledBy = input.actions().stream()
                .filter(action -> isCardType(action, CARD_TYPE_STALL))
                .map(BufferedAction::playerId)
                .collect(Collectors.toSet());
        if (!stalledBy.isEmpty() && (round == FINAL_ROUND || finalEra)) {
            throw new IllegalArgumentException("Stall outside early window");
        }
        for (var action : input.actions()) {

            if (isSpecial(action, SPECIAL_ACTION_ANNIHILATE) && (round != 2 || stalledBy.contains(action.playerId()))) {
                throw new IllegalArgumentException("Invalid Annihilate plan");
            }
            if (round == FINAL_ROUND
                    && (isSpecial(action, SPECIAL_ACTION_THREAD) || isSpecial(action, SPECIAL_ACTION_REWEAVE))) {
                throw new IllegalArgumentException("Connection movement outside early window");
            }
            if (finalEra && isSpecial(action, SPECIAL_ACTION_CASCADE)) {
                throw new IllegalArgumentException("Final era has no carry");
            }
        }
    }

    private void settle(UUID gameId, int eraNumber, int roundNumber, FrozenRound input, ReplayMode mode) {
        var events = new ReplayEvents(mode);
        if (!input.actions().isEmpty()) {
            replayActions(gameId, eraNumber, roundNumber, input, events, mode);
        } else if (mode == ReplayMode.OBJECTIVE && roundNumber == FINAL_ROUND) {
            events.prepareComparison(new Coordinate(gameId, eraNumber, roundNumber), input);
        }
        if (mode == ReplayMode.OBJECTIVE) {
            events.saveContributions(gameId, eraNumber);
        }
        // Every round close republishes current state for entitlements earned in an earlier round, including a
        // round with no buffered actions at all.
        publishScanReveals(gameId, eraNumber, roundNumber, events);
        if (roundNumber == 2) {
            publishBandedProbability(gameId, eraNumber, events);
        }
        publisher.roundReplayed(gameId, eraNumber, roundNumber);
    }

    private List<BufferedAction> resolveBeforeShifts(
            Coordinate coordinate,
            List<BufferedAction> submitted,
            List<BufferedAction> sorted,
            Set<UUID> cancelled,
            ReplayEvents events) {
        var gameId = coordinate.gameId();
        int eraNumber = coordinate.eraNumber();
        int roundNumber = coordinate.roundNumber();
        var mode = events.mode;
        if (mode == ReplayMode.OBJECTIVE) {
            events.connections = eraIndex.connections(gameId, eraNumber)
                    .orElseThrow(() -> new IllegalStateException("Missing Weaver state during round replay"));
            submitted.stream()
                    .filter(action -> isSpecial(action, SPECIAL_ACTION_ANNIHILATE) && !sorted.contains(action))
                    .forEach(action ->
                            events.removal(action, null, cancelled.contains(action.envelopeEventId()), false));
        }
        var original = events.connections;
        if (mode == ReplayMode.OBJECTIVE && roundNumber == 1) {
            submitted.stream()
                    .filter(ReplayRoundActionsCommandHandler::isDeclaration)
                    .forEach(action ->
                            events.campaign(coordinate, action, cancelled.contains(action.envelopeEventId())));
        }
        if (roundNumber == 1) {
            applyTier(
                    sorted,
                    cancelled,
                    action -> isSpecial(action, SPECIAL_ACTION_MOMENTUM),
                    action -> applyMomentumBonus(action, events));
        }
        applyTier(sorted, cancelled, action -> isSpecial(action, "SEAL"), action -> applySeal(action, events));
        // A same-round Tapestry must already be armed when Annihilate reaches the pending outcome.
        applyTier(sorted, cancelled, action -> isSpecial(action, SPECIAL_ACTION_TAPESTRY), action -> {
            if (mode == ReplayMode.OBJECTIVE) {
                events.armTapestry(coordinate, action);
            } else {
                weaverChainSaga.playTapestry(gameId, eraNumber, action.playerId());
            }
        });
        // Written before ANNIHILATE so a same-round Annihilate routes weight to a same-round writing.
        applyTier(
                sorted,
                cancelled,
                action -> isSpecial(action, SPECIAL_ACTION_FORESIGHT),
                action -> applyForesightWriting(gameId, eraNumber, roundNumber, action, events));
        if (mode == ReplayMode.OBJECTIVE && roundNumber < FINAL_ROUND) {
            applyTier(
                    sorted,
                    cancelled,
                    action -> isSpecial(action, "FULFILLMENT"),
                    action -> armFulfillment(gameId, eraNumber, roundNumber, action, events));
        }
        applyAnnihilateTier(gameId, eraNumber, roundNumber, sorted, cancelled, events);
        applyCascadeTier(gameId, eraNumber, sorted, cancelled, events);
        List<BufferedAction> acceptedThreads;
        if (mode == ReplayMode.OBJECTIVE) {
            acceptedThreads = events.moveConnections(coordinate, submitted, cancelled);
            new ConnectionSettlement(eraIndex, publisher, clock).save(gameId, eraNumber, original, events.connections);
        } else {
            // Judged after ANNIHILATE: both need a live target, and a Reweave escapes a same-round Annihilate.
            applyTier(
                    sorted,
                    cancelled,
                    action -> isSpecial(action, SPECIAL_ACTION_REWEAVE),
                    action -> weaverChainSaga.playReweave(
                            gameId, eraNumber, action.playerId(), action.targetEventId(), action.targetOutcomeId()));
            acceptedThreads = resolveAcceptedThreads(gameId, eraNumber, sorted, cancelled);
            events.removals.forEach(action -> weaverChainSaga.annihilateOutcome(
                    gameId, eraNumber, action.targetEventId(), action.targetOutcomeId()));
        }
        return acceptedThreads;
    }

    private void replayActions(
            UUID gameId, int eraNumber, int roundNumber, FrozenRound input, ReplayEvents events, ReplayMode mode) {
        var submitted = input.actions().stream().sorted(SIMULTANEOUS_ORDER).toList();
        var byEnvelopeId =
                submitted.stream().collect(Collectors.toMap(BufferedAction::envelopeEventId, Function.identity()));
        var cancelled = input.cancelled();
        var sorted = excludeStalledTargets(submitted, cancelled, events);
        var eligibleActionByPlayer = indexActionsByPlayer(
                mode == ReplayMode.SINGLE_SLOT
                        ? sorted
                        : sorted.stream()
                                .filter(action -> action.kind() == ActionKind.CARD_PLAYED)
                                .toList());

        var acceptedThreads = resolveBeforeShifts(
                new Coordinate(gameId, eraNumber, roundNumber), submitted, sorted, cancelled, events);
        if (mode == ReplayMode.OBJECTIVE) {
            events.prepareComparison(new Coordinate(gameId, eraNumber, roundNumber), input);
        }

        var corruptTargets = resolveCorruptTargets(sorted, cancelled);
        var amplifyMultipliers = resolveAmplifyMultipliers(sorted, eligibleActionByPlayer, cancelled);
        var redirectedActions = resolveRedirectedActions(sorted, eligibleActionByPlayer, cancelled);
        // Defensive, not just relying on the producer-side invariant that RALLY is only ever buffered into
        // round 1 — even if a RALLY entry somehow reached another round's buffer, it would not be consulted.
        var rallies = new Rallies(roundNumber == 1 ? resolveRallies(sorted, cancelled) : List.of(), mode);

        var effectsByEvent = new LinkedHashMap<UUID, List<RoundEffect>>();
        for (var thread : acceptedThreads) {
            var effect = threadEffect(thread, rallies);
            if (effect.isEmpty()) {
                continue;
            }
            events.find(thread.targetEventId())
                    .ifPresent(_ -> effectsByEvent
                            .computeIfAbsent(thread.targetEventId(), _ -> new ArrayList<>())
                            .add(effect.get()));
        }
        for (var action : sorted) {
            if (!isLiveShifter(action, cancelled)) {
                continue;
            }
            events.find(action.targetEventId())
                    .ifPresent(futureEvent -> effectsByEvent
                            .computeIfAbsent(action.targetEventId(), _ -> new ArrayList<>())
                            .add(shifterEffect(
                                    action,
                                    futureEvent,
                                    corruptTargets.containsKey(action.envelopeEventId()),
                                    amplifyMultipliers.getOrDefault(action.envelopeEventId(), 1.0),
                                    redirectedActions.contains(action.envelopeEventId()),
                                    rallies)));
        }
        var mimics = applyMimics(gameId, submitted, cancelled, events, byEnvelopeId, effectsByEvent, rallies);

        var tookEffectEnvelopeIds = new HashSet<UUID>();
        var round = new Coordinate(gameId, eraNumber, roundNumber);
        effectsByEvent.forEach((eventId, effects) -> events.find(eventId)
                .ifPresent(futureEvent ->
                        events.applyPhase(round, futureEvent, effects, byEnvelopeId, tookEffectEnvelopeIds)));
        if (events.comparison != null) {
            events.compareShifts(gameId, sorted, byEnvelopeId, effectsByEvent, rallies, cancelled);
        }

        applyTier(
                sorted,
                cancelled,
                action -> isCardType(action, CARD_TYPE_STALL),
                action -> applyStall(gameId, eraNumber, action, events));

        publishCorruptConfirmations(
                gameId, eraNumber, roundNumber, byEnvelopeId, corruptTargets, tookEffectEnvelopeIds);
        publishMimicResults(gameId, eraNumber, roundNumber, mimics, tookEffectEnvelopeIds);

        validateSums(gameId, eraNumber, events);

        resolveScanEntitlements(gameId, eraNumber, sorted, cancelled, events);
    }

    /** Capture the earlier-round lock before any tier runs; a same-round Stall must not suppress its peers. */
    private List<BufferedAction> excludeStalledTargets(
            List<BufferedAction> submitted, Set<UUID> cancelled, ReplayEvents events) {
        var stalledEventIds = submitted.stream()
                .filter(action -> !cancelled.contains(action.envelopeEventId()) && !isCardType(action, "SCAN"))
                // Every effective Mimic copies a live transfer on the same event, which supplies its lookup.
                .filter(action -> !isSpecial(action, SPECIAL_ACTION_MIMIC))
                .map(BufferedAction::targetEventId)
                .filter(Objects::nonNull)
                .distinct()
                .map(events::find)
                .flatMap(Optional::stream)
                .filter(FutureEvent::stalled)
                .map(FutureEvent::id)
                .collect(Collectors.toSet());
        return submitted.stream()
                .filter(action -> isCardType(action, "SCAN") || !stalledEventIds.contains(action.targetEventId()))
                .toList();
    }

    /**
     * Records one durable entitlement per non-nullified SCAN's still-active selected event, using the final
     * post-round state every other effect in this round has already been applied against — resolving NULLIFY
     * and every modifier first means a same-round-nullified SCAN, or a target stalled/resolved by this same
     * round's final effective actions, records nothing.
     */
    private void resolveScanEntitlements(
            UUID gameId, int eraNumber, List<BufferedAction> sorted, Set<UUID> cancelled, ReplayEvents events) {
        for (var scan : sorted) {
            if (!isCardType(scan, "SCAN") || cancelled.contains(scan.envelopeEventId())) {
                continue;
            }
            for (var eventId : effectiveScanTargets(scan)) {
                events.find(eventId).ifPresent(futureEvent -> {
                    if (!futureEvent.stalled() && !futureEvent.resolved()) {
                        scanEntitlements.upsert(gameId, eraNumber, scan.playerId(), eventId);
                    }
                });
            }
        }
    }

    /** The 1-3 event ids a list-mode SCAN selected, or the single id a scalar-mode SCAN targeted. */
    private static List<UUID> effectiveScanTargets(BufferedAction scan) {
        if (!scan.targetEventIds().isEmpty()) {
            return scan.targetEventIds();
        }
        return scan.targetEventId() != null ? List.of(scan.targetEventId()) : List.of();
    }

    /**
     * Republishes every active SCAN entitlement's current exact outcome state, addressed only to its player.
     * Runs at every round close, including one with no buffered actions, so a live entitlement from an earlier
     * round keeps revealing. An entitlement whose event has since stalled or resolved is silently skipped rather
     * than deleted — {@code EraEnded}/{@code GameEnded} own cleanup.
     */
    private void publishScanReveals(UUID gameId, int eraNumber, int roundNumber, ReplayEvents events) {
        for (var entitlement : scanEntitlements.findByGameAndEra(gameId, eraNumber)) {
            events.find(entitlement.eventId()).ifPresent(futureEvent -> {
                if (futureEvent.stalled() || futureEvent.resolved()) {
                    return;
                }
                publisher.publish(TimelineEventEnvelope.create(
                        entitlement.eventId(),
                        FUTURE_EVENT_AGGREGATE_TYPE,
                        gameId,
                        TimelineEventEnvelope.SCHEMA_VERSION_V1,
                        new ProbabilityStateRevealed(
                                gameId,
                                eraNumber,
                                roundNumber,
                                entitlement.playerId(),
                                entitlement.eventId(),
                                toRevealedOutcomeStates(futureEvent)),
                        clock));
            });
        }
    }

    private static List<ProbabilityStateRevealed.OutcomeState> toRevealedOutcomeStates(FutureEvent futureEvent) {
        return futureEvent.outcomes().stream()
                .map(outcome -> new ProbabilityStateRevealed.OutcomeState(
                        outcome.outcomeId(), outcome.probability(), outcome.annihilated(), outcome.sealed()))
                .toList();
    }

    /**
     * After Round 2's priority-ordered replay completes, band every active
     * (non-stalled, non-resolved) {@code FutureEvent}'s outcomes from the fully-applied replayed state, superseding
     * the game-owned preview for the same game and era.
     */
    private void publishBandedProbability(UUID gameId, int eraNumber, ReplayEvents events) {
        var eventStates = eraIndex.findByGameIdAndEraNumber(gameId, eraNumber).stream()
                .map(indexed -> events.get(indexed.eventId()))
                .filter(futureEvent -> !futureEvent.stalled() && !futureEvent.resolved())
                .map(this::toBandedEventState)
                .toList();
        publisher.publish(TimelineEventEnvelope.create(
                gameId,
                ERA_AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new AdjustedBandsPublished(gameId, eraNumber, eventStates),
                clock));
    }

    private AdjustedBandsPublished.EventState toBandedEventState(FutureEvent futureEvent) {
        var outcomes = futureEvent.outcomes().stream()
                .map(outcome -> new AdjustedBandsPublished.OutcomeState(
                        outcome.outcomeId(),
                        ProbabilityBand.of(outcome.probability(), bandRules.bandLowMax(), bandRules.bandMediumMax())))
                .toList();
        return new AdjustedBandsPublished.EventState(futureEvent.id(), outcomes);
    }

    private static Map<UUID, BufferedAction> indexActionsByPlayer(List<BufferedAction> sorted) {
        var byPlayerId = new LinkedHashMap<UUID, BufferedAction>();
        for (var action : sorted) {
            byPlayerId.putIfAbsent(action.playerId(), action);
        }
        return byPlayerId;
    }

    /** Every NULLIFY contributes all named targets simultaneously, including mutually-targeting NULLIFY cards. */
    private static Set<UUID> computeNullifyCancellations(
            List<BufferedAction> sorted, Map<UUID, BufferedAction> byPlayerId) {
        var cancelled = new LinkedHashSet<UUID>();
        for (var nullify : sorted) {
            if (isCardType(nullify, "NULLIFY")) {
                for (var targetPlayerId : nullify.targetPlayerIds()) {
                    var target = byPlayerId.get(targetPlayerId);
                    if (target != null) {
                        cancelled.add(target.envelopeEventId());
                    }
                }
            }
        }
        return cancelled;
    }

    private static void applyTier(
            List<BufferedAction> sorted,
            Set<UUID> cancelled,
            Predicate<BufferedAction> matches,
            Consumer<BufferedAction> apply) {
        for (var action : sorted) {
            if (matches.test(action) && !cancelled.contains(action.envelopeEventId())) {
                apply.accept(action);
            }
        }
    }

    /**
     * Nothing reads or changes current-era weights before Round 1 replays, so this still lands on declaration-time
     * weights while letting a Round 1 NULLIFY naming the declarer skip it instead of reversing it.
     */
    private void applyMomentumBonus(BufferedAction action, ReplayEvents events) {
        events.find(action.targetEventId()).ifPresent(futureEvent -> {
            events.trackEarlyShift(action.targetEventId());
            futureEvents.append(
                    action.targetEventId(),
                    futureEvent.applyShift(
                            new ProbabilityShift.Push(action.targetOutcomeId()),
                            rules.momentumBonus(),
                            rules.probabilityFloor(),
                            rules.probabilityCeiling()));
        });
    }

    private void applySeal(BufferedAction action, ReplayEvents events) {
        events.find(action.targetEventId())
                .ifPresent(futureEvent ->
                        futureEvents.append(action.targetEventId(), futureEvent.sealOutcome(action.targetOutcomeId())));
    }

    private void applyForesightWriting(
            UUID gameId, int eraNumber, int roundNumber, BufferedAction action, ReplayEvents events) {
        if (events.mode == ReplayMode.OBJECTIVE) {
            applyObjectiveForesight(gameId, eraNumber, roundNumber, action, events);
            return;
        }
        if (action.targetEventId() == null || action.targetOutcomeId() == null) {
            return;
        }
        if (roundNumber > factionBetWindow.factionBetLatestRound()) {
            return;
        }
        var target = events.find(action.targetEventId());
        if (target.isEmpty() || target.get().writtenOutcome().isPresent()) {
            return;
        }
        if (writingsThisEra(gameId, eraNumber, events) >= foresightRules.writingsPerEra()) {
            return;
        }
        target.get()
                .writeOutcome(action.targetOutcomeId(), roundNumber)
                .ifPresent(written -> futureEvents.append(action.targetEventId(), written));
    }

    private void applyObjectiveForesight(
            UUID gameId, int eraNumber, int roundNumber, BufferedAction action, ReplayEvents events) {
        if (roundNumber >= FINAL_ROUND || action.foresightMode() == null) {
            return;
        }
        var prophet = new ProphetWriting(eraIndex, futureEvents, publisher, clock);
        if (action.foresightMode() == ForesightMode.RESERVE && roundNumber == 2 && action.reservation() != null) {
            prophet.reserve(
                    gameId,
                    eraNumber,
                    action.playerId(),
                    action.reservation().catalogEventId(),
                    action.reservation().catalogOutcomeIndex());
        } else if ((action.foresightMode() == ForesightMode.WRITE
                        || action.foresightMode() == ForesightMode.WRITE_AND_PREVIEW)
                && action.targetEventId() != null
                && action.targetOutcomeId() != null) {
            events.find(action.targetEventId())
                    .ifPresent(event -> prophet.write(
                            gameId, eraNumber, roundNumber, action.playerId(), event, action.targetOutcomeId()));
        }
    }

    private void armFulfillment(UUID gameId, int era, int round, BufferedAction action, ReplayEvents events) {
        eraIndex.writing(gameId, era)
                .filter(writing -> !writing.voided()
                        && writing.playerId().equals(action.playerId())
                        && writing.highMinimum() == null)
                .filter(writing -> writing.eventId().equals(action.targetEventId()))
                .filter(writing -> events.find(writing.eventId())
                        .filter(event -> event.isEligible(writing.outcomeId()) && !event.stalled())
                        .flatMap(FutureEvent::writtenOutcome)
                        .filter(written -> written.roundNumber() < round)
                        .isPresent())
                .ifPresent(writing -> eraIndex.saveWriting(
                        gameId,
                        era,
                        new Writing(
                                writing.playerId(),
                                writing.eventId(),
                                writing.outcomeId(),
                                bandRules.bandMediumMax() + 1)));
    }

    private long writingsThisEra(UUID gameId, int eraNumber, ReplayEvents events) {
        return eraIndex.findByGameIdAndEraNumber(gameId, eraNumber).stream()
                .map(indexed -> events.find(indexed.eventId()))
                .flatMap(Optional::stream)
                .filter(futureEvent -> futureEvent.writtenOutcome().isPresent())
                .count();
    }

    /**
     * Applies the still-live ANNIHILATEs, judging each event's together, then notifies the Weaver chain saga so any
     * chain link on the removed outcome is invalidated (or TAPESTRY-consumed). Runs here — not at
     * SpecialActionPlayed consumption — so a NULLIFY-cancelled ANNIHILATE never invalidates a chain.
     * An ANNIHILATE whose weight the remaining eligible outcomes cannot hold within the probability bounds is
     * rejected privately instead: no fact is appended, the Weaver saga is not notified, and the actor spends
     * nothing. Re-naming an already-annihilated outcome stays a silent no-op.
     */
    private void applyAnnihilateTier(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            List<BufferedAction> sorted,
            Set<UUID> cancelled,
            ReplayEvents events) {
        var live = sorted.stream()
                .filter(action ->
                        isSpecial(action, SPECIAL_ACTION_ANNIHILATE) && !cancelled.contains(action.envelopeEventId()))
                .toList();
        var protectedAttempts =
                events.mode == ReplayMode.OBJECTIVE ? feasibleProtection(live, events) : Set.<BufferedAction>of();
        // Read before any of this round's Annihilates apply, so neither value depends on submission order.
        var resolutions = new LinkedHashMap<BufferedAction, AnnihilationResolved>();
        for (var action : live) {
            if (action.targetOutcomeId() != null) {
                events.find(action.targetEventId())
                        .ifPresent(futureEvent -> resolutions.put(
                                action,
                                snapshotAnnihilation(
                                        gameId,
                                        eraNumber,
                                        roundNumber,
                                        action,
                                        futureEvent,
                                        events.mode == ReplayMode.OBJECTIVE,
                                        futureEvent.isEligible(action.targetOutcomeId())
                                                && (events.mode == ReplayMode.OBJECTIVE
                                                        ? protectedAttempts.contains(action)
                                                        : weaverChainSaga.blockAnnihilate(
                                                                gameId,
                                                                eraNumber,
                                                                action.targetEventId(),
                                                                action.targetOutcomeId())))));
            }
        }
        // Each event's Annihilates are judged by their combined erasure, so submission order never decides which one
        // applies; when it cannot stay within the probability bounds, all of them are rejected privately (no fact
        // appended, Weaver saga not notified, nothing spent) and keep their pre-read resolution unpublished.
        var rejectedActions = new HashSet<BufferedAction>();
        resolutions.keySet().stream()
                .filter(action -> !resolutions.get(action).blockedByChainProtection())
                .collect(Collectors.groupingBy(BufferedAction::targetEventId, LinkedHashMap::new, Collectors.toList()))
                .forEach((eventId, actions) -> events.find(eventId)
                        .ifPresent(futureEvent -> rejectedActions.addAll(annihilateTogether(
                                gameId, eraNumber, roundNumber, eventId, futureEvent, actions, events))));
        if (events.mode == ReplayMode.OBJECTIVE) {
            sorted.stream()
                    .filter(action -> isSpecial(action, SPECIAL_ACTION_ANNIHILATE))
                    .forEach(action -> events.removal(
                            action,
                            resolutions.get(action),
                            cancelled.contains(action.envelopeEventId()),
                            rejectedActions.contains(action)));
        }
        resolutions.entrySet().stream()
                .filter(entry -> !rejectedActions.contains(entry.getKey()))
                .map(Map.Entry::getValue)
                .forEach(resolution -> publisher.publish(TimelineEventEnvelope.create(
                        resolution.targetEventId(),
                        FUTURE_EVENT_AGGREGATE_TYPE,
                        gameId,
                        TimelineEventEnvelope.SCHEMA_VERSION_V1,
                        resolution,
                        clock)));
    }

    private Set<BufferedAction> feasibleProtection(List<BufferedAction> live, ReplayEvents events) {
        var guarded = new LinkedHashSet<BufferedAction>();
        var grouped = live.stream()
                .filter(action -> action.targetOutcomeId() != null && action.targetEventId() != null)
                .collect(Collectors.groupingBy(BufferedAction::targetEventId));
        grouped.forEach((id, attempts) -> events.find(id)
                .ifPresent(event -> guarded.addAll(protectedAttempts(events.connections, event, attempts))));
        if (!guarded.isEmpty()) {
            events.connections = events.connections.disarm();
        }
        return guarded;
    }

    private Set<BufferedAction> protectedAttempts(
            WeaverConnections connections, FutureEvent event, List<BufferedAction> attempts) {
        var remaining = new HashSet<UUID>();
        var candidates = new LinkedHashMap<UUID, BufferedAction>();
        for (var action : attempts) {
            var target = action.targetOutcomeId();
            if (!event.isEligible(target)) {
                continue;
            }
            if (!candidates.containsKey(target)
                    && event.canAnnihilate(target, rules.probabilityFloor(), rules.probabilityCeiling())
                    && connections.protects(event.id(), target)) {
                candidates.put(target, action);
            } else {
                remaining.add(target);
            }
        }
        if (!remaining.isEmpty()
                && !event.canAnnihilate(
                        remaining,
                        rules.probabilityFloor(),
                        rules.probabilityCeiling(),
                        ErasureRedistribution.proportional())) {
            return Set.of();
        }
        return Set.copyOf(candidates.values());
    }

    private static AnnihilationResolved snapshotAnnihilation(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            BufferedAction action,
            FutureEvent event,
            boolean objective,
            boolean blocked) {
        return new AnnihilationResolved(
                gameId,
                eraNumber,
                roundNumber,
                action.playerId(),
                action.targetEventId(),
                action.targetOutcomeId(),
                !blocked && event.isEligible(action.targetOutcomeId()),
                event.isLeadingEligible(action.targetOutcomeId()),
                blocked,
                objective ? event.isSoleLeading(action.targetOutcomeId()) : null);
    }

    /**
     * Applies one event's live Annihilates as a single combined erasure and returns the keys it rejected. With the
     * written-outcome rule on, the erased weight goes to the event's written outcome first; acceptance is the same
     * either way.
     */
    private List<BufferedAction> annihilateTogether(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            UUID eventId,
            FutureEvent futureEvent,
            List<BufferedAction> actions,
            ReplayEvents events) {
        var fresh = actions.stream()
                .filter(action -> !futureEvent.isAnnihilated(action.targetOutcomeId()))
                .toList();
        if (fresh.isEmpty()) {
            return List.of();
        }
        var targets = fresh.stream()
                .map(BufferedAction::targetOutcomeId)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        int floor = rules.probabilityFloor();
        int ceiling = rules.probabilityCeiling();
        ErasureRedistribution redistribution =
                events.mode == ReplayMode.OBJECTIVE || rules.erasedWeightToWrittenOutcome()
                        ? ErasureRedistribution.writtenOutcomeFirst(roundNumber)
                        : ErasureRedistribution.proportional();
        events.attemptedErasures.put(eventId, Set.copyOf(targets));
        if (!futureEvent.canAnnihilate(targets, floor, ceiling, redistribution)) {
            fresh.forEach(action -> publishAnnihilateRejected(gameId, eraNumber, action));
            return fresh;
        }
        events.trackEarlyShift(eventId);
        futureEvents.append(eventId, futureEvent.annihilateOutcomes(targets, floor, ceiling, redistribution));
        if (events.mode == ReplayMode.OBJECTIVE) {
            events.removals.addAll(fresh);
            eraIndex.writing(gameId, eraNumber)
                    .filter(writing -> writing.eventId().equals(eventId) && targets.contains(writing.outcomeId()))
                    .ifPresent(writing -> new ProphetWriting(eraIndex, futureEvents, publisher, clock)
                            .invalidate(gameId, eraNumber, writing));
        } else {
            targets.forEach(outcomeId -> weaverChainSaga.annihilateOutcome(gameId, eraNumber, eventId, outcomeId));
        }
        return List.of();
    }

    private void publishAnnihilateRejected(UUID gameId, int eraNumber, BufferedAction action) {
        publisher.publish(TimelineEventEnvelope.create(
                action.targetEventId(),
                FUTURE_EVENT_AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new SpecialRejectedEvent(
                        gameId,
                        eraNumber,
                        action.playerId(),
                        SPECIAL_ACTION_ANNIHILATE,
                        null,
                        action.targetEventId(),
                        action.targetOutcomeId(),
                        SpecialRejectedEvent.REASON_ERASURE_OUT_OF_BOUNDS),
                clock));
    }

    /**
     * Records each still-live CASCADE as an armed carry-forward intent for this era. No immediate
     * {@code FutureEvent} effect: whether the named outcome is erased and its event carries is only known once
     * the event reaches a terminal state, so settlement happens then instead of here — this only needs to survive
     * same-round NULLIFY cancellation and the earlier-round stalled-target filter. A CASCADE missing its target
     * coordinate is rejected immediately instead of silently arming nothing.
     */
    private void applyCascadeTier(
            UUID gameId, int eraNumber, List<BufferedAction> sorted, Set<UUID> cancelled, ReplayEvents events) {
        for (var action : sorted) {
            if (!isSpecial(action, SPECIAL_ACTION_CASCADE) || cancelled.contains(action.envelopeEventId())) {
                continue;
            }
            if (action.targetEventId() != null && action.targetOutcomeId() != null) {
                if (events.mode != ReplayMode.OBJECTIVE
                        || events.find(action.targetEventId())
                                .filter(event -> event.isAnnihilated(action.targetOutcomeId()))
                                .isPresent()) {
                    cascadeCarryForward.arm(
                            gameId, eraNumber, action.playerId(), action.targetEventId(), action.targetOutcomeId());
                }
            } else {
                publishCascadeMissingCoordinate(gameId, eraNumber, action);
            }
        }
    }

    private void publishCascadeMissingCoordinate(UUID gameId, int eraNumber, BufferedAction action) {
        publisher.publish(TimelineEventEnvelope.create(
                action.playerId(),
                FUTURE_EVENT_AGGREGATE_TYPE,
                gameId,
                TimelineEventEnvelope.SCHEMA_VERSION_V1,
                new SpecialRejectedEvent(
                        gameId,
                        eraNumber,
                        action.playerId(),
                        SPECIAL_ACTION_CASCADE,
                        null,
                        action.targetEventId(),
                        action.targetOutcomeId(),
                        "MISSING_COORDINATE"),
                clock));
    }

    /**
     * Maps each correlated shifter card's {@code envelopeEventId} to the corrupting player — a {@code CORRUPT}
     * with no matching {@code PUSH}/{@code SUPPRESS}/{@code SWING} by its target player this round has no
     * effect.
     */
    private static Map<UUID, CorruptCorrelation> resolveCorruptTargets(
            List<BufferedAction> sorted, Set<UUID> cancelled) {
        var targets = new HashMap<UUID, CorruptCorrelation>();
        for (var corrupt : sorted) {
            if (!isSpecial(corrupt, "CORRUPT") || cancelled.contains(corrupt.envelopeEventId())) {
                continue;
            }
            sorted.stream()
                    .filter(candidate -> !cancelled.contains(candidate.envelopeEventId()))
                    .filter(candidate -> candidate.kind() == ActionKind.CARD_PLAYED
                            && CORRUPT_INVERTIBLE_TYPES.contains(candidate.cardType()))
                    .filter(candidate -> Objects.equals(corrupt.targetPlayerId(), candidate.playerId()))
                    .findFirst()
                    .ifPresent(correlated ->
                            targets.put(correlated.envelopeEventId(), new CorruptCorrelation(corrupt.playerId())));
        }
        return targets;
    }

    private Map<BufferedAction, Optional<BufferedAction>> applyMimics(
            UUID gameId,
            List<BufferedAction> submitted,
            Set<UUID> cancelled,
            ReplayEvents events,
            Map<UUID, BufferedAction> byEnvelopeId,
            Map<UUID, List<RoundEffect>> effectsByEvent,
            Rallies rallies) {
        var mimics = new LinkedHashMap<BufferedAction, Optional<BufferedAction>>();
        for (var mimic : submitted) {
            if (!isSpecial(mimic, SPECIAL_ACTION_MIMIC) || cancelled.contains(mimic.envelopeEventId())) {
                continue;
            }
            if (rallies.mode() == ReplayMode.OBJECTIVE) {
                var event = events.find(mimic.targetEventId()).filter(candidate -> !candidate.stalled());
                var source = event.flatMap(board -> effectiveSource(
                        mimic,
                        board,
                        effectsByEvent.getOrDefault(board.id(), List.of()),
                        byEnvelopeId,
                        eraIndex.objectiveRules(gameId).orElseThrow()));
                mimics.put(mimic, source.map(CopySource::actor));
                source.ifPresent(
                        copy -> effectsByEvent.get(mimic.targetEventId()).add(copyEffect(mimic, copy, rallies)));
            } else {
                var transfer = submittedSource(mimic, submitted, cancelled);
                mimics.put(mimic, transfer);
                transfer.filter(_ -> events.find(mimic.targetEventId())
                                .filter(candidate -> !candidate.stalled())
                                .isPresent())
                        .ifPresent(card -> effectsByEvent
                                .computeIfAbsent(mimic.targetEventId(), _ -> new ArrayList<>())
                                .add(mimicEffect(mimic, card, rallies)));
            }
        }
        return mimics;
    }

    private record CopySource(BufferedAction actor, ProbabilityShift shift, ShiftKind kind, int gain, int seat) {}

    private Optional<CopySource> effectiveSource(
            BufferedAction mimic,
            FutureEvent event,
            List<RoundEffect> effects,
            Map<UUID, BufferedAction> owners,
            FutureEventEraIndexPort.ObjectiveRules roster) {
        var candidates = new ArrayList<CopySource>();
        for (var effect : effects) {
            var owner = owners.get(effect.envelopeEventId());
            if (owner.kind() != ActionKind.CARD_PLAYED || owner.playerId().equals(mimic.playerId())) {
                continue;
            }
            var shift = effect.shift().shift();
            var kind = switch (shift) {
                case ProbabilityShift.Push(var target) when target.equals(mimic.targetOutcomeId()) -> ShiftKind.PUSH;
                case ProbabilityShift.Swing(_, var target)
                when target.equals(mimic.targetOutcomeId()) -> ShiftKind.SWING;
                default -> null;
            };
            if (kind != null) {
                int gain = event.standaloneGain(effect.shift(), rules.probabilityFloor(), rules.probabilityCeiling());
                if (gain > 0) {
                    candidates.add(new CopySource(owner, shift, kind, gain, roster.seatOf(owner.playerId())));
                }
            }
        }
        return candidates.stream()
                .min(Comparator.comparingInt(CopySource::gain).reversed().thenComparingInt(CopySource::seat));
    }

    private RoundEffect copyEffect(BufferedAction mimic, CopySource copy, Rallies rallies) {
        int base = baseMagnitude(copy.kind(), copy.actor().grade());
        int magnitude = rallyAdjustedMagnitude(rallies, mimic, copy.kind(), mimic.targetOutcomeId(), base);
        return new RoundEffect(mimic.envelopeEventId(), new SimultaneousShift(copy.shift(), magnitude));
    }

    private Optional<BufferedAction> submittedSource(
            BufferedAction mimic, List<BufferedAction> sorted, Set<UUID> cancelled) {
        return sorted.stream()
                .filter(candidate -> !cancelled.contains(candidate.envelopeEventId()))
                .filter(candidate -> candidate.kind() == ActionKind.CARD_PLAYED
                        && DIRECT_TRANSFER_TYPES.contains(candidate.cardType()))
                .filter(candidate -> !Objects.equals(candidate.playerId(), mimic.playerId()))
                .filter(candidate -> Objects.equals(candidate.targetEventId(), mimic.targetEventId()))
                .filter(candidate -> Objects.equals(candidate.targetOutcomeId(), mimic.targetOutcomeId()))
                .min(strongestMimicCandidateFirst());
    }

    /** Largest configured base magnitude, then lowest player id — never submission time. */
    private Comparator<BufferedAction> strongestMimicCandidateFirst() {
        return Comparator.<BufferedAction>comparingInt(candidate ->
                        -Math.abs(baseMagnitude(ShiftKind.valueOf(candidate.cardType()), candidate.grade())))
                .thenComparing(BufferedAction::playerId);
    }

    /**
     * A second, independent copy of the correlated card at its configured base magnitude — not the original's
     * post-amplify magnitude, and independent of whether that same card was also the subject of a same-round
     * {@code CORRUPT}. A copy landing on a Rally-declared outcome is boosted identically to an ordinary card because
     * Rally and Momentum share the same direct-transfer eligibility.
     */
    private RoundEffect mimicEffect(BufferedAction mimic, BufferedAction correlated, Rallies rallies) {
        var kind = ShiftKind.valueOf(correlated.cardType());
        int magnitude = rallyAdjustedMagnitude(
                rallies, mimic, kind, correlated.targetOutcomeId(), baseMagnitude(kind, correlated.grade()));
        return new RoundEffect(
                mimic.envelopeEventId(),
                new SimultaneousShift(
                        toProbabilityShift(kind, correlated.sourceOutcomeId(), correlated.targetOutcomeId()),
                        magnitude));
    }

    /** Every live THREAD the Weaver chain saga accepted; each positive shift joins the simultaneous tier. */
    private List<BufferedAction> resolveAcceptedThreads(
            UUID gameId, int eraNumber, List<BufferedAction> sorted, Set<UUID> cancelled) {
        // Sequential in replay order: playThread changes Weaver chain state, so each call must see the last.
        return sorted.stream()
                .filter(action ->
                        isSpecial(action, SPECIAL_ACTION_THREAD) && !cancelled.contains(action.envelopeEventId()))
                .filter(action -> weaverChainSaga.playThread(
                        gameId, eraNumber, action.playerId(), action.targetEventId(), action.targetOutcomeId()))
                .toList();
    }

    /**
     * An accepted THREAD's configured favorable shift, a direct transfer to its named outcome that Rally boosts.
     * A zero effective magnitude contributes no shift: the pending link still opens, but nothing joins the
     * round's simultaneous tier for it.
     */
    private Optional<RoundEffect> threadEffect(BufferedAction thread, Rallies rallies) {
        int magnitude = rallyAdjustedMagnitude(
                rallies,
                thread,
                ShiftKind.PUSH,
                thread.targetOutcomeId(),
                rallies.mode() == ReplayMode.OBJECTIVE ? rules.objectiveMarkThreadShift() : rules.threadShift());
        if (magnitude == 0) {
            return Optional.empty();
        }
        return Optional.of(new RoundEffect(
                thread.envelopeEventId(),
                new SimultaneousShift(new ProbabilityShift.Push(thread.targetOutcomeId()), magnitude)));
    }

    private record Rallies(List<BufferedAction> declarations, ReplayMode mode) {
        boolean boosts(BufferedAction actor, UUID outcome) {
            return declarations.stream()
                    .anyMatch(rally -> Objects.equals(rally.targetOutcomeId(), outcome)
                            && (mode == ReplayMode.SINGLE_SLOT
                                    || (!rally.playerId().equals(actor.playerId())
                                            && Objects.equals(rally.targetEventId(), actor.targetEventId()))));
        }
    }

    private static List<BufferedAction> resolveRallies(List<BufferedAction> sorted, Set<UUID> cancelled) {
        return sorted.stream()
                .filter(action ->
                        isSpecial(action, SPECIAL_ACTION_RALLY) && !cancelled.contains(action.envelopeEventId()))
                .toList();
    }

    /**
     * {@code SUPPRESS} is never Rally-boosted: it has no destination outcome, and Rally does not boost its indirect
     * redistribution. {@code COLLIDE} has no configured magnitude to boost. A {@code PUSH}/{@code SWING} on a
     * declared outcome applies the configured Rally multiplier to its otherwise-determined magnitude.
     */
    private int rallyAdjustedMagnitude(
            Rallies rallies, BufferedAction actor, ShiftKind kind, UUID destinationOutcomeId, int magnitude) {
        if (kind == ShiftKind.SUPPRESS || kind == ShiftKind.COLLIDE || !rallies.boosts(actor, destinationOutcomeId)) {
            return magnitude;
        }
        return (int) Math.round(magnitude * rules.rallyMultiplier());
    }

    /**
     * Several {@code AMPLIFY} cards naming the same shift do not stack: only the strongest multiplier among them
     * applies, so the result never depends on how many players pile on or in which order they submitted.
     */
    private Map<UUID, Double> resolveAmplifyMultipliers(
            List<BufferedAction> sorted, Map<UUID, BufferedAction> selectedActionByPlayer, Set<UUID> cancelled) {
        var multipliers = new LinkedHashMap<UUID, Double>();
        for (var amplify : sorted) {
            if (!isCardType(amplify, "AMPLIFY") || cancelled.contains(amplify.envelopeEventId())) {
                continue;
            }
            var target = findLiveShifter(selectedActionByPlayer, amplify.targetPlayerId(), cancelled);
            if (target != null) {
                multipliers.merge(target.envelopeEventId(), rules.amplifyMultiplier(amplify.grade()), Math::max);
            }
        }
        return multipliers;
    }

    /**
     * Several {@code REDIRECT} cards naming the same shift move it once, to the same destination a single
     * {@code REDIRECT} would choose — they never chain, so no submission order can pick a different outcome.
     */
    private static Set<UUID> resolveRedirectedActions(
            List<BufferedAction> sorted, Map<UUID, BufferedAction> selectedActionByPlayer, Set<UUID> cancelled) {
        var redirectedActionIds = new HashSet<UUID>();
        for (var redirect : sorted) {
            if (!isCardType(redirect, CARD_TYPE_REDIRECT) || cancelled.contains(redirect.envelopeEventId())) {
                continue;
            }
            var target = findLiveRedirectableShifter(selectedActionByPlayer, redirect.targetPlayerId(), cancelled);
            if (target != null) {
                redirectedActionIds.add(target.envelopeEventId());
            }
        }
        return redirectedActionIds;
    }

    private static boolean isLiveShifter(BufferedAction action, Set<UUID> cancelled) {
        return action != null
                && action.kind() == ActionKind.CARD_PLAYED
                && AMPLIFIABLE_SHIFTER_TYPES.contains(action.cardType())
                && !cancelled.contains(action.envelopeEventId());
    }

    private static BufferedAction findLiveShifter(
            Map<UUID, BufferedAction> selectedActionByPlayer, UUID targetPlayerId, Set<UUID> cancelled) {
        var selected = selectedActionByPlayer.get(targetPlayerId);
        return isLiveShifter(selected, cancelled) ? selected : null;
    }

    private static BufferedAction findLiveRedirectableShifter(
            Map<UUID, BufferedAction> selectedActionByPlayer, UUID targetPlayerId, Set<UUID> cancelled) {
        var selected = selectedActionByPlayer.get(targetPlayerId);
        return selected != null
                        && selected.kind() == ActionKind.CARD_PLAYED
                        && REDIRECTABLE_SHIFTER_TYPES.contains(selected.cardType())
                        && !cancelled.contains(selected.envelopeEventId())
                ? selected
                : null;
    }

    /**
     * The shifter's single effect after its CORRUPT inversion, REDIRECT destination, AMPLIFY multiplier, and Rally
     * boost — resolved later together with every other effect on the same event. The amplified magnitude is rounded
     * half-up to a whole point once, before Rally applies and before the floor/ceiling clamp.
     */
    private RoundEffect shifterEffect(
            BufferedAction action,
            FutureEvent futureEvent,
            boolean inverted,
            double amplifierMultiplier,
            boolean redirected,
            Rallies rallies) {
        var effectiveKind = effectiveKind(ShiftKind.valueOf(action.cardType()), inverted);
        var sourceOutcomeId = appliedSourceOutcomeId(effectiveKind, inverted, action);
        var submittedTargetOutcomeId = appliedTargetOutcomeId(effectiveKind, inverted, action);
        var targetOutcomeId = redirected
                ? redirectDestination(futureEvent, sourceOutcomeId, submittedTargetOutcomeId)
                : submittedTargetOutcomeId;
        var shift = toProbabilityShift(effectiveKind, sourceOutcomeId, targetOutcomeId);
        int amplifiedMagnitude = (int) Math.round(baseMagnitude(effectiveKind, action.grade()) * amplifierMultiplier);
        int magnitude = rallyAdjustedMagnitude(rallies, action, effectiveKind, targetOutcomeId, amplifiedMagnitude);
        return new RoundEffect(action.envelopeEventId(), new SimultaneousShift(shift, magnitude));
    }

    /**
     * Advances cyclically through the event's declared outcome order. A sealed outcome remains selectable so the
     * aggregate's ordinary blocked-shift handling leaves weights unchanged; annihilated outcomes never receive a
     * redirected shift. Returning the submitted destination means REDIRECT is a no-op if there is no alternative.
     */
    private static UUID redirectDestination(
            FutureEvent futureEvent, UUID sourceOutcomeId, UUID submittedTargetOutcomeId) {
        var outcomes = futureEvent.outcomes();
        int submittedTargetIndex = -1;
        for (int index = 0; index < outcomes.size(); index++) {
            if (outcomes.get(index).outcomeId().equals(submittedTargetOutcomeId)) {
                submittedTargetIndex = index;
                break;
            }
        }
        if (submittedTargetIndex < 0) {
            return submittedTargetOutcomeId;
        }
        for (int offset = 1; offset < outcomes.size(); offset++) {
            var candidate = outcomes.get((submittedTargetIndex + offset) % outcomes.size());
            if (!candidate.annihilated()
                    && !candidate.outcomeId().equals(submittedTargetOutcomeId)
                    && !candidate.outcomeId().equals(sourceOutcomeId)) {
                return candidate.outcomeId();
            }
        }
        return submittedTargetOutcomeId;
    }

    /** {@code null} unless this is a SWING or COLLIDE, the two shifters with a source outcome. */
    private static UUID appliedSourceOutcomeId(ShiftKind effectiveKind, boolean inverted, BufferedAction action) {
        return switch (effectiveKind) {
            case SWING -> inverted ? action.targetOutcomeId() : action.sourceOutcomeId();
            case COLLIDE -> action.sourceOutcomeId();
            case PUSH, SUPPRESS -> null;
        };
    }

    private static UUID appliedTargetOutcomeId(ShiftKind effectiveKind, boolean inverted, BufferedAction action) {
        if (effectiveKind == ShiftKind.SWING && inverted) {
            return action.sourceOutcomeId();
        }
        return action.targetOutcomeId();
    }

    private static ShiftKind effectiveKind(ShiftKind kind, boolean inverted) {
        if (!inverted) {
            return kind;
        }
        return switch (kind) {
            case PUSH -> ShiftKind.SUPPRESS;
            case SUPPRESS -> ShiftKind.PUSH;
            case SWING -> ShiftKind.SWING;
            case COLLIDE -> ShiftKind.COLLIDE;
        };
    }

    private static ProbabilityShift toProbabilityShift(
            ShiftKind effectiveKind, UUID sourceOutcomeId, UUID targetOutcomeId) {
        return switch (effectiveKind) {
            case PUSH -> new ProbabilityShift.Push(targetOutcomeId);
            case SUPPRESS -> new ProbabilityShift.Suppress(targetOutcomeId);
            case SWING -> new ProbabilityShift.Swing(sourceOutcomeId, targetOutcomeId);
            case COLLIDE -> new ProbabilityShift.Collide(sourceOutcomeId, targetOutcomeId);
        };
    }

    private int baseMagnitude(ShiftKind kind, CardGrade grade) {
        return switch (kind) {
            case PUSH -> rules.pushShift(grade);
            case SUPPRESS -> rules.suppressShift(grade);
            case SWING -> rules.swingShift(grade);
            case COLLIDE -> 0;
        };
    }

    private void applyStall(UUID gameId, int era, BufferedAction action, ReplayEvents events) {
        events.find(action.targetEventId()).ifPresent(futureEvent -> {
            if (futureEvent.resolved() || futureEvent.stalled()) {
                return;
            }
            futureEvents.append(action.targetEventId(), futureEvent.markStalled());
            if (events.mode == ReplayMode.OBJECTIVE) {
                eraIndex.writing(gameId, era)
                        .filter(writing -> writing.eventId().equals(action.targetEventId()))
                        .ifPresent(writing -> new ProphetWriting(eraIndex, futureEvents, publisher, clock)
                                .invalidate(gameId, era, writing));
            }
        });
    }

    private void publishCorruptConfirmations(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            Map<UUID, BufferedAction> byEnvelopeId,
            Map<UUID, CorruptCorrelation> corruptTargets,
            Set<UUID> tookEffectEnvelopeIds) {
        corruptTargets.forEach((correlatedEnvelopeId, correlation) -> {
            var correlated = byEnvelopeId.get(correlatedEnvelopeId);
            publisher.publish(TimelineEventEnvelope.create(
                    correlated.targetEventId(),
                    FUTURE_EVENT_AGGREGATE_TYPE,
                    gameId,
                    TimelineEventEnvelope.SCHEMA_VERSION_V1,
                    new CorruptInversionConfirmed(
                            gameId,
                            eraNumber,
                            roundNumber,
                            correlation.corruptingPlayerId(),
                            correlated.targetEventId(),
                            correlated.targetOutcomeId(),
                            tookEffectEnvelopeIds.contains(correlatedEnvelopeId)),
                    clock));
        });
    }

    private void publishMimicResults(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            Map<BufferedAction, Optional<BufferedAction>> mimics,
            Set<UUID> tookEffectEnvelopeIds) {
        // Game-service accepts one action per player per round. Keep the fact unique even if input repeats.
        var reportedPlayers = new HashSet<UUID>();
        mimics.forEach((mimic, transfer) -> {
            if (mimic.targetEventId() == null
                    || mimic.targetOutcomeId() == null
                    || !reportedPlayers.add(mimic.playerId())) {
                return;
            }
            publisher.publish(TimelineEventEnvelope.create(
                    mimic.targetEventId(),
                    FUTURE_EVENT_AGGREGATE_TYPE,
                    gameId,
                    TimelineEventEnvelope.SCHEMA_VERSION_V1,
                    new MimicCopyResolved(
                            gameId,
                            eraNumber,
                            roundNumber,
                            mimic.playerId(),
                            mimic.targetEventId(),
                            mimic.targetOutcomeId(),
                            transfer.isPresent(),
                            tookEffectEnvelopeIds.contains(mimic.envelopeEventId())),
                    clock));
        });
    }

    private void validateSums(UUID gameId, int eraNumber, ReplayEvents events) {
        for (var eventId : events.shifted) {
            var futureEvent = events.get(eventId);
            int sum = futureEvent.outcomes().stream()
                    .mapToInt(Outcome::probability)
                    .sum();
            if (sum != 100) {
                if (events.mode != ReplayMode.SINGLE_SLOT) {
                    throw new IllegalStateException("Invalid probability total during frozen round settlement");
                }
                publisher.publish(TimelineEventEnvelope.create(
                        eventId,
                        FUTURE_EVENT_AGGREGATE_TYPE,
                        gameId,
                        TimelineEventEnvelope.SCHEMA_VERSION_V1,
                        new ResolutionFailed(gameId, eraNumber, eventId, "PROBABILITY_SUM_INVALID"),
                        clock));
            }
        }
    }

    private static boolean isDeclaration(BufferedAction action) {
        return isSpecial(action, SPECIAL_ACTION_RALLY) || isSpecial(action, SPECIAL_ACTION_MOMENTUM);
    }

    private static boolean isSpecial(BufferedAction action, String specialAction) {
        return action.kind() == ActionKind.SPECIAL_ACTION_PLAYED && specialAction.equals(action.specialAction());
    }

    private static boolean isCardType(BufferedAction action, String cardType) {
        return action.kind() == ActionKind.CARD_PLAYED && cardType.equals(action.cardType());
    }

    /** Mutable aggregates and unavailable targets belong to one replay; later rounds load persisted state afresh. */
    private final class ReplayEvents {
        private final ReplayMode mode;
        private WeaverConnections connections;
        private final List<EraContributions.Campaign> campaigns = new ArrayList<>();
        private final List<ObjectiveEvaluation> removalEvaluations = new ArrayList<>();
        private final List<EraContributions.Phase> phases = new ArrayList<>();
        private final Map<UUID, Set<UUID>> attemptedErasures = new HashMap<>();
        private RevisionReplay comparison;

        private void prepareComparison(Coordinate round, FrozenRound input) {
            var game = round.gameId();
            int era = round.eraNumber();
            comparison = eraIndex.contributions(game, era)
                    .map(EraContributions::revision)
                    .orElse(null);
            if (comparison != null) {
                advanceEarlyEffects(round);
            }
            for (var action : input.actions()) {
                if (!isSpecial(action, "REWRITE") || input.cancelled().contains(action.envelopeEventId())) {
                    continue;
                }
                if (comparison != null || round.roundNumber() > factionBetWindow.factionBetLatestRound()) {
                    throw new IllegalStateException("Duplicate or late Rewrite");
                }
                var opening = eraIndex.opening(game, era).orElseThrow().events().stream()
                        .filter(e -> e.eventId().equals(action.targetEventId()))
                        .findFirst()
                        .orElseThrow();
                comparison = RevisionReplay.lock(
                        action.playerId(),
                        action.targetOutcomeId(),
                        opening,
                        find(opening.eventId()).orElseThrow());
            }
        }

        private void advanceEarlyEffects(Coordinate round) {
            var replay = comparison.board().restore();
            var actual = find(replay.id()).orElseThrow();
            actual.outcomes().stream().filter(Outcome::sealed).forEach(o -> replay.sealOutcome(o.outcomeId()));
            actual.writtenOutcome()
                    .filter(_ -> replay.writtenOutcome().isEmpty())
                    .ifPresent(w -> replay.writeOutcome(w.outcomeId(), w.roundNumber()));
            var targets = attemptedErasures.getOrDefault(replay.id(), Set.of());
            var redistribution = ErasureRedistribution.writtenOutcomeFirst(round.roundNumber());
            int floor = rules.probabilityFloor();
            int ceiling = rules.probabilityCeiling();
            if (!targets.isEmpty() && replay.canAnnihilate(targets, floor, ceiling, redistribution)) {
                replay.annihilateOutcomes(targets, floor, ceiling, redistribution);
            }
            Integer guard = round.roundNumber() == FINAL_ROUND
                    ? eraIndex.writing(round.gameId(), round.eraNumber())
                            .filter(w -> !w.voided() && w.eventId().equals(replay.id()))
                            .map(Writing::highMinimum)
                            .orElse(null)
                    : null;
            comparison = comparison.checkpoint(replay, guard);
        }

        private void compareShifts(
                UUID game,
                List<BufferedAction> sorted,
                Map<UUID, BufferedAction> owners,
                Map<UUID, List<RoundEffect>> factual,
                Rallies rallies,
                Set<UUID> cancelled) {
            var replay = comparison.board().restore();
            var excluded = phases.stream()
                    .filter(p -> p.event().equals(replay.id()))
                    .flatMap(p -> p.effects().stream())
                    .filter(comparison::excludes)
                    .map(EraContributions.Effect::identity)
                    .collect(Collectors.toSet());
            var retained = new ArrayList<RoundEffect>();
            var cards = indexActionsByPlayer(sorted.stream()
                    .filter(a -> a.kind() == ActionKind.CARD_PLAYED)
                    .toList());
            var corrupt = resolveCorruptTargets(sorted, cancelled);
            var amplify = resolveAmplifyMultipliers(sorted, cards, cancelled);
            var redirect = resolveRedirectedActions(sorted, cards, cancelled);
            for (var effect : factual.getOrDefault(replay.id(), List.of())) {
                var id = effect.envelopeEventId();
                var owner = owners.get(id);
                if (excluded.contains(id) || isSpecial(owner, SPECIAL_ACTION_MIMIC)) {
                    continue;
                }
                retained.add(
                        owner.kind() == ActionKind.CARD_PLAYED
                                ? shifterEffect(
                                        owner,
                                        replay,
                                        corrupt.containsKey(id),
                                        amplify.getOrDefault(id, 1.0),
                                        redirect.contains(id),
                                        rallies)
                                : effect);
            }
            for (var action : sorted) {
                if (isSpecial(action, SPECIAL_ACTION_MIMIC)
                        && replay.id().equals(action.targetEventId())
                        && !cancelled.contains(action.envelopeEventId())
                        && !excluded.contains(action.envelopeEventId())) {
                    effectiveSource(
                                    action,
                                    replay,
                                    retained,
                                    owners,
                                    eraIndex.objectiveRules(game).orElseThrow())
                            .ifPresent(source -> retained.add(copyEffect(action, source, rallies)));
                }
            }
            comparison = comparison.advance(
                    retained.stream().map(RoundEffect::shift).toList(),
                    !excluded.isEmpty(),
                    rules.probabilityFloor(),
                    rules.probabilityCeiling());
        }

        /**
         * Resolves every same-round effect on one event at once and persists the result. A card took effect when its
         * own effect against the round's starting weights moved them — a seal-blocked or fully clamped shift did not.
         */
        private List<Integer> applySimultaneously(
                FutureEvent futureEvent, List<RoundEffect> effects, Set<UUID> tookEffectEnvelopeIds) {
            var result = futureEvent.applySimultaneousShifts(
                    effects.stream().map(RoundEffect::shift).toList(),
                    rules.probabilityFloor(),
                    rules.probabilityCeiling());
            result.events().forEach(event -> futureEvents.append(futureEvent.id(), event));
            for (int i = 0; i < effects.size(); i++) {
                var envelopeEventId = effects.get(i).envelopeEventId();
                if (envelopeEventId != null && result.movedAlone().get(i)) {
                    tookEffectEnvelopeIds.add(envelopeEventId);
                }
            }
            return result.directGains();
        }

        private void applyPhase(
                Coordinate round,
                FutureEvent futureEvent,
                List<RoundEffect> effects,
                Map<UUID, BufferedAction> byEnvelopeId,
                Set<UUID> tookEffectEnvelopeIds) {
            var eventId = futureEvent.id();
            var before = futureEvent.outcomes();
            var gains = applySimultaneously(futureEvent, effects, tookEffectEnvelopeIds);
            if (mode == ReplayMode.OBJECTIVE) {
                var trace = new ArrayList<EraContributions.Effect>();
                for (int i = 0; i < effects.size(); i++) {
                    var effect = effects.get(i);
                    var owner = byEnvelopeId.get(effect.envelopeEventId());
                    trace.add(effect.attributedTo(owner, gains.get(i)));
                }
                phases.add(new EraContributions.Phase(eventId, round.roundNumber(), false, before, trace));
            }
            if (mode == ReplayMode.OBJECTIVE && round.roundNumber() == FINAL_ROUND) {
                new FulfillmentGuard(eraIndex, futureEvents, rules)
                        .afterShifts(round.gameId(), round.eraNumber(), futureEvent, before);
            }
            shifted.add(eventId);
        }

        private void campaign(Coordinate round, BufferedAction action, boolean cancelled) {
            var opening = eraIndex.opening(round.gameId(), round.eraNumber()).orElseThrow();
            int weight = opening.events().stream()
                    .filter(event -> event.eventId().equals(action.targetEventId()))
                    .flatMap(event -> event.outcomes().stream())
                    .filter(branch -> branch.eligible() && branch.outcomeId().equals(action.targetOutcomeId()))
                    .mapToInt(EraOpeningPublished.Branch::weight)
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("Invalid campaign target"));
            campaigns.add(new EraContributions.Campaign(
                    action.playerId(),
                    action.targetEventId(),
                    action.targetOutcomeId(),
                    weight + rules.pushShift(CardGrade.I),
                    cancelled));
        }

        private void removal(BufferedAction action, AnnihilationResolved fact, boolean cancelled, boolean rejected) {
            Reason reason;
            if (cancelled) {
                reason = Reason.CANCELLED;
            } else if (rejected) {
                reason = Reason.INFEASIBLE;
            } else if (fact != null && fact.blockedByChainProtection()) {
                reason = Reason.BLOCKED;
            } else if (fact == null) {
                reason = Reason.NOT_CLEAN;
            } else if (!fact.erased()) {
                reason = Reason.TARGET_REMOVED;
            } else {
                reason = Boolean.TRUE.equals(fact.wasSoleLeading()) ? Reason.QUALIFIED : Reason.NOT_SOLE_LEADER;
            }
            removalEvaluations.add(new ObjectiveEvaluation(
                    action.playerId(),
                    action.targetEventId(),
                    action.targetOutcomeId(),
                    reason == Reason.QUALIFIED,
                    reason));
        }

        private void saveContributions(UUID game, int era) {
            if (comparison == null && campaigns.isEmpty() && removalEvaluations.isEmpty() && phases.isEmpty()) {
                return;
            }
            var history = eraIndex.contributions(game, era).orElse(EraContributions.EMPTY);
            eraIndex.saveContributions(
                    game,
                    era,
                    history.append(campaigns, removalEvaluations, phases).withRevision(comparison));
        }

        private void armTapestry(Coordinate round, BufferedAction action) {
            if (connections.tapestryUsed()) {
                rejectSpecial(round, action, "ALREADY_USED_THIS_ERA");
                return;
            }
            connections = connections.arm(action.playerId());
            if (!connections.guarded()) {
                rejectSpecial(round, action, connections.pending() == null ? "NO_PENDING_LINK" : "CHAIN_TOO_SHORT");
            }
        }

        private void rejectSpecial(Coordinate round, BufferedAction action, String reason) {
            var gameId = round.gameId();
            var rejection = new SpecialRejectedEvent(
                    gameId,
                    round.eraNumber(),
                    action.playerId(),
                    action.specialAction(),
                    null,
                    action.targetEventId(),
                    action.targetOutcomeId(),
                    reason);
            publisher.publish(TimelineEventEnvelope.create(
                    gameId, ERA_AGGREGATE_TYPE, gameId, TimelineEventEnvelope.SCHEMA_VERSION_V1, rejection, clock));
        }

        private void rejectThread(Coordinate round, BufferedAction action, String reason) {
            var gameId = round.gameId();
            var rejection = new ThreadRejectedEvent(
                    gameId,
                    round.eraNumber(),
                    null,
                    action.playerId(),
                    action.targetEventId(),
                    action.targetOutcomeId(),
                    reason);
            publisher.publish(TimelineEventEnvelope.create(
                    gameId, ERA_AGGREGATE_TYPE, gameId, TimelineEventEnvelope.SCHEMA_VERSION_V1, rejection, clock));
        }

        private List<BufferedAction> moveConnections(
                Coordinate round, List<BufferedAction> submitted, Set<UUID> cancelled) {
            var matchingThreads = new ArrayList<BufferedAction>();
            for (var action : submitted) {
                if (isSpecial(action, SPECIAL_ACTION_THREAD)) {
                    resolveThread(round, action, cancelled).ifPresent(matchingThreads::add);
                } else if (isSpecial(action, SPECIAL_ACTION_REWEAVE) && !cancelled.contains(action.envelopeEventId())) {
                    resolveReweave(round, action);
                }
            }
            // Keep the old coordinate addressable until every movement has been judged.
            for (var erased : removals) {
                connections = connections.invalidate(new Target(erased.targetEventId(), erased.targetOutcomeId()));
            }
            return matchingThreads;
        }

        private Optional<BufferedAction> resolveThread(Coordinate round, BufferedAction action, Set<UUID> cancelled) {
            var target = new Target(action.targetEventId(), action.targetOutcomeId());
            if (cancelled.contains(action.envelopeEventId())) {
                connections = connections.thread(action.playerId(), target, ThreadStatus.CANCELLED);
                return Optional.empty();
            }
            if (!liveDestination(target)) {
                connections = connections.thread(action.playerId(), target, ThreadStatus.TARGET_REMOVED);
                rejectThread(round, action, "INVALID_COORDINATE");
                return Optional.empty();
            }
            var threaded = connections.thread(action.playerId(), target, ThreadStatus.LIVE);
            if (threaded.equals(connections)) {
                rejectThread(round, action, connections.pending() == null ? "EVENT_ALREADY_LINKED" : "ALREADY_PENDING");
                return Optional.empty();
            }
            connections = threaded;
            return connections.matches().contains(target.eventId()) ? Optional.of(action) : Optional.empty();
        }

        private void resolveReweave(Coordinate round, BufferedAction action) {
            var target = new Target(action.targetEventId(), action.targetOutcomeId());
            if (!liveDestination(target)) {
                rejectSpecial(round, action, "INVALID_COORDINATE");
                return;
            }
            var moved = connections.move(action.playerId(), target);
            if (moved.equals(connections)) {
                rejectSpecial(
                        round, action, connections.pending() == null ? "NO_PENDING_LINK" : "TARGET_ALREADY_LINKED");
                return;
            }
            connections = moved;
        }

        private boolean liveDestination(Target target) {
            return !target.equals(connections.pending())
                    && find(target.eventId())
                            .filter(event -> !event.stalled() && event.isEligible(target.outcomeId()))
                            .isPresent();
        }

        private final List<BufferedAction> removals = new ArrayList<>();
        private final Set<UUID> shifted = new LinkedHashSet<>();
        private final Map<UUID, FutureEvent> loadedEvents = new HashMap<>();
        private final Set<UUID> unavailableEventIds = new HashSet<>();

        ReplayEvents(ReplayMode mode) {
            this.mode = mode;
        }

        private void trackEarlyShift(UUID eventId) {
            if (mode != ReplayMode.SINGLE_SLOT) {
                shifted.add(eventId);
            }
        }

        private FutureEvent get(UUID eventId) {
            if (!loadedEvents.containsKey(eventId) && unavailableEventIds.contains(eventId)) {
                throw new FutureEventNotFoundException(eventId);
            }
            return loadedEvents.computeIfAbsent(eventId, futureEvents::findById);
        }

        private Optional<FutureEvent> find(UUID eventId) {
            if (unavailableEventIds.contains(eventId)) {
                return Optional.empty();
            }
            try {
                var futureEvent = get(eventId);
                if (futureEvent.resolved()) {
                    unavailableEventIds.add(eventId);
                    log.warn("Buffered action targets already-resolved FutureEvent {} — skipping its effect", eventId);
                    return Optional.empty();
                }
                return Optional.of(futureEvent);
            } catch (FutureEventNotFoundException _) {
                unavailableEventIds.add(eventId);
                log.warn("Buffered action targets unknown FutureEvent {} — skipping its effect", eventId);
                return Optional.empty();
            }
        }
    }

    private enum ShiftKind {
        PUSH,
        SUPPRESS,
        SWING,
        COLLIDE
    }

    private record CorruptCorrelation(UUID corruptingPlayerId) {}

    /** One effect of the simultaneous tier, with a submission ID when its result feeds an action fact. */
    private record RoundEffect(UUID envelopeEventId, SimultaneousShift shift) {
        EraContributions.Effect attributedTo(BufferedAction owner, int gain) {
            var origin = switch (owner.specialAction()) {
                case SPECIAL_ACTION_THREAD -> EraContributions.Origin.THREAD;
                case SPECIAL_ACTION_MIMIC -> EraContributions.Origin.MIMIC;
                case null, default -> EraContributions.Origin.ORDINARY;
            };
            return EraContributions.Effect.of(
                    envelopeEventId,
                    owner.playerId(),
                    origin,
                    owner.sourceOutcomeId(),
                    owner.targetOutcomeId(),
                    shift,
                    gain);
        }
    }
}
