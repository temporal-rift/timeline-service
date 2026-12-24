package io.github.temporalrift.timeline.domain.futureevent;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.random.RandomGenerator;
import java.util.stream.Collectors;

import io.github.temporalrift.timeline.domain.event.EraStateCleared;
import io.github.temporalrift.timeline.domain.event.EventStalled;
import io.github.temporalrift.timeline.domain.event.EventUnstalled;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.OutcomeAnnihilated;
import io.github.temporalrift.timeline.domain.event.OutcomeApplied;
import io.github.temporalrift.timeline.domain.event.OutcomeSealed;
import io.github.temporalrift.timeline.domain.event.OutcomeWritten;
import io.github.temporalrift.timeline.domain.event.OutcomesCollided;
import io.github.temporalrift.timeline.domain.event.ProbabilityShifted;

/**
 * Event-sourced aggregate for a single drawn event. Rebuilt by {@link #replay(UUID, List)}, never loaded
 * from a current-state row.
 */
public final class FutureEvent {

    private final UUID id;
    private List<Outcome> outcomes;
    private Resolution resolution;
    private boolean stalled;
    private List<CollidedPair> collidedPairs;
    private WrittenOutcome writtenOutcome;
    private List<Erasure> erasures;

    private FutureEvent(
            UUID id,
            List<Outcome> outcomes,
            Resolution resolution,
            boolean stalled,
            List<CollidedPair> collidedPairs,
            WrittenOutcome writtenOutcome,
            List<Erasure> erasures) {
        this.id = id;
        this.outcomes = outcomes;
        this.resolution = resolution;
        this.stalled = stalled;
        this.collidedPairs = List.copyOf(collidedPairs);
        this.writtenOutcome = writtenOutcome;
        this.erasures = List.copyOf(erasures);
    }

    /** Rebuilds this aggregate by replaying its domain-event stream in order. */
    public static FutureEvent replay(UUID id, List<Object> history) {
        FutureEvent state = null;
        for (var event : history) {
            if (event instanceof FutureEventDrafted && state != null) {
                throw new IllegalStateException("FutureEventDrafted replayed after initialization for " + id);
            }
            if ((event instanceof OutcomeApplied
                            || event instanceof ProbabilityShifted
                            || event instanceof OutcomesCollided
                            || event instanceof EventStalled
                            || event instanceof EventUnstalled
                            || event instanceof OutcomeSealed
                            || event instanceof OutcomeAnnihilated
                            || event instanceof OutcomeWritten
                            || event instanceof EraStateCleared)
                    && (state == null || state.resolved())) {
                throw new IllegalStateException("Event replayed outside the drafted and unresolved state for " + id);
            }
            state = switch (event) {
                case FutureEventDrafted e -> new FutureEvent(id, e.outcomes(), null, false, List.of(), null, List.of());
                case OutcomeApplied e ->
                    new FutureEvent(
                            id,
                            e.finalOutcomes(),
                            new Resolution(e.winningOutcomeId(), e.eraNumber()),
                            false,
                            state.collidedPairs(),
                            state.writtenOutcome,
                            state.erasures);
                case ProbabilityShifted e -> state.withOutcomes(e.outcomes());
                case OutcomesCollided e -> {
                    var pairs = new ArrayList<>(state.collidedPairs());
                    pairs.add(new CollidedPair(e.firstOutcomeId(), e.secondOutcomeId()));
                    yield new FutureEvent(
                            id, e.outcomes(), null, state.stalled(), pairs, state.writtenOutcome, state.erasures);
                }
                case EventStalled _ ->
                    new FutureEvent(
                            id,
                            state.outcomes(),
                            null,
                            true,
                            state.collidedPairs(),
                            state.writtenOutcome,
                            state.erasures);
                case EventUnstalled _ ->
                    new FutureEvent(
                            id,
                            state.outcomes(),
                            null,
                            false,
                            state.collidedPairs(),
                            state.writtenOutcome,
                            state.erasures);
                case OutcomeSealed e -> state.withOutcomes(e.outcomes());
                case OutcomeAnnihilated e -> state.withErasure(e.outcomes());
                case OutcomeWritten e ->
                    new FutureEvent(
                            id,
                            state.outcomes(),
                            null,
                            state.stalled(),
                            state.collidedPairs(),
                            new WrittenOutcome(e.outcomeId(), e.roundNumber()),
                            state.erasures);
                case EraStateCleared e ->
                    new FutureEvent(id, e.outcomes(), null, state.stalled(), List.of(), null, List.of());
                default -> throw new IllegalArgumentException("Unknown FutureEvent domain event: " + event.getClass());
            };
        }
        if (state == null) {
            throw new FutureEventNotFoundException(id);
        }
        return state;
    }

    private FutureEvent withOutcomes(List<Outcome> replayedOutcomes) {
        return new FutureEvent(id, replayedOutcomes, null, stalled, collidedPairs, writtenOutcome, erasures);
    }

    private FutureEvent withErasure(List<Outcome> erasedOutcomes) {
        return new FutureEvent(
                id,
                erasedOutcomes,
                null,
                stalled,
                collidedPairs,
                writtenOutcome,
                erasuresAfter(outcomes, erasedOutcomes));
    }

    /** This era's erasures plus the one, if any, that turned {@code before} into {@code after}. */
    private List<Erasure> erasuresAfter(List<Outcome> before, List<Outcome> after) {
        return Erasure.between(before, after)
                .map(erasure -> {
                    var recorded = new ArrayList<>(erasures);
                    recorded.add(erasure);
                    return List.copyOf(recorded);
                })
                .orElse(erasures);
    }

    /**
     * Marks this event stalled ({@code STALL}): excluded from resolution this era, carried into the next
     * era's index instead.
     */
    public EventStalled markStalled() {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        this.stalled = true;
        return new EventStalled(id);
    }

    /** Clears a stalled state ({@code NULLIFY} targeting the {@code STALL} that set it). */
    public EventUnstalled clearStalled() {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        this.stalled = false;
        return new EventUnstalled(id);
    }

    /**
     * Resolves this event by drawing the winning outcome at random from its non-annihilated outcomes, weighted by
     * each one's current probability — no outcome is guaranteed regardless of its lead, matching the documented
     * 0-90% probability model. {@code random} draws one unbiased value in {@code [0, total)} against the sum of
     * eligible weights, then the eligible outcomes are walked cumulatively. An annihilated outcome contributes no
     * weight and can never win. Tied outcomes, including a Dead Heat cleared by Stabilize, are equally likely.
     * Callers must check {@link #hasDrawableWeight()} first.
     *
     * <p>The fact also lists this era's consequential erasures: an erased outcome is listed when the same roll, walked
     * over the final weights with that erasure's own redistribution given back, selects a different winner. No second
     * value is drawn.
     */
    public OutcomeApplied resolve(UUID gameId, int eraNumber, RandomGenerator random) {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        if (stalled) {
            throw new FutureEventStalledException(id);
        }
        var draw = drawWeighted(random);
        var winnerId = draw.winner().outcomeId();
        var event = new OutcomeApplied(
                gameId, eraNumber, id, winnerId, outcomes, consequentialErasures(winnerId, draw.roll()));
        this.outcomes = event.finalOutcomes();
        this.resolution = new Resolution(winnerId, eraNumber);
        return event;
    }

    /** The erased outcomes, in erasure order, whose own redistribution decided which outcome {@code roll} selects. */
    private List<UUID> consequentialErasures(UUID winnerId, int roll) {
        var consequential = new LinkedHashSet<UUID>();
        for (var erasure : erasures) {
            if (!erasure.counterfactualWinner(outcomes, roll).equals(winnerId)) {
                consequential.addAll(erasure.erasedOutcomeIds());
            }
        }
        return List.copyOf(consequential);
    }

    /** The drawn winner and the single value {@code roll} that selected it. */
    private record Draw(Outcome winner, int roll) {}

    /**
     * Cumulative-weight walk over the non-annihilated outcomes. A zero eligible total is {@code IMPOSSIBLE_ERASURE}
     * and never reaches here, so the defensive exceptions below are not expected runtime paths.
     */
    private Draw drawWeighted(RandomGenerator random) {
        var eligible = outcomes.stream().filter(o -> !o.annihilated()).toList();
        if (eligible.isEmpty()) {
            throw new IllegalStateException("FutureEvent " + id + " has no eligible outcomes");
        }
        int total = eligible.stream().mapToInt(Outcome::probability).sum();
        if (total <= 0) {
            throw new IllegalStateException("FutureEvent " + id + " has no positive weight among eligible outcomes");
        }
        int roll = random.nextInt(total);
        int cumulative = 0;
        for (var outcome : eligible) {
            cumulative += outcome.probability();
            if (roll < cumulative) {
                return new Draw(outcome, roll);
            }
        }
        throw new IllegalStateException("FutureEvent " + id + " weighted draw did not resolve a winner");
    }

    /**
     * Applies a probability-shifter card's effect (sum-100, floor/ceiling, proportional
     * redistribution for single-outcome shifts). {@code magnitude} is the configured shift for the given
     * {@link ProbabilityShift} variant, resolved by the caller via {@code ProbabilityRulesPort} — this
     * aggregate stays free of any config/port coupling.
     *
     * <p>Returns a {@link ProbabilityShifted} with the post-shift outcomes, or an {@link OutcomesCollided} for a
     * {@code COLLIDE} that left its pair equal: a shift that would have to move a sealed or annihilated outcome's
     * probability is declined with weights unchanged as an ordinary failure (see {@link Outcome#fixedWeight}) —
     * callers only need the persisted fact, mirroring
     * {@code FutureEventRepository#append}'s own {@code Object} domain-event parameter.
     */
    public Object applyShift(ProbabilityShift shift, int magnitude, int floor, int ceiling) {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        return switch (shift) {
            case ProbabilityShift.Push(var targetOutcomeId) ->
                shiftSingleOrDecline(targetOutcomeId, magnitude, floor, ceiling);
            case ProbabilityShift.Suppress(var targetOutcomeId) ->
                shiftSingleOrDecline(targetOutcomeId, magnitude, floor, ceiling);
            case ProbabilityShift.Swing(var sourceOutcomeId, var targetOutcomeId) ->
                swingOrDecline(sourceOutcomeId, targetOutcomeId, magnitude, floor, ceiling);
            case ProbabilityShift.Collide(var outcomeAId, var outcomeBId) ->
                collideOrDecline(outcomeAId, outcomeBId, floor, ceiling);
        };
    }

    /**
     * Resolves one round's probability effects on this event simultaneously: each shift is evaluated alone against
     * the current weights under {@link #applyShift}'s rules, the resulting weight changes are summed, and the sum is
     * fitted once into {@code [floor, ceiling]} with sealed and annihilated weights held fixed. Input order never
     * affects the result. Identical {@code COLLIDE} pairs count once, and a collided pair is recorded only if it is
     * still equal after the combined result.
     */
    public SimultaneousShiftResult applySimultaneousShifts(List<SimultaneousShift> shifts, int floor, int ceiling) {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        var start = outcomes;
        var combined = new LinkedHashMap<UUID, Integer>();
        start.forEach(o -> combined.put(o.outcomeId(), o.probability()));
        var countedCollides = new HashSet<Set<UUID>>();
        var equalizedPairs = new ArrayList<CollidedPair>();
        var movedAlone = new ArrayList<Boolean>();
        var directGains = new ArrayList<Integer>();
        for (var simultaneous : shifts) {
            var scratch = new FutureEvent(id, start, null, stalled, collidedPairs, writtenOutcome, erasures);
            var aloneResult = scratch.applyShift(simultaneous.shift(), simultaneous.magnitude(), floor, ceiling);
            movedAlone.add(!scratch.outcomes.equals(start));
            directGains.add(directGain(simultaneous.shift(), scratch));
            if (simultaneous.shift() instanceof ProbabilityShift.Collide(var a, var b)
                    && !countedCollides.add(Set.of(a, b))) {
                continue;
            }
            scratch.outcomes.forEach(o -> combined.merge(o.outcomeId(), o.probability(), Integer::sum));
            start.forEach(o -> combined.merge(o.outcomeId(), -o.probability(), Integer::sum));
            if (aloneResult instanceof OutcomesCollided collided) {
                equalizedPairs.add(new CollidedPair(collided.firstOutcomeId(), collided.secondOutcomeId()));
            }
        }
        this.outcomes = replaceProbabilities(fitWithinBounds(start, combined, floor, ceiling));
        var events = new ArrayList<Object>();
        events.add(new ProbabilityShifted(id, outcomes));
        var pairs = new ArrayList<>(collidedPairs);
        for (var pair : equalizedPairs) {
            if (outcomeById(pair.firstOutcomeId()).probability()
                    == outcomeById(pair.secondOutcomeId()).probability()) {
                pairs.add(pair);
                events.add(new OutcomesCollided(id, outcomes, pair.firstOutcomeId(), pair.secondOutcomeId()));
            }
        }
        this.collidedPairs = List.copyOf(pairs);
        return new SimultaneousShiftResult(events, movedAlone, directGains);
    }

    /** Measure a candidate before selecting copies, without changing the simultaneous tier's opening. */
    public int standaloneGain(SimultaneousShift candidate, int floor, int ceiling) {
        var scratch = new FutureEvent(id, outcomes, null, stalled, collidedPairs, writtenOutcome, erasures);
        scratch.applyShift(candidate.shift(), candidate.magnitude(), floor, ceiling);
        return directGain(candidate.shift(), scratch);
    }

    private int directGain(ProbabilityShift shift, FutureEvent standalone) {
        UUID target = switch (shift) {
            case ProbabilityShift.Push(var destination) -> destination;
            case ProbabilityShift.Swing(_, var destination) -> destination;
            case ProbabilityShift.Suppress _, ProbabilityShift.Collide _ -> null;
        };
        if (target == null) {
            return 0;
        }
        return Math.max(
                0,
                standalone.outcomeById(target).probability()
                        - outcomeById(target).probability());
    }

    /**
     * Integer water-filling: every movable weight moves by one common offset, clamped to its bounds, so the
     * movable total is preserved; points left over by integer rounding come from outcomes still movable, in
     * declared outcome order. Each outcome's bounds widen to include its starting weight, so the starting state is
     * always feasible and a weight that began outside {@code [floor, ceiling]} is never pushed further than it was.
     * Weights already in bounds are returned unchanged.
     */
    private Map<UUID, Integer> fitWithinBounds(
            List<Outcome> start, Map<UUID, Integer> combined, int floor, int ceiling) {
        var bounds = new LinkedHashMap<UUID, int[]>();
        start.stream()
                .filter(o -> !o.fixedWeight())
                .forEach(o -> bounds.put(
                        o.outcomeId(),
                        new int[] {Math.min(floor, o.probability()), Math.max(ceiling, o.probability())}));
        if (bounds.entrySet().stream().allMatch(bound -> {
            int probability = combined.get(bound.getKey());
            return probability >= bound.getValue()[0] && probability <= bound.getValue()[1];
        })) {
            return combined;
        }
        int freeTotal = bounds.keySet().stream().mapToInt(combined::get).sum();
        int offset = bounds.entrySet().stream()
                .mapToInt(bound -> combined.get(bound.getKey()) - bound.getValue()[0])
                .max()
                .orElseThrow();
        while (clampedTotal(combined, bounds, offset) < freeTotal) {
            offset--;
        }
        var fitted = new LinkedHashMap<>(combined);
        int surplus = clampedTotal(combined, bounds, offset) - freeTotal;
        for (var bound : bounds.entrySet()) {
            int shifted = combined.get(bound.getKey()) - offset;
            int value = Math.clamp(shifted, bound.getValue()[0], bound.getValue()[1]);
            if (surplus > 0 && shifted > bound.getValue()[0] && shifted <= bound.getValue()[1]) {
                value--;
                surplus--;
            }
            fitted.put(bound.getKey(), value);
        }
        return fitted;
    }

    private static int clampedTotal(Map<UUID, Integer> combined, Map<UUID, int[]> bounds, int offset) {
        return bounds.entrySet().stream()
                .mapToInt(bound -> Math.clamp(
                        (long) combined.get(bound.getKey()) - offset, bound.getValue()[0], bound.getValue()[1]))
                .sum();
    }

    /**
     * PUSH/SUPPRESS target the named outcome; if its weight is fixed (sealed or annihilated), the shift is declined
     * with weights unchanged as an ordinary failure. Otherwise its movement is redistributed into the other two
     * outcomes, but a fixed "other" can't absorb any of it: both others fixed → declined unchanged; exactly one fixed
     * → the sole movable other absorbs all of it; neither fixed → the proportional 3-way split. A fully clamped zero
     * move is likewise an ordinary no-op.
     */
    private Object shiftSingleOrDecline(UUID targetOutcomeId, int magnitude, int floor, int ceiling) {
        var target = outcomeById(targetOutcomeId);
        if (target.fixedWeight()) {
            return unchanged();
        }
        var others = outcomes.stream()
                .filter(o -> !o.outcomeId().equals(targetOutcomeId))
                .toList();
        var other1 = others.get(0);
        var other2 = others.get(1);

        int desiredTarget = target.probability() + magnitude;
        int actualDelta = Math.clamp(desiredTarget, floor, ceiling) - target.probability();
        if (actualDelta == 0) {
            var event = new ProbabilityShifted(id, outcomes());
            this.outcomes = event.outcomes();
            return event;
        }

        List<Outcome> shiftedOutcomes;
        if (other1.fixedWeight() && other2.fixedWeight()) {
            return unchanged();
        } else if (other1.fixedWeight() || other2.fixedWeight()) {
            var freeOther = other1.fixedWeight() ? other2 : other1;
            var rebalanced = clampPairPreservingSum(
                    target.probability() + magnitude, freeOther.probability() - magnitude, floor, ceiling);
            // The fixed other is deliberately omitted from the map — replaceProbabilities keeps it unchanged.
            shiftedOutcomes =
                    replaceProbabilities(Map.of(targetOutcomeId, rebalanced[0], freeOther.outcomeId(), rebalanced[1]));
        } else {
            shiftedOutcomes = shiftSingle(targetOutcomeId, magnitude, floor, ceiling);
        }
        var event = new ProbabilityShifted(id, shiftedOutcomes);
        this.outcomes = shiftedOutcomes;
        return event;
    }

    private Object swingOrDecline(UUID sourceOutcomeId, UUID targetOutcomeId, int magnitude, int floor, int ceiling) {
        if (Objects.equals(sourceOutcomeId, targetOutcomeId)) {
            throw new IllegalArgumentException("SWING requires distinct source and target outcomes");
        }
        var source = outcomeById(sourceOutcomeId);
        var target = outcomeById(targetOutcomeId);
        if (source.fixedWeight() || target.fixedWeight()) {
            return unchanged();
        }
        var shiftedOutcomes = swing(sourceOutcomeId, targetOutcomeId, magnitude, floor, ceiling);
        var event = new ProbabilityShifted(id, shiftedOutcomes);
        this.outcomes = shiftedOutcomes;
        return event;
    }

    /**
     * Sets both named outcomes to the integer floor of their combined midpoint and moves any one-point remainder
     * to the third outcome, preserving the 100 total within floor/ceiling; a fixed (sealed or annihilated) selection
     * or a remainder owed to a fixed third declines the shift with weights unchanged as an ordinary failure, and a
     * bound-overflow edge keeps total and bounds via a deterministic outcome-id-ordered fallback without guaranteeing
     * equality.
     * A result that leaves the pair equal is an {@link OutcomesCollided}, the Dead Heat trigger input.
     */
    private Object collideOrDecline(UUID outcomeAId, UUID outcomeBId, int floor, int ceiling) {
        if (Objects.equals(outcomeAId, outcomeBId)) {
            throw new IllegalArgumentException("COLLIDE requires distinct outcomes");
        }
        var a = outcomeById(outcomeAId);
        var b = outcomeById(outcomeBId);
        if (a.fixedWeight() || b.fixedWeight()) {
            return unchanged();
        }
        var thirds = outcomes.stream()
                .filter(o -> !o.outcomeId().equals(outcomeAId) && !o.outcomeId().equals(outcomeBId))
                .toList();
        if (thirds.size() != 1) {
            int combinedFallback = a.probability() + b.probability();
            int halfFallback = combinedFallback / 2;
            var rebalancedFallback =
                    clampPairPreservingSum(halfFallback, combinedFallback - halfFallback, floor, ceiling);
            var fallbackOutcomes =
                    replaceProbabilities(Map.of(outcomeAId, rebalancedFallback[0], outcomeBId, rebalancedFallback[1]));
            return collisionResult(outcomeAId, outcomeBId, fallbackOutcomes);
        }
        var third = thirds.getFirst();
        int combined = a.probability() + b.probability();
        int mid = combined / 2;
        int remainder = combined % 2;
        if (remainder == 1 && third.fixedWeight()) {
            return unchanged();
        }
        int thirdIdeal = third.probability() + remainder;
        boolean pairFeasible = mid >= floor && mid <= ceiling;
        boolean thirdFeasible = thirdIdeal >= floor && thirdIdeal <= ceiling;
        if (pairFeasible && thirdFeasible) {
            var rebalanced = clampPairPreservingSum(mid, mid, floor, ceiling);
            var shiftedOutcomes = replaceProbabilities(
                    Map.of(outcomeAId, rebalanced[0], outcomeBId, rebalanced[1], third.outcomeId(), thirdIdeal));
            return collisionResult(outcomeAId, outcomeBId, shiftedOutcomes);
        }
        int clampedThird = Math.clamp(thirdIdeal, floor, ceiling);
        int pairSum = 100 - clampedThird;
        var ordered = outcomeAId.compareTo(outcomeBId) <= 0
                ? new UUID[] {outcomeAId, outcomeBId}
                : new UUID[] {outcomeBId, outcomeAId};
        int firstIdeal = (pairSum + 1) / 2;
        int secondIdeal = pairSum - firstIdeal;
        var rebalanced = clampPairPreservingSum(firstIdeal, secondIdeal, floor, ceiling);
        var shiftedOutcomes = replaceProbabilities(
                Map.of(ordered[0], rebalanced[0], ordered[1], rebalanced[1], third.outcomeId(), clampedThird));
        return collisionResult(outcomeAId, outcomeBId, shiftedOutcomes);
    }

    /** Marks the pair collided only when the applied result actually left it equal. */
    private Object collisionResult(UUID outcomeAId, UUID outcomeBId, List<Outcome> shiftedOutcomes) {
        this.outcomes = shiftedOutcomes;
        if (outcomeById(outcomeAId).probability() != outcomeById(outcomeBId).probability()) {
            return new ProbabilityShifted(id, shiftedOutcomes);
        }
        var pairs = new ArrayList<>(collidedPairs);
        pairs.add(new CollidedPair(outcomeAId, outcomeBId));
        this.collidedPairs = List.copyOf(pairs);
        return new OutcomesCollided(id, shiftedOutcomes, outcomeAId, outcomeBId);
    }

    /**
     * A shift declined because it would move a fixed weight returns the current outcomes unchanged (the same
     * ordinary-failure shape as a fully clamped zero move).
     */
    private ProbabilityShifted unchanged() {
        return new ProbabilityShifted(id, outcomes());
    }

    /**
     * Locks {@code outcomeId} ({@code SEAL}) through the end of the era: the sealed outcome's probability
     * cannot move. A later shift that would have to move it is declined with weights unchanged as an
     * ordinary failure — no paradox. No legal effect changes a sealed outcome's probability.
     */
    public OutcomeSealed sealOutcome(UUID outcomeId) {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        outcomeById(outcomeId);
        var updated = outcomes.stream()
                .map(o -> o.outcomeId().equals(outcomeId)
                        ? new Outcome(o.outcomeId(), o.description(), o.probability(), true, o.annihilated())
                        : o)
                .toList();
        var event = new OutcomeSealed(id, updated);
        this.outcomes = updated;
        return event;
    }

    /**
     * Clears this event's per-era state — every outcome's sealed/annihilated flag, the collided pairs, and the written
     * outcome, and the recorded erasures — when it carries into a new era. Identity, outcome set, and
     * probabilities are preserved; only the state a new era must not inherit is cleared.
     */
    public EraStateCleared clearEraState() {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        var cleared = outcomes.stream()
                .map(o -> new Outcome(o.outcomeId(), o.description(), o.probability(), false, false))
                .toList();
        var event = new EraStateCleared(id, cleared);
        this.outcomes = cleared;
        this.collidedPairs = List.of();
        this.writtenOutcome = null;
        this.erasures = List.of();
        return event;
    }

    /**
     * Records {@code outcomeId} as this era's written outcome (a Prophet's {@code FORESIGHT}, written in action round
     * {@code roundNumber}). The first writing stands for the rest of the era: when the event is already written, or
     * the outcome was annihilated in an earlier round, nothing changes and no fact is returned.
     */
    public Optional<OutcomeWritten> writeOutcome(UUID outcomeId, int roundNumber) {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        var outcome = outcomeById(outcomeId);
        if (writtenOutcome != null || outcome.annihilated()) {
            return Optional.empty();
        }
        this.writtenOutcome = new WrittenOutcome(outcomeId, roundNumber);
        return Optional.of(new OutcomeWritten(id, outcomeId, roundNumber));
    }

    /** This era's written outcome, if a Foresight wrote one. */
    public Optional<WrittenOutcome> writtenOutcome() {
        return Optional.ofNullable(writtenOutcome);
    }

    /**
     * Erases {@code outcomeId} with proportional redistribution; see {@link #annihilateOutcomes}. Callers must check
     * {@link #canAnnihilate(UUID, int, int)} first.
     */
    public OutcomeAnnihilated annihilateOutcome(UUID outcomeId, int floor, int ceiling) {
        return annihilateOutcomes(Set.of(outcomeId), floor, ceiling, ErasureRedistribution.proportional());
    }

    /**
     * Erases {@code outcomeIds} together: each drops to zero, loses any seal, and can never win, while their combined
     * weight moves to the remaining eligible, unsealed outcomes as {@code redistribution} splits it, so every
     * probability stays the outcome's actual chance of winning. Already-annihilated outcomes are left as they are.
     * Callers must check {@link #canAnnihilate(Set, int, int, ErasureRedistribution)} first.
     */
    public OutcomeAnnihilated annihilateOutcomes(
            Set<UUID> outcomeIds, int floor, int ceiling, ErasureRedistribution redistribution) {
        if (resolved()) {
            throw new FutureEventAlreadyResolvedException(id);
        }
        var updated = erasedOutcomes(outcomeIds, floor, ceiling, redistribution)
                .orElseThrow(() -> new IllegalStateException(
                        "Erasing outcomes " + outcomeIds + " of FutureEvent " + id + " cannot stay within bounds"));
        var event = new OutcomeAnnihilated(id, updated);
        this.erasures = erasuresAfter(outcomes, updated);
        this.outcomes = updated;
        return event;
    }

    /**
     * True when erasing {@code outcomeId} alone with proportional redistribution stays within bounds; see
     * {@link #canAnnihilate(Set, int, int, ErasureRedistribution)}.
     */
    public boolean canAnnihilate(UUID outcomeId, int floor, int ceiling) {
        return canAnnihilate(Set.of(outcomeId), floor, ceiling, ErasureRedistribution.proportional());
    }

    /**
     * True when erasing {@code outcomeIds} together leaves every eligible outcome within {@code [floor, ceiling]}
     * without moving a sealed weight. False when no eligible outcome would remain, a lone survivor would pass the
     * ceiling, or a sealed survivor leaves the other one out of bounds. The answer is the same for every
     * {@code redistribution}: acceptance depends only on the absorbing outcomes' combined weight, never on its split.
     */
    public boolean canAnnihilate(Set<UUID> outcomeIds, int floor, int ceiling, ErasureRedistribution redistribution) {
        return erasedOutcomes(outcomeIds, floor, ceiling, redistribution).isPresent();
    }

    private Optional<List<Outcome>> erasedOutcomes(
            Set<UUID> outcomeIds, int floor, int ceiling, ErasureRedistribution redistribution) {
        var erased = outcomeIds.stream()
                .map(this::outcomeById)
                .filter(o -> !o.annihilated())
                .map(Outcome::outcomeId)
                .collect(Collectors.toSet());
        if (erased.isEmpty()) {
            return Optional.of(outcomes);
        }
        var absorbers = outcomes.stream()
                .filter(o -> !erased.contains(o.outcomeId()) && !o.fixedWeight())
                .toList();
        int weight = outcomes.stream()
                .filter(o -> erased.contains(o.outcomeId()))
                .mapToInt(Outcome::probability)
                .sum();
        return absorbedWeights(absorbers, weight, floor, ceiling, redistribution)
                .map(absorbed -> withErasure(erased, absorbed))
                .filter(updated -> eligibleWithinBounds(updated, floor, ceiling));
    }

    /**
     * The absorbing outcomes' new weights once they take the erased {@code weight}, or empty when they cannot hold it
     * within bounds. With no absorber left, only a weightless erasure is possible.
     */
    private Optional<Map<UUID, Integer>> absorbedWeights(
            List<Outcome> absorbers, int weight, int floor, int ceiling, ErasureRedistribution redistribution) {
        return switch (absorbers.size()) {
            case 2 -> pairAbsorbs(absorbers, weight, floor, ceiling, redistribution);
            case 1 -> {
                var absorber = absorbers.getFirst();
                yield Optional.of(Map.of(absorber.outcomeId(), absorber.probability() + weight));
            }
            default -> weight == 0 ? Optional.of(Map.of()) : Optional.empty();
        };
    }

    /**
     * Splits the erased {@code weight} between two absorbers whose combined weight fits the bounds: the written
     * outcome first, up to the ceiling, when routing applies, otherwise in proportion to their current weights.
     */
    private Optional<Map<UUID, Integer>> pairAbsorbs(
            List<Outcome> pair, int weight, int floor, int ceiling, ErasureRedistribution redistribution) {
        var first = pair.get(0);
        var second = pair.get(1);
        int pairSum = first.probability() + second.probability() + weight;
        if (pairSum < 2 * floor || pairSum > 2 * ceiling) {
            return Optional.empty();
        }
        var routed = routedAbsorber(redistribution, pair);
        if (routed.isPresent()) {
            var written = routed.get();
            var other = written.outcomeId().equals(first.outcomeId()) ? second : first;
            return Optional.of(rebalancedPair(
                    written, written.probability() + weight, other, other.probability(), floor, ceiling));
        }
        int absorbersTotal = first.probability() + second.probability();
        int firstShare = absorbersTotal == 0
                ? weight / 2
                : (int) Math.round(weight * (double) first.probability() / absorbersTotal);
        return Optional.of(rebalancedPair(
                first,
                first.probability() + firstShare,
                second,
                second.probability() + weight - firstShare,
                floor,
                ceiling));
    }

    private static Map<UUID, Integer> rebalancedPair(
            Outcome first, int firstWeight, Outcome second, int secondWeight, int floor, int ceiling) {
        var rebalanced = clampPairPreservingSum(firstWeight, secondWeight, floor, ceiling);
        return Map.of(first.outcomeId(), rebalanced[0], second.outcomeId(), rebalanced[1]);
    }

    /** The outcomes with {@code erased} annihilated at 0 and each absorber at its {@code absorbed} weight. */
    private List<Outcome> withErasure(Set<UUID> erased, Map<UUID, Integer> absorbed) {
        return outcomes.stream()
                .map(o -> erased.contains(o.outcomeId())
                        ? new Outcome(o.outcomeId(), o.description(), 0, false, true)
                        : new Outcome(
                                o.outcomeId(),
                                o.description(),
                                absorbed.getOrDefault(o.outcomeId(), o.probability()),
                                o.sealed(),
                                o.annihilated()))
                .toList();
    }

    private static boolean eligibleWithinBounds(List<Outcome> updated, int floor, int ceiling) {
        var eligible = updated.stream().filter(o -> !o.annihilated()).toList();
        return !eligible.isEmpty()
                && eligible.stream().allMatch(o -> o.probability() >= floor && o.probability() <= ceiling);
    }

    /**
     * The absorbing outcome that takes the erased weight first: the written outcome, when routing is requested, it
     * was written no later than the erasure's round, and it is one of the absorbers (so not erased, annihilated, or
     * sealed).
     */
    private Optional<Outcome> routedAbsorber(ErasureRedistribution redistribution, List<Outcome> absorbers) {
        if (!(redistribution instanceof ErasureRedistribution.WrittenOutcomeFirst(var roundNumber))
                || writtenOutcome == null
                || writtenOutcome.roundNumber() > roundNumber) {
            return Optional.empty();
        }
        return absorbers.stream()
                .filter(o -> o.outcomeId().equals(writtenOutcome.outcomeId()))
                .findFirst();
    }

    /** Single-outcome shift: clamp the target, redistribute the actual delta across the other two proportionally. */
    private List<Outcome> shiftSingle(UUID targetOutcomeId, int delta, int floor, int ceiling) {
        var target = outcomeById(targetOutcomeId);
        var others = outcomes.stream()
                .filter(o -> !o.outcomeId().equals(targetOutcomeId))
                .toList();
        var other1 = others.get(0);
        var other2 = others.get(1);

        int unclampedTarget = target.probability() + delta;
        int desiredTarget = Math.clamp(unclampedTarget, floor, ceiling);
        int actualDelta = desiredTarget - target.probability();
        if (actualDelta == 0) {
            return outcomes();
        }

        int remaining = -actualDelta;
        int othersTotal = other1.probability() + other2.probability();
        int share1 = othersTotal == 0
                ? remaining / 2
                : (int) Math.round(remaining * (double) other1.probability() / othersTotal);
        int share2 = remaining - share1;

        var rebalanced =
                clampPairPreservingSum(other1.probability() + share1, other2.probability() + share2, floor, ceiling);

        return replaceProbabilities(Map.of(
                targetOutcomeId, desiredTarget, other1.outcomeId(), rebalanced[0], other2.outcomeId(), rebalanced[1]));
    }

    /** Direct transfer between two named outcomes; the third outcome is untouched (SWING). */
    private List<Outcome> swing(UUID sourceOutcomeId, UUID targetOutcomeId, int magnitude, int floor, int ceiling) {
        if (Objects.equals(sourceOutcomeId, targetOutcomeId)) {
            throw new IllegalArgumentException("SWING requires distinct source and target outcomes");
        }
        var source = outcomeById(sourceOutcomeId);
        var target = outcomeById(targetOutcomeId);

        int actualMove =
                Math.clamp(Math.min(source.probability() - floor, ceiling - target.probability()), 0, magnitude);

        return replaceProbabilities(Map.of(
                sourceOutcomeId,
                source.probability() - actualMove,
                targetOutcomeId,
                target.probability() + actualMove));
    }

    private Outcome outcomeById(UUID outcomeId) {
        return outcomes.stream()
                .filter(o -> o.outcomeId().equals(outcomeId))
                .findFirst()
                .orElseThrow(() -> new UnknownOutcomeException(id, outcomeId));
    }

    private List<Outcome> replaceProbabilities(Map<UUID, Integer> newProbabilities) {
        return outcomes.stream()
                .map(o -> new Outcome(
                        o.outcomeId(),
                        o.description(),
                        newProbabilities.getOrDefault(o.outcomeId(), o.probability()),
                        o.sealed(),
                        o.annihilated()))
                .toList();
    }

    /**
     * Splits fixed {@code desiredFirst + desiredSecond} between two box-constrained values in one step: each
     * variable's bound accounts for the other's constraint (e.g. the first value's lower bound is raised to
     * {@code sum - ceiling} so {@code second = sum - first} cannot exceed the ceiling), so both results land
     * in {@code [floor, ceiling]} with no further iteration — valid whenever {@code sum} itself is within
     * {@code [2*floor, 2*ceiling]}.
     * Used both for two of three outcomes given the third's already-clamped value ({@code sum = 100 -
     * thirdOutcome}), and for a target/free-other pair when the remaining third outcome's weight is fixed
     * ({@code sum = 100 - fixedOutcome}). For a clamped or sealed third, {@code sum} is {@code 100} minus a value
     * within {@code [floor, ceiling]}, so the precondition holds exactly when {@code floor + 2*ceiling >= 100 and
     * 2*floor + ceiling <= 100}, enforced at startup by {@code TimelineRulesProperties}. For an annihilated third at
     * zero it holds because an erasure is accepted only when the eligible pair fits the bounds.
     *
     * @param desiredFirst the first outcome's desired probability before clamping
     * @param desiredSecond the second outcome's desired probability before clamping
     * @return the clamped pair {@code [first, second]} with the same sum as the inputs
     */
    private static int[] clampPairPreservingSum(int desiredFirst, int desiredSecond, int floor, int ceiling) {
        int sum = desiredFirst + desiredSecond;
        int lower = Math.max(floor, sum - ceiling);
        int upper = Math.min(ceiling, sum - floor);
        int clampedFirst = Math.clamp(desiredFirst, lower, upper);
        return new int[] {clampedFirst, sum - clampedFirst};
    }

    /** A private probability board has no draw result, entropy or publication history. */
    public record Board(UUID event, List<Outcome> outcomes, List<CollidedPair> collisions, WrittenOutcome writing) {
        public Board {
            outcomes = List.copyOf(outcomes);
            collisions = List.copyOf(collisions);
        }

        public FutureEvent restore() {
            return new FutureEvent(event, outcomes, null, false, collisions, writing, List.of());
        }
    }

    public Board board() {
        return new Board(id, outcomes, collidedPairs, writtenOutcome);
    }

    public UUID id() {
        return id;
    }

    public boolean resolved() {
        return resolution != null;
    }

    /** The outcome this event drew and the era it resolved in, once resolved. */
    public Optional<Resolution> resolution() {
        return Optional.ofNullable(resolution);
    }

    public boolean stalled() {
        return stalled;
    }

    /** Pairs a {@code COLLIDE} left equal this era, in application order; cleared on carry. */
    public List<CollidedPair> collidedPairs() {
        return collidedPairs;
    }

    /** True when the non-annihilated outcomes hold positive total weight — check before {@link #resolve}. */
    public boolean hasDrawableWeight() {
        return outcomes.stream()
                        .filter(o -> !o.annihilated())
                        .mapToInt(Outcome::probability)
                        .sum()
                > 0;
    }

    /** True when {@code outcomeId} is one of this event's outcomes and is not annihilated. */
    public boolean isEligible(UUID outcomeId) {
        return outcomes.stream().anyMatch(o -> o.outcomeId().equals(outcomeId) && !o.annihilated());
    }

    /** True when {@code outcomeId} is one of this event's outcomes and is already annihilated. */
    public boolean isAnnihilated(UUID outcomeId) {
        return outcomes.stream().anyMatch(o -> o.outcomeId().equals(outcomeId) && o.annihilated());
    }

    /** The ids of this event's outcomes annihilated this era. */
    public Set<UUID> annihilatedOutcomeIds() {
        return outcomes.stream()
                .filter(Outcome::annihilated)
                .map(Outcome::outcomeId)
                .collect(Collectors.toUnmodifiableSet());
    }

    /** True when {@code outcomeId} is eligible and no eligible outcome has a higher probability; a tie leads. */
    public boolean isLeadingEligible(UUID outcomeId) {
        if (!isEligible(outcomeId)) {
            return false;
        }
        var highest = outcomes.stream()
                .filter(o -> !o.annihilated())
                .mapToInt(Outcome::probability)
                .max()
                .orElseThrow();
        return outcomeById(outcomeId).probability() == highest;
    }

    public boolean isSoleLeading(UUID outcomeId) {
        if (!isEligible(outcomeId)) {
            return false;
        }
        int weight = outcomeById(outcomeId).probability();
        return weight > 0
                && outcomes.stream()
                        .filter(o -> !o.annihilated() && !o.outcomeId().equals(outcomeId))
                        .noneMatch(o -> o.probability() >= weight);
    }

    /** Consume on crossing even when fixed weights prevent the full restoration. */
    public Optional<ProbabilityShifted> fulfill(UUID target, int minimum, int floor, int ceiling) {
        int gain = minimum - outcomeById(target).probability();
        if (gain <= 0 || stalled || !isEligible(target)) {
            return Optional.empty();
        }
        var before = outcomes;
        shiftSingleOrDecline(target, gain, floor, ceiling);
        if (outcomeById(target).probability() != minimum) {
            outcomes = before;
            return Optional.empty();
        }
        return Optional.of(new ProbabilityShifted(id, outcomes()));
    }

    public List<Outcome> outcomes() {
        return List.copyOf(outcomes);
    }
}
