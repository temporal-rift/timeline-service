package io.github.temporalrift.timeline.domain.futureevent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import io.github.temporalrift.timeline.domain.event.EraStateCleared;
import io.github.temporalrift.timeline.domain.event.EventStalled;
import io.github.temporalrift.timeline.domain.event.EventUnstalled;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.OutcomeAnnihilated;
import io.github.temporalrift.timeline.domain.event.OutcomeApplied;
import io.github.temporalrift.timeline.domain.event.OutcomeSealed;
import io.github.temporalrift.timeline.domain.event.OutcomesCollided;
import io.github.temporalrift.timeline.domain.event.ProbabilityShifted;

class FutureEventTest {

    static final UUID GAME_ID = UUID.randomUUID();
    static final int ERA_NUMBER = 1;
    static final int FLOOR = 0;
    static final int CEILING = 90;

    @Test
    void resolve_rollInFirstBucket_firstOutcomeWins() {
        var id = UUID.randomUUID();
        var first = new Outcome(UUID.randomUUID(), "first", 45);
        var second = new Outcome(UUID.randomUUID(), "second", 35);
        var third = new Outcome(UUID.randomUUID(), "third", 20);
        var event = drafted(id, first, second, third);

        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));

        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(first.outcomeId());
        assertThat(outcomeApplied.gameId()).isEqualTo(GAME_ID);
        assertThat(outcomeApplied.eraNumber()).isEqualTo(ERA_NUMBER);
        assertThat(outcomeApplied.eventId()).isEqualTo(id);
        assertThat(event.resolved()).isTrue();
    }

    @Test
    void resolve_rollAtLastIndexOfFirstBucket_firstOutcomeWins() {
        var id = UUID.randomUUID();
        var first = new Outcome(UUID.randomUUID(), "first", 45);
        var second = new Outcome(UUID.randomUUID(), "second", 35);
        var third = new Outcome(UUID.randomUUID(), "third", 20);
        var event = drafted(id, first, second, third);

        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(44));

        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(first.outcomeId());
    }

    @Test
    void resolve_rollAtFirstIndexOfSecondBucket_secondOutcomeWins() {
        var id = UUID.randomUUID();
        var first = new Outcome(UUID.randomUUID(), "first", 45);
        var second = new Outcome(UUID.randomUUID(), "second", 35);
        var third = new Outcome(UUID.randomUUID(), "third", 20);
        var event = drafted(id, first, second, third);

        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(45));

        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(second.outcomeId());
    }

    @Test
    void resolve_rollAtFirstIndexOfThirdBucket_thirdOutcomeWins() {
        var id = UUID.randomUUID();
        var first = new Outcome(UUID.randomUUID(), "first", 45);
        var second = new Outcome(UUID.randomUUID(), "second", 35);
        var third = new Outcome(UUID.randomUUID(), "third", 20);
        var event = drafted(id, first, second, third);

        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(80));

        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(third.outcomeId());
    }

    @Test
    void resolve_rollAtLastIndexOfLastBucket_lastOutcomeWins() {
        var id = UUID.randomUUID();
        var first = new Outcome(UUID.randomUUID(), "first", 45);
        var second = new Outcome(UUID.randomUUID(), "second", 35);
        var third = new Outcome(UUID.randomUUID(), "third", 20);
        var event = drafted(id, first, second, third);

        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(99));

        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(third.outcomeId());
    }

    @Test
    void resolve_drawsBelowTheEligibleWeightOnly() {
        var first = new Outcome(UUID.randomUUID(), "first", 45);
        var second = new Outcome(UUID.randomUUID(), "second", 35);
        var annihilated = new Outcome(UUID.randomUUID(), "annihilated", 20, false, true);
        var event = drafted(UUID.randomUUID(), first, second, annihilated);
        var draw = FixedDraw.of(79);

        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, draw);

        assertThat(draw.lastBound()).isEqualTo(80);
        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(second.outcomeId());
    }

    @Test
    void resolve_tiedProbabilities_eitherOutcomeCanWinDependingOnRoll() {
        var higher = new Outcome(UUID.fromString("00000000-0000-0000-0000-000000000002"), "higher", 40);
        var lower = new Outcome(UUID.fromString("00000000-0000-0000-0000-000000000001"), "lower", 40);
        var third = new Outcome(UUID.randomUUID(), "third", 20);
        var eventForHigher = drafted(UUID.randomUUID(), higher, lower, third);
        var eventForLower = drafted(UUID.randomUUID(), higher, lower, third);

        var higherWins = eventForHigher.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));
        var lowerWins = eventForLower.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(40));

        assertThat(higherWins.winningOutcomeId()).isEqualTo(higher.outcomeId());
        assertThat(lowerWins.winningOutcomeId()).isEqualTo(lower.outcomeId());
    }

    @Test
    void resolve_noPositiveWeightAmongEligibleOutcomes_throws() {
        var id = UUID.randomUUID();
        var event = drafted(
                id,
                new Outcome(UUID.randomUUID(), "zeroA", 0),
                new Outcome(UUID.randomUUID(), "zeroB", 0),
                new Outcome(UUID.randomUUID(), "annihilated", 100, false, true));

        var draw = FixedDraw.of(0);
        assertThatThrownBy(() -> event.resolve(GAME_ID, ERA_NUMBER, draw)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void resolve_freshDistribution_trackEachOutcomesWeightWithinAWideStatisticalTolerance() {
        // Uses the real SecureRandom-backed source (not a fixed roll) to confirm the draw is genuinely
        // proportional to weight over many trials, not just correct at hand-picked boundaries. The 10
        // percentage-point tolerance is far wider than sampling noise at this trial count (expected standard
        // deviation is under 1 point for each outcome), so this is correct by construction, not a flaky bound.
        var random = new SecureRandom();
        var a = new Outcome(UUID.randomUUID(), "a", 33);
        var b = new Outcome(UUID.randomUUID(), "b", 33);
        var c = new Outcome(UUID.randomUUID(), "c", 34);
        var wins = new HashMap<UUID, Integer>();
        wins.put(a.outcomeId(), 0);
        wins.put(b.outcomeId(), 0);
        wins.put(c.outcomeId(), 0);
        int trials = 6000;

        for (int i = 0; i < trials; i++) {
            var event = drafted(UUID.randomUUID(), a, b, c);
            var winnerId = event.resolve(GAME_ID, ERA_NUMBER, random).winningOutcomeId();
            wins.merge(winnerId, 1, Integer::sum);
        }

        // Expected share is roughly weight/100 * trials; tolerance is a flat +/-10 percentage points of trials.
        int tolerance = trials * 10 / 100;
        assertThat(wins.get(a.outcomeId())).isBetween(trials * 33 / 100 - tolerance, trials * 33 / 100 + tolerance);
        assertThat(wins.get(b.outcomeId())).isBetween(trials * 33 / 100 - tolerance, trials * 33 / 100 + tolerance);
        assertThat(wins.get(c.outcomeId())).isBetween(trials * 34 / 100 - tolerance, trials * 34 / 100 + tolerance);
    }

    @Test
    void resolve_alreadyResolved_throws() {
        var id = UUID.randomUUID();
        var event = drafted(id, new Outcome(UUID.randomUUID(), "only", 100));
        event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));

        var draw = FixedDraw.of(0);
        assertThatThrownBy(() -> event.resolve(GAME_ID, ERA_NUMBER, draw))
                .isInstanceOf(FutureEventAlreadyResolvedException.class);
    }

    @Test
    void replay_emptyHistory_throwsNotFound() {
        var id = UUID.randomUUID();

        assertThatThrownBy(() -> FutureEvent.replay(id, List.of())).isInstanceOf(FutureEventNotFoundException.class);
    }

    @Test
    void replay_outcomeAppliedBeforeDrafted_throwsIllegalState() {
        var id = UUID.randomUUID();
        var outcomeApplied = new OutcomeApplied(GAME_ID, ERA_NUMBER, id, UUID.randomUUID(), List.of(), List.of());
        List<Object> history = List.of(outcomeApplied);

        assertThatThrownBy(() -> FutureEvent.replay(id, history)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void replay_probabilityShiftedBeforeDrafted_throwsIllegalState() {
        var id = UUID.randomUUID();
        var shifted = new ProbabilityShifted(id, List.of());
        List<Object> history = List.of(shifted);

        assertThatThrownBy(() -> FutureEvent.replay(id, history)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void replay_probabilityShiftedAfterOutcomeApplied_throwsIllegalState() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var drafted = new FutureEventDrafted(id, List.of(outcome));
        var applied = new OutcomeApplied(GAME_ID, ERA_NUMBER, id, outcome.outcomeId(), List.of(outcome), List.of());
        var shifted = new ProbabilityShifted(id, List.of(outcome));
        List<Object> history = List.of(drafted, applied, shifted);

        assertThatThrownBy(() -> FutureEvent.replay(id, history)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void replay_duplicateFutureEventDrafted_throwsIllegalState() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var drafted = new FutureEventDrafted(id, List.of(outcome));
        List<Object> history = List.of(drafted, drafted);

        assertThatThrownBy(() -> FutureEvent.replay(id, history)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void replay_draftedThenApplied_reconstructsResolvedState() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var drafted = new FutureEventDrafted(id, List.of(outcome));
        var applied = new OutcomeApplied(GAME_ID, ERA_NUMBER, id, outcome.outcomeId(), List.of(outcome), List.of());

        var event = FutureEvent.replay(id, List.of(drafted, applied));

        assertThat(event.resolved()).isTrue();
        var draw = FixedDraw.of(0);
        assertThatThrownBy(() -> event.resolve(GAME_ID, ERA_NUMBER, draw))
                .isInstanceOf(FutureEventAlreadyResolvedException.class);
    }

    private static FutureEvent drafted(UUID id, Outcome... outcomes) {
        return FutureEvent.replay(id, List.of(new FutureEventDrafted(id, List.of(outcomes))));
    }

    @Test
    void fulfillmentRestoresOnlyTheHighBoundaryAndPreservesSealedWeight() {
        var written = new Outcome(UUID.randomUUID(), "written", 55);
        var fixed = new Outcome(UUID.randomUUID(), "fixed", 25);
        var other = new Outcome(UUID.randomUUID(), "other", 20);
        var event = drafted(UUID.randomUUID(), written, fixed, other);
        event.sealOutcome(fixed.outcomeId());
        assertThat(event.fulfill(written.outcomeId(), 61, FLOOR, CEILING)).isPresent();
        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(61, 25, 14);
    }

    @Test
    void infeasibleFulfillmentLeavesThePostShiftBoardIntact() {
        var written = new Outcome(UUID.randomUUID(), "written", 55);
        var fixed = new Outcome(UUID.randomUUID(), "fixed", 40);
        var event = drafted(UUID.randomUUID(), written, fixed, new Outcome(UUID.randomUUID(), "other", 5));
        event.sealOutcome(fixed.outcomeId());
        assertThat(event.fulfill(written.outcomeId(), 61, FLOOR, CEILING)).isEmpty();
        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(55, 40, 5);
    }

    @Test
    void tiedLeaderHasNoSoleRemovalCredit() {
        var a = new Outcome(UUID.randomUUID(), "a", 40);
        var event = drafted(
                UUID.randomUUID(), a, new Outcome(UUID.randomUUID(), "b", 40), new Outcome(UUID.randomUUID(), "c", 20));
        assertThat(event.isLeadingEligible(a.outcomeId())).isTrue();
        assertThat(event.isSoleLeading(a.outcomeId())).isFalse();
    }

    @Test
    void applyShift_push_increasesTargetAndRedistributesProportionally() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(70);
        assertThat(byId(event, b.outcomeId())).isEqualTo(18);
        assertThat(byId(event, c.outcomeId())).isEqualTo(12);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_suppress_decreasesTargetAndRedistributesProportionally() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Suppress(b.outcomeId()), -20, 0, 90);

        assertThat(byId(event, b.outcomeId())).isEqualTo(10);
        assertThat(byId(event, a.outcomeId())).isEqualTo(64);
        assertThat(byId(event, c.outcomeId())).isEqualTo(26);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_push_clampedAtCeiling() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 85);
        var b = new Outcome(UUID.randomUUID(), "b", 10);
        var c = new Outcome(UUID.randomUUID(), "c", 5);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(90);
        assertThat(byId(event, b.outcomeId())).isEqualTo(7);
        assertThat(byId(event, c.outcomeId())).isEqualTo(3);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_suppress_clampedAtFloor() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 15);
        var b = new Outcome(UUID.randomUUID(), "b", 45);
        var c = new Outcome(UUID.randomUUID(), "c", 40);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -20, 0, 90);

        assertThat(byId(event, a.outcomeId())).isZero();
        assertThat(byId(event, b.outcomeId())).isEqualTo(53);
        assertThat(byId(event, c.outcomeId())).isEqualTo(47);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_push_noOpWhenTargetAlreadyAtCeiling() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 90);
        var b = new Outcome(UUID.randomUUID(), "b", 5);
        var c = new Outcome(UUID.randomUUID(), "c", 5);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(event.outcomes()).containsExactly(a, b, c);
    }

    @Test
    void applyShift_redistribution_clampExchangeEdgeCase() {
        // Target is suppressed to the floor while one of the other two outcomes is already at the
        // ceiling — its naive proportional share would push it past 90, so the exchange must redirect
        // the overflow to the third outcome.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 5);
        var b = new Outcome(UUID.randomUUID(), "b", 90);
        var c = new Outcome(UUID.randomUUID(), "c", 5);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -20, 0, 90);

        assertThat(byId(event, a.outcomeId())).isZero();
        assertThat(byId(event, b.outcomeId())).isEqualTo(90);
        assertThat(byId(event, c.outcomeId())).isEqualTo(10);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_swing_movesMagnitudeLeavingThirdOutcomeUntouched() {
        var id = UUID.randomUUID();
        var source = new Outcome(UUID.randomUUID(), "source", 50);
        var target = new Outcome(UUID.randomUUID(), "target", 30);
        var other = new Outcome(UUID.randomUUID(), "other", 20);
        var event = drafted(id, source, target, other);

        event.applyShift(new ProbabilityShift.Swing(source.outcomeId(), target.outcomeId()), 30, 0, 90);

        assertThat(byId(event, source.outcomeId())).isEqualTo(20);
        assertThat(byId(event, target.outcomeId())).isEqualTo(60);
        assertThat(byId(event, other.outcomeId())).isEqualTo(20);
    }

    @Test
    void applyShift_swing_clampedBySourceFloor() {
        var id = UUID.randomUUID();
        var source = new Outcome(UUID.randomUUID(), "source", 10);
        var target = new Outcome(UUID.randomUUID(), "target", 30);
        var other = new Outcome(UUID.randomUUID(), "other", 60);
        var event = drafted(id, source, target, other);

        event.applyShift(new ProbabilityShift.Swing(source.outcomeId(), target.outcomeId()), 30, 0, 90);

        assertThat(byId(event, source.outcomeId())).isZero();
        assertThat(byId(event, target.outcomeId())).isEqualTo(40);
        assertThat(byId(event, other.outcomeId())).isEqualTo(60);
    }

    @Test
    void applyShift_swing_clampedByTargetCeiling() {
        var id = UUID.randomUUID();
        var source = new Outcome(UUID.randomUUID(), "source", 10);
        var target = new Outcome(UUID.randomUUID(), "target", 85);
        var other = new Outcome(UUID.randomUUID(), "other", 5);
        var event = drafted(id, source, target, other);

        event.applyShift(new ProbabilityShift.Swing(source.outcomeId(), target.outcomeId()), 30, 0, 90);

        assertThat(byId(event, source.outcomeId())).isEqualTo(5);
        assertThat(byId(event, target.outcomeId())).isEqualTo(90);
        assertThat(byId(event, other.outcomeId())).isEqualTo(5);
    }

    @Test
    void applyShift_collide_equalizesTwoOutcomesPreservingSum() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(40);
        assertThat(byId(event, b.outcomeId())).isEqualTo(40);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_collide_oddCombinedTotal_equalizesExactlyMovingRemainderToThird() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 51);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 19);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(40);
        assertThat(byId(event, b.outcomeId())).isEqualTo(40);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_collide_oddLeadingPair_producesDeadHeatEligibleTie() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 31);
        var c = new Outcome(UUID.randomUUID(), "c", 19);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(40);
        assertThat(byId(event, b.outcomeId())).isEqualTo(40);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
        assertThat(sum(event)).isEqualTo(100);
        var paradoxes = ParadoxDetector.detect(event.outcomes(), event.collidedPairs());
        assertThat(paradoxes).singleElement().satisfies(paradox -> {
            assertThat(paradox.type()).isEqualTo(ParadoxType.DEAD_HEAT);
            assertThat(paradox.affectedOutcomeIds()).containsExactlyInAnyOrder(a.outcomeId(), b.outcomeId());
        });
    }

    @Test
    void applyShift_collide_lowerOddPair_tiesWithoutDeadHeat() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 25);
        var b = new Outcome(UUID.randomUUID(), "b", 26);
        var c = new Outcome(UUID.randomUUID(), "c", 49);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(25);
        assertThat(byId(event, b.outcomeId())).isEqualTo(25);
        assertThat(byId(event, c.outcomeId())).isEqualTo(50);
        assertThat(sum(event)).isEqualTo(100);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();
    }

    @Test
    void applyShift_collide_reversedSelectionOrder_isDeterministic() {
        var firstId = UUID.randomUUID();
        var secondId = UUID.randomUUID();
        var thirdId = UUID.randomUUID();
        var forward = drafted(
                UUID.randomUUID(),
                new Outcome(firstId, "a", 50),
                new Outcome(secondId, "b", 31),
                new Outcome(thirdId, "c", 19));
        var reversed = drafted(
                UUID.randomUUID(),
                new Outcome(firstId, "a", 50),
                new Outcome(secondId, "b", 31),
                new Outcome(thirdId, "c", 19));

        forward.applyShift(new ProbabilityShift.Collide(firstId, secondId), 0, 0, 90);
        reversed.applyShift(new ProbabilityShift.Collide(secondId, firstId), 0, 0, 90);

        assertThat(byId(reversed, firstId)).isEqualTo(byId(forward, firstId));
        assertThat(byId(reversed, secondId)).isEqualTo(byId(forward, secondId));
        assertThat(byId(reversed, thirdId)).isEqualTo(byId(forward, thirdId));
        assertThat(sum(reversed)).isEqualTo(100);
    }

    @Test
    void applyShift_collide_sealedThirdWithRemainder_isBlockedWithoutBreach() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 31);
        var c = new Outcome(UUID.randomUUID(), "c", 19);
        var event = drafted(id, a, b, c);
        event.sealOutcome(c.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(byId(event, b.outcomeId())).isEqualTo(31);
        assertThat(byId(event, c.outcomeId())).isEqualTo(19);
    }

    @Test
    void applyShift_suppress_oneOfTheOtherOutcomesSealed_freeOutcomeAbsorbsAllRedistribution() {
        // SUPPRESS shares PUSH's sealed-neighbor routing: b is sealed, so only c absorbs a's movement.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(b.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -20, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(30);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
        assertThat(byId(event, c.outcomeId())).isEqualTo(40);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_suppress_bothOtherOutcomesSealed_isBlockedWithoutBreach() {
        // Like PUSH with both neighbors sealed, the SUPPRESS cannot apply without moving a sealed
        // weight — declined unchanged as an ordinary failure, with no breach.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(b.outcomeId());
        event.sealOutcome(c.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -20, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
    }

    @Test
    void applyShift_push_clampedToNoOpWithSealedThird_appliesWithoutBreach() {
        // a is already at the ceiling, so the PUSH moves nothing and no sealed weight is in the
        // movement path — an ordinary no-op, not a blocked attempt.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 90);
        var b = new Outcome(UUID.randomUUID(), "b", 5);
        var c = new Outcome(UUID.randomUUID(), "c", 5);
        var event = drafted(id, a, b, c);
        event.sealOutcome(c.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(90);
        assertThat(byId(event, b.outcomeId())).isEqualTo(5);
        assertThat(byId(event, c.outcomeId())).isEqualTo(5);
    }

    @Test
    void applyShift_push_targetSealedAtCeiling_isBlockedWithoutBreach() {
        // Naming a sealed outcome is declined even when clamping would have zeroed the move anyway:
        // a blocked shift is an ordinary failure either way, never a breach.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 90);
        var b = new Outcome(UUID.randomUUID(), "b", 5);
        var c = new Outcome(UUID.randomUUID(), "c", 5);
        var event = drafted(id, a, b, c);
        event.sealOutcome(a.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(90);
        assertThat(byId(event, b.outcomeId())).isEqualTo(5);
        assertThat(byId(event, c.outcomeId())).isEqualTo(5);
    }

    @Test
    void applyShift_swing_betweenUnsealedWithSealedThird_appliesWithoutBreach() {
        // SWING only moves weight between its two named outcomes, so a sealed third outcome is never
        // in the movement path and the transfer applies normally around it.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(c.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Swing(a.outcomeId(), b.outcomeId()), 30, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(20);
        assertThat(byId(event, b.outcomeId())).isEqualTo(60);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void detect_sealedAndBlockedPush_reportsNoParadox() {
        // A sealed outcome plus a blocked shift detects nothing.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(a.outcomeId());
        event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();
    }

    @Test
    void detect_sealedAndReroutedPush_reportsNoParadox() {
        // The same Seal with a shift that applies fully around it (modified weights, sealed untouched)
        // is not a breach and detects nothing.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(b.outcomeId());
        event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(70);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
        assertThat(byId(event, c.outcomeId())).isZero();
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();
    }

    @Test
    void applyShift_collide_sealedThirdWithoutRemainder_stillEqualizes() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(c.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(result).isInstanceOf(OutcomesCollided.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(40);
        assertThat(byId(event, b.outcomeId())).isEqualTo(40);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
    }

    @Test
    void applyShift_collide_boundOverflow_preservesTotalAndBoundsDeterministically() {
        var firstId = UUID.randomUUID();
        var secondId = UUID.randomUUID();
        var thirdId = UUID.randomUUID();
        var forward = drafted(
                UUID.randomUUID(),
                new Outcome(firstId, "a", 25),
                new Outcome(secondId, "b", 24),
                new Outcome(thirdId, "c", 51));
        var reversed = drafted(
                UUID.randomUUID(),
                new Outcome(firstId, "a", 25),
                new Outcome(secondId, "b", 24),
                new Outcome(thirdId, "c", 51));

        forward.applyShift(new ProbabilityShift.Collide(firstId, secondId), 0, 0, 51);
        reversed.applyShift(new ProbabilityShift.Collide(secondId, firstId), 0, 0, 51);

        assertThat(byId(forward, thirdId)).isEqualTo(51);
        assertThat(byId(forward, firstId) + byId(forward, secondId)).isEqualTo(49);
        assertThat(sum(forward)).isEqualTo(100);
        for (var outcome : forward.outcomes()) {
            assertThat(outcome.probability()).isBetween(0, 51);
        }
        assertThat(byId(reversed, firstId)).isEqualTo(byId(forward, firstId));
        assertThat(byId(reversed, secondId)).isEqualTo(byId(forward, secondId));
        assertThat(byId(reversed, thirdId)).isEqualTo(byId(forward, thirdId));
    }

    @Test
    void applyShift_collide_clampedByCeiling() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 5);
        var b = new Outcome(UUID.randomUUID(), "b", 90);
        var c = new Outcome(UUID.randomUUID(), "c", 5);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(47);
        assertThat(byId(event, b.outcomeId())).isEqualTo(47);
        assertThat(byId(event, c.outcomeId())).isEqualTo(6);
        assertThat(byId(event, a.outcomeId())).isLessThanOrEqualTo(90);
        assertThat(byId(event, b.outcomeId())).isLessThanOrEqualTo(90);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_collide_twoOutcomeEvent_equalizesPairWithoutThird() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 60);
        var b = new Outcome(UUID.randomUUID(), "b", 40);
        var event = drafted(id, a, b);

        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(byId(event, b.outcomeId())).isEqualTo(50);
        assertThat(sum(event)).isEqualTo(100);
    }

    @Test
    void applyShift_collide_oneOutcomeSealed_isBlockedWithoutBreach() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(a.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
    }

    @Test
    void applyShift_collide_sameOutcomeTwice_throws() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        var shift = new ProbabilityShift.Collide(a.outcomeId(), a.outcomeId());

        assertThatThrownBy(() -> event.applyShift(shift, 0, 0, 90)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void applyShift_swing_sameSourceAndTarget_throws() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        var shift = new ProbabilityShift.Swing(a.outcomeId(), a.outcomeId());

        assertThatThrownBy(() -> event.applyShift(shift, 30, 0, 90)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void applyShift_swing_nullSourceOutcomeId_throwsUnknownOutcomeNotNpe() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        var shift = new ProbabilityShift.Swing(null, a.outcomeId());

        assertThatThrownBy(() -> event.applyShift(shift, 30, 0, 90)).isInstanceOf(UnknownOutcomeException.class);
    }

    @Test
    void applyShift_unknownOutcomeId_throws() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        var shift = new ProbabilityShift.Push(UUID.randomUUID());

        assertThatThrownBy(() -> event.applyShift(shift, 20, 0, 90)).isInstanceOf(UnknownOutcomeException.class);
    }

    @Test
    void applyShift_alreadyResolved_throws() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));
        var shift = new ProbabilityShift.Push(a.outcomeId());

        assertThatThrownBy(() -> event.applyShift(shift, 20, 0, 90))
                .isInstanceOf(FutureEventAlreadyResolvedException.class);
    }

    @Test
    void replay_probabilityShiftedFoldsOutcomes() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var drafted = new FutureEventDrafted(id, List.of(a, b, c));
        var shifted = new ProbabilityShifted(
                id, List.of(new Outcome(a.outcomeId(), "a", 70), new Outcome(b.outcomeId(), "b", 18), c));

        var event = FutureEvent.replay(id, List.of(drafted, shifted));

        assertThat(byId(event, a.outcomeId())).isEqualTo(70);
        assertThat(event.resolved()).isFalse();
    }

    @Test
    void markStalled_thenResolve_throwsStalled() {
        var id = UUID.randomUUID();
        var event = drafted(id, new Outcome(UUID.randomUUID(), "only", 100));

        event.markStalled();

        assertThat(event.stalled()).isTrue();
        var draw = FixedDraw.of(0);
        assertThatThrownBy(() -> event.resolve(GAME_ID, ERA_NUMBER, draw))
                .isInstanceOf(FutureEventStalledException.class);
    }

    @Test
    void markStalled_thenClearStalled_resolvesNormally() {
        var id = UUID.randomUUID();
        var winner = new Outcome(UUID.randomUUID(), "winner", 100);
        var event = drafted(id, winner);

        event.markStalled();
        event.clearStalled();

        assertThat(event.stalled()).isFalse();
        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));
        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(winner.outcomeId());
    }

    @Test
    void markStalled_alreadyResolved_throws() {
        var id = UUID.randomUUID();
        var event = drafted(id, new Outcome(UUID.randomUUID(), "only", 100));
        event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));

        assertThatThrownBy(event::markStalled).isInstanceOf(FutureEventAlreadyResolvedException.class);
    }

    @Test
    void replay_eventStalledThenEventUnstalled_reconstructsUnstalledState() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var drafted = new FutureEventDrafted(id, List.of(outcome));

        var event = FutureEvent.replay(id, List.of(drafted, new EventStalled(id), new EventUnstalled(id)));

        assertThat(event.stalled()).isFalse();
        assertThat(event.resolved()).isFalse();
    }

    @Test
    void replay_eventStalledBeforeDrafted_throwsIllegalState() {
        var id = UUID.randomUUID();
        List<Object> history = List.of(new EventStalled(id));

        assertThatThrownBy(() -> FutureEvent.replay(id, history)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void resolve_annihilatedOutcome_excludedEvenAtHighestProbability() {
        var id = UUID.randomUUID();
        var highest = new Outcome(UUID.randomUUID(), "highest", 45);
        var second = new Outcome(UUID.randomUUID(), "second", 35);
        var third = new Outcome(UUID.randomUUID(), "third", 20);
        var event = drafted(id, highest, second, third);
        event.annihilateOutcome(highest.outcomeId(), FLOOR, CEILING);

        var outcomeApplied = event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));

        assertThat(outcomeApplied.winningOutcomeId()).isEqualTo(second.outcomeId());
    }

    @Test
    void annihilateOutcome_flagSurvivesOutcomeApplied() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        event.annihilateOutcome(b.outcomeId(), FLOOR, CEILING);
        event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));

        assertThat(event.outcomes().stream()
                        .filter(o -> o.outcomeId().equals(b.outcomeId()))
                        .findFirst()
                        .orElseThrow()
                        .annihilated())
                .isTrue();
    }

    @Test
    void annihilateOutcome_unknownOutcomeId_throws() {
        var id = UUID.randomUUID();
        var event = drafted(id, new Outcome(UUID.randomUUID(), "only", 100));
        var unknownOutcomeId = UUID.randomUUID();

        assertThatThrownBy(() -> event.annihilateOutcome(unknownOutcomeId, FLOOR, CEILING))
                .isInstanceOf(UnknownOutcomeException.class);
    }

    @Test
    void canAnnihilate_lastLiveOutcome_isFalse() {
        var id = UUID.randomUUID();
        var lastLive = new Outcome(UUID.randomUUID(), "last", 90);
        var event = drafted(
                id,
                lastLive,
                new Outcome(UUID.randomUUID(), "erased-b", 10, false, true),
                new Outcome(UUID.randomUUID(), "erased-c", 0, false, true));

        assertThat(event.canAnnihilate(lastLive.outcomeId(), FLOOR, CEILING)).isFalse();
        assertThat(event.isAnnihilated(lastLive.outcomeId())).isFalse();
    }

    @Test
    void canAnnihilate_singleSurvivorWouldPassTheCeiling_isFalse() {
        var id = UUID.randomUUID();
        var target = new Outcome(UUID.randomUUID(), "target", 50);
        var survivor = new Outcome(UUID.randomUUID(), "survivor", 50);
        var event = drafted(id, target, survivor, new Outcome(UUID.randomUUID(), "erased", 0, false, true));

        assertThat(event.canAnnihilate(target.outcomeId(), FLOOR, CEILING)).isFalse();
    }

    @Test
    void canAnnihilate_twoEligibleSurvivors_isTrue() {
        var id = UUID.randomUUID();
        var target = new Outcome(UUID.randomUUID(), "target", 34);
        var event =
                drafted(id, new Outcome(UUID.randomUUID(), "a", 33), new Outcome(UUID.randomUUID(), "b", 33), target);

        assertThat(event.canAnnihilate(target.outcomeId(), FLOOR, CEILING)).isTrue();
    }

    @Test
    void canAnnihilate_sealedSurvivorLeavesTheOtherPastTheCeiling_isFalse() {
        var id = UUID.randomUUID();
        var target = new Outcome(UUID.randomUUID(), "target", 35);
        var event = drafted(
                id,
                new Outcome(UUID.randomUUID(), "sealed", 5, true, false),
                new Outcome(UUID.randomUUID(), "free", 60),
                target);

        assertThat(event.canAnnihilate(target.outcomeId(), FLOOR, CEILING)).isFalse();
    }

    @Test
    void canAnnihilate_alreadyAnnihilated_isTrueAndReErasingChangesNothing() {
        var id = UUID.randomUUID();
        var erased = new Outcome(UUID.randomUUID(), "erased", 0, false, true);
        var event =
                drafted(id, new Outcome(UUID.randomUUID(), "a", 50), new Outcome(UUID.randomUUID(), "b", 50), erased);
        var before = event.outcomes();

        assertThat(event.canAnnihilate(erased.outcomeId(), FLOOR, CEILING)).isTrue();
        assertThat(event.annihilateOutcome(erased.outcomeId(), FLOOR, CEILING).outcomes())
                .isEqualTo(before);
    }

    @Test
    void annihilateOutcome_outOfBounds_throwsWithoutChangingState() {
        var id = UUID.randomUUID();
        var target = new Outcome(UUID.randomUUID(), "target", 50);
        var event = drafted(
                id,
                target,
                new Outcome(UUID.randomUUID(), "b", 50),
                new Outcome(UUID.randomUUID(), "c", 0, false, true));
        var before = event.outcomes();
        var targetId = target.outcomeId();

        assertThatThrownBy(() -> event.annihilateOutcome(targetId, FLOOR, CEILING))
                .isInstanceOf(IllegalStateException.class);
        assertThat(event.outcomes()).isEqualTo(before);
    }

    @Test
    void annihilateOutcome_freshEvent_splitsTheErasedWeightEvenly() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 33);
        var b = new Outcome(UUID.randomUUID(), "b", 33);
        var c = new Outcome(UUID.randomUUID(), "c", 34);
        var event = drafted(id, a, b, c);

        var erased = event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);

        assertThat(erased.outcomes()).isEqualTo(event.outcomes());
        assertThat(probabilities(event, a, b, c)).containsExactly(50, 50, 0);
        assertThat(event.isAnnihilated(c.outcomeId())).isTrue();
    }

    @Test
    void annihilateOutcome_redistributionIsCappedAtTheCeiling() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 85);
        var b = new Outcome(UUID.randomUUID(), "b", 5);
        var c = new Outcome(UUID.randomUUID(), "c", 10);
        var event = drafted(id, a, b, c);

        event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(90, 10, 0);
    }

    @Test
    void annihilateOutcome_sealedSurvivorKeepsItsWeight() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 40, true, false);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 30);
        var event = drafted(id, a, b, c);

        event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(40, 60, 0);
        assertThat(event.outcomes().getFirst().sealed()).isTrue();
    }

    @Test
    void annihilateOutcome_zeroWeightOutcome_movesNothing() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 90);
        var b = new Outcome(UUID.randomUUID(), "b", 10);
        var c = new Outcome(UUID.randomUUID(), "c", 0);
        var event = drafted(id, a, b, c);

        event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(90, 10, 0);
        assertThat(event.isAnnihilated(c.outcomeId())).isTrue();
    }

    @Test
    void annihilateOutcome_sealedTarget_losesItsSealAndWeight() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 33);
        var b = new Outcome(UUID.randomUUID(), "b", 33);
        var c = new Outcome(UUID.randomUUID(), "c", 34, true, false);
        var event = drafted(id, a, b, c);

        event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(50, 50, 0);
        assertThat(event.outcomes().get(2).sealed()).isFalse();
        assertThat(event.outcomes().get(2).annihilated()).isTrue();
    }

    @Test
    void isAnnihilated_erasedOutcome_returnsTrue() {
        var id = UUID.randomUUID();
        var erased = new Outcome(UUID.randomUUID(), "erased", 50, false, true);
        var event = drafted(id, erased, new Outcome(UUID.randomUUID(), "live", 50));

        assertThat(event.isAnnihilated(erased.outcomeId())).isTrue();
        assertThat(event.isEligible(erased.outcomeId())).isFalse();
    }

    @Test
    void annihilateOutcome_alreadyResolved_throws() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var event = drafted(id, outcome);
        event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));
        var outcomeId = outcome.outcomeId();

        assertThatThrownBy(() -> event.annihilateOutcome(outcomeId, FLOOR, CEILING))
                .isInstanceOf(FutureEventAlreadyResolvedException.class);
    }

    @Test
    void sealOutcome_marksOutcomeSealed() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        event.sealOutcome(a.outcomeId());

        assertThat(event.outcomes().stream()
                        .filter(o -> o.outcomeId().equals(a.outcomeId()))
                        .findFirst()
                        .orElseThrow()
                        .sealed())
                .isTrue();
    }

    @Test
    void sealOutcome_unknownOutcomeId_throws() {
        var id = UUID.randomUUID();
        var event = drafted(id, new Outcome(UUID.randomUUID(), "only", 100));
        var unknownOutcomeId = UUID.randomUUID();

        assertThatThrownBy(() -> event.sealOutcome(unknownOutcomeId)).isInstanceOf(UnknownOutcomeException.class);
    }

    @Test
    void sealOutcome_alreadyResolved_throws() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var event = drafted(id, outcome);
        event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));
        var outcomeId = outcome.outcomeId();

        assertThatThrownBy(() -> event.sealOutcome(outcomeId)).isInstanceOf(FutureEventAlreadyResolvedException.class);
    }

    @Test
    void applyShift_push_targetSealed_isBlockedWithoutBreach() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(a.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
    }

    @Test
    void applyShift_suppress_targetSealed_isBlockedWithoutBreach() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(b.outcomeId());

        event.applyShift(new ProbabilityShift.Suppress(b.outcomeId()), -20, 0, 90);

        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
    }

    @Test
    void applyShift_swing_sourceSealed_isBlockedWithoutBreach() {
        var id = UUID.randomUUID();
        var source = new Outcome(UUID.randomUUID(), "source", 50);
        var target = new Outcome(UUID.randomUUID(), "target", 30);
        var other = new Outcome(UUID.randomUUID(), "other", 20);
        var event = drafted(id, source, target, other);
        event.sealOutcome(source.outcomeId());

        event.applyShift(new ProbabilityShift.Swing(source.outcomeId(), target.outcomeId()), 30, 0, 90);

        assertThat(byId(event, source.outcomeId())).isEqualTo(50);
        assertThat(byId(event, target.outcomeId())).isEqualTo(30);
    }

    @Test
    void applyShift_swing_targetSealed_isBlockedWithoutBreach() {
        var id = UUID.randomUUID();
        var source = new Outcome(UUID.randomUUID(), "source", 50);
        var target = new Outcome(UUID.randomUUID(), "target", 30);
        var other = new Outcome(UUID.randomUUID(), "other", 20);
        var event = drafted(id, source, target, other);
        event.sealOutcome(target.outcomeId());

        event.applyShift(new ProbabilityShift.Swing(source.outcomeId(), target.outcomeId()), 30, 0, 90);

        assertThat(byId(event, source.outcomeId())).isEqualTo(50);
        assertThat(byId(event, target.outcomeId())).isEqualTo(30);
    }

    @Test
    void applyShift_push_oneOfTheOtherOutcomesSealed_freeOutcomeAbsorbsAllRedistribution() {
        // Regression: PUSH's proportional redistribution must not touch a sealed outcome even when it is
        // neither the shift's target nor source — b is sealed here, only c may absorb a's movement.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(b.outcomeId());

        event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(70);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
        assertThat(byId(event, c.outcomeId())).isZero();
        assertThat(event.outcomes().stream()
                        .filter(o -> o.outcomeId().equals(b.outcomeId()))
                        .findFirst()
                        .orElseThrow()
                        .sealed())
                .isTrue();
    }

    @Test
    void applyShift_push_bothOtherOutcomesSealed_isBlockedWithoutBreach() {
        // Neither of the two non-target outcomes can absorb the redistribution, so the PUSH cannot apply
        // at all without touching a sealed outcome — this is itself a breach, on the sealed neighbors.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(b.outcomeId());
        event.sealOutcome(c.outcomeId());

        var result = event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
    }

    @Test
    void applyShift_unaffectedOutcomeSealFlagSurvivesAnUnrelatedShift() {
        // Regression: replaceProbabilities must preserve sealed/annihilated flags on outcomes it rewrites
        // the probability of, not just the outcome the shift directly targeted.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(b.outcomeId());

        event.applyShift(new ProbabilityShift.Push(a.outcomeId()), 20, 0, 90);

        assertThat(event.outcomes().stream()
                        .filter(o -> o.outcomeId().equals(b.outcomeId()))
                        .findFirst()
                        .orElseThrow()
                        .sealed())
                .isTrue();
    }

    @Test
    void clearEraState_clearsSealAndAnnihilation() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = FutureEvent.replay(
                id,
                List.of(
                        new FutureEventDrafted(id, List.of(a, b, c)),
                        new OutcomeSealed(id, List.of(new Outcome(a.outcomeId(), "a", 50, true, false), b, c)),
                        new OutcomeAnnihilated(
                                id,
                                List.of(
                                        new Outcome(a.outcomeId(), "a", 50, true, false),
                                        new Outcome(b.outcomeId(), "b", 30, false, true),
                                        c))));

        var fact = event.clearEraState();

        assertThat(event.outcomes().stream().noneMatch(Outcome::sealed)).isTrue();
        assertThat(event.outcomes().stream().noneMatch(Outcome::annihilated)).isTrue();
        assertThat(fact.eventId()).isEqualTo(id);
        assertThat(fact.outcomes()).allSatisfy(o -> {
            assertThat(o.sealed()).isFalse();
            assertThat(o.annihilated()).isFalse();
        });
    }

    @Test
    void clearEraState_preservesIdentityOutcomeSetAndProbabilities() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(a.outcomeId());

        event.clearEraState();

        assertThat(event.id()).isEqualTo(id);
        assertThat(event.outcomes())
                .extracting(Outcome::outcomeId)
                .containsExactlyInAnyOrder(a.outcomeId(), b.outcomeId(), c.outcomeId());
        assertThat(byId(event, a.outcomeId())).isEqualTo(50);
        assertThat(byId(event, b.outcomeId())).isEqualTo(30);
        assertThat(byId(event, c.outcomeId())).isEqualTo(20);
    }

    @Test
    void clearEraState_noPerEraStateSet_isANoOp() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 100);
        var event = drafted(id, a);

        event.clearEraState();

        assertThat(byId(event, a.outcomeId())).isEqualTo(100);
    }

    @Test
    void clearEraState_alreadyResolved_throws() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var event = drafted(id, outcome);
        event.resolve(GAME_ID, ERA_NUMBER, FixedDraw.of(0));

        assertThatThrownBy(event::clearEraState).isInstanceOf(FutureEventAlreadyResolvedException.class);
    }

    @Test
    void replay_reproducesClearedStateAfterEraStateCleared() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 50);
        var drafted = new FutureEventDrafted(id, List.of(a, b));
        var sealed = new OutcomeSealed(id, List.of(new Outcome(a.outcomeId(), "a", 50, true, false), b));
        var cleared = new EraStateCleared(id, List.of(a, b));

        var event = FutureEvent.replay(id, List.of(drafted, sealed, cleared));

        assertThat(event.outcomes().stream().noneMatch(Outcome::sealed)).isTrue();
        assertThat(event.resolved()).isFalse();
    }

    @Test
    void replay_eraStateClearedAfterOutcomeApplied_throwsIllegalState() {
        var id = UUID.randomUUID();
        var outcome = new Outcome(UUID.randomUUID(), "only", 100);
        var drafted = new FutureEventDrafted(id, List.of(outcome));
        var applied = new OutcomeApplied(GAME_ID, ERA_NUMBER, id, outcome.outcomeId(), List.of(outcome), List.of());
        var cleared = new EraStateCleared(id, List.of(outcome));
        List<Object> history = List.of(drafted, applied, cleared);

        assertThatThrownBy(() -> FutureEvent.replay(id, history)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void isLeadingEligible_ignoresAnAnnihilatedHigherOutcome() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(UUID.randomUUID(), a, b, c);

        event.annihilateOutcome(a.outcomeId(), FLOOR, CEILING);

        assertThat(event.isEligible(a.outcomeId())).isFalse();
        assertThat(event.isLeadingEligible(a.outcomeId())).isFalse();
        assertThat(event.isLeadingEligible(b.outcomeId())).isTrue();
        assertThat(event.isLeadingEligible(c.outcomeId())).isFalse();
    }

    @Test
    void hasDrawableWeight_noneAnnihilated_isTrue() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        assertThat(event.hasDrawableWeight()).isTrue();
    }

    @Test
    void hasDrawableWeight_oneAnnihilated_isTrue() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        event.annihilateOutcome(a.outcomeId(), FLOOR, CEILING);

        assertThat(event.hasDrawableWeight()).isTrue();
    }

    @Test
    void hasDrawableWeight_twoAnnihilatedWithLiveWeight_isTrue() {
        var event = drafted(
                UUID.randomUUID(),
                new Outcome(UUID.randomUUID(), "a", 0, false, true),
                new Outcome(UUID.randomUUID(), "b", 0, false, true),
                new Outcome(UUID.randomUUID(), "c", 100));

        assertThat(event.hasDrawableWeight()).isTrue();
    }

    @Test
    void hasDrawableWeight_allThreeAnnihilated_isFalse() {
        var event = drafted(
                UUID.randomUUID(),
                new Outcome(UUID.randomUUID(), "a", 50, false, true),
                new Outcome(UUID.randomUUID(), "b", 30, false, true),
                new Outcome(UUID.randomUUID(), "c", 20, false, true));

        assertThat(event.hasDrawableWeight()).isFalse();
    }

    @Test
    void hasDrawableWeight_eligibleOutcomesAllAtZero_isFalse() {
        var event = drafted(
                UUID.randomUUID(),
                new Outcome(UUID.randomUUID(), "a", 50, false, true),
                new Outcome(UUID.randomUUID(), "b", 50, false, true),
                new Outcome(UUID.randomUUID(), "c", 0));

        assertThat(event.hasDrawableWeight()).isFalse();
    }

    @Test
    void applyShift_collide_equalizingPair_recordsCollidedPair() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        var result = event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(result).isEqualTo(new OutcomesCollided(id, event.outcomes(), a.outcomeId(), b.outcomeId()));
        assertThat(event.collidedPairs()).containsExactly(new CollidedPair(a.outcomeId(), b.outcomeId()));
    }

    @Test
    void applyShift_collide_alreadyTiedPair_leavesWeightsButArmsDeadHeat() {
        // A Collide on an already-equal pair still spends the card on forcing that tie, so it counts like any other.
        var id = UUID.randomUUID();
        var suppressed = new Outcome(UUID.randomUUID(), "suppressed", 24);
        var a = new Outcome(UUID.randomUUID(), "a", 38);
        var b = new Outcome(UUID.randomUUID(), "b", 38);
        var event = drafted(id, suppressed, a, b);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();

        var result = event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(result).isInstanceOf(OutcomesCollided.class);
        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(24, 38, 38);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .extracting(DetectedParadox::type)
                .containsExactly(ParadoxType.DEAD_HEAT);
    }

    @Test
    void applyShift_collide_sealDeclined_recordsNoCollidedPair() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);
        event.sealOutcome(a.outcomeId());

        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);

        assertThat(event.collidedPairs()).isEmpty();
    }

    @Test
    void applyShift_collide_boundFallbackLeavingPairUnequal_recordsNoCollidedPair() {
        var firstId = UUID.randomUUID();
        var secondId = UUID.randomUUID();
        var event = drafted(
                UUID.randomUUID(),
                new Outcome(firstId, "a", 25),
                new Outcome(secondId, "b", 24),
                new Outcome(UUID.randomUUID(), "c", 51));

        var result = event.applyShift(new ProbabilityShift.Collide(firstId, secondId), 0, 0, 51);

        assertThat(byId(event, firstId)).isNotEqualTo(byId(event, secondId));
        assertThat(result).isInstanceOf(ProbabilityShifted.class);
        assertThat(event.collidedPairs()).isEmpty();
    }

    @Test
    void replay_outcomesCollided_restoresCollidedPairUntilEraStateCleared() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 40);
        var b = new Outcome(UUID.randomUUID(), "b", 40);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var outcomes = List.of(a, b, c);
        var drafted = new FutureEventDrafted(id, outcomes);
        var collided = new OutcomesCollided(id, outcomes, a.outcomeId(), b.outcomeId());
        var stalled = new EventStalled(id);

        var replayed = FutureEvent.replay(id, List.of(drafted, collided, stalled));
        var carried = FutureEvent.replay(id, List.of(drafted, collided, stalled, new EraStateCleared(id, outcomes)));

        assertThat(replayed.collidedPairs()).containsExactly(new CollidedPair(a.outcomeId(), b.outcomeId()));
        assertThat(replayed.outcomes()).isEqualTo(outcomes);
        assertThat(carried.collidedPairs()).isEmpty();
    }

    @Test
    void freshEvent_gradeOneSuppressOnLeader_raisesNoParadox() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 33);
        var b = new Outcome(UUID.randomUUID(), "b", 33);
        var leader = new Outcome(UUID.randomUUID(), "leader", 34);
        var event = drafted(id, a, b, leader);

        event.applyShift(new ProbabilityShift.Suppress(leader.outcomeId()), -10, 0, 90);

        assertThat(byId(event, a.outcomeId())).isEqualTo(38);
        assertThat(byId(event, b.outcomeId())).isEqualTo(38);
        assertThat(byId(event, leader.outcomeId())).isEqualTo(24);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();
    }

    @Test
    void freshEvent_annihilateOnLeader_raisesNoParadox() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 33);
        var b = new Outcome(UUID.randomUUID(), "b", 33);
        var leader = new Outcome(UUID.randomUUID(), "leader", 34);
        var event = drafted(id, a, b, leader);

        event.annihilateOutcome(leader.outcomeId(), FLOOR, CEILING);

        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();
    }

    @Test
    void carriedTie_withoutFreshCollide_raisesNoDeadHeat_butReCollidingDoes() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 31);
        var c = new Outcome(UUID.randomUUID(), "c", 19);
        var event = drafted(id, a, b, c);
        event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0, 0, 90);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .extracting(DetectedParadox::type)
                .containsExactly(ParadoxType.DEAD_HEAT);

        event.clearEraState();

        assertThat(byId(event, a.outcomeId())).isEqualTo(40);
        assertThat(byId(event, b.outcomeId())).isEqualTo(40);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();

        event.applyShift(new ProbabilityShift.Collide(b.outcomeId(), a.outcomeId()), 0, 0, 90);

        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .extracting(DetectedParadox::type)
                .containsExactly(ParadoxType.DEAD_HEAT);
    }

    @Test
    void roundingTie_afterPush_raisesNoDeadHeat() {
        // Exact redistribution would leave 49 vs 49.33; rounding the shares ties the top at 49/49.
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 2);
        var b = new Outcome(UUID.randomUUID(), "b", 39);
        var c = new Outcome(UUID.randomUUID(), "c", 59);
        var event = drafted(id, a, b, c);

        event.applyShift(new ProbabilityShift.Push(b.outcomeId()), 10, 0, 90);

        assertThat(byId(event, b.outcomeId())).isEqualTo(49);
        assertThat(byId(event, c.outcomeId())).isEqualTo(49);
        assertThat(ParadoxDetector.detect(event.outcomes(), event.collidedPairs()))
                .isEmpty();
    }

    @Test
    void applySimultaneousShifts_loneShift_matchesApplyShift() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var sequential = drafted(UUID.randomUUID(), a, b, c);
        var simultaneous = drafted(UUID.randomUUID(), a, b, c);

        sequential.applyShift(new ProbabilityShift.Push(a.outcomeId()), 30, 0, 90);
        var result = simultaneous.applySimultaneousShifts(
                List.of(new SimultaneousShift(new ProbabilityShift.Push(a.outcomeId()), 30)), 0, 90);

        assertThat(simultaneous.outcomes()).isEqualTo(sequential.outcomes());
        assertThat(result.movedAlone()).containsExactly(true);
        assertThat(result.directGains()).containsExactly(30);
    }

    @Test
    void applySimultaneousShifts_opposingPushAndSuppress_cancelInEitherOrder() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var push = new SimultaneousShift(new ProbabilityShift.Push(a.outcomeId()), 20);
        var suppress = new SimultaneousShift(new ProbabilityShift.Suppress(a.outcomeId()), -20);

        for (var order : List.of(List.of(push, suppress), List.of(suppress, push))) {
            var event = drafted(UUID.randomUUID(), a, b, c);
            var result = event.applySimultaneousShifts(order, 0, 90);
            assertThat(result.directGains())
                    .containsExactlyElementsOf(order.getFirst() == push ? List.of(20, 0) : List.of(0, 20));

            assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(50, 30, 20);
        }
    }

    @Test
    void applySimultaneousShifts_cappedPushAndSuppress_combineFromStartingWeightsInEitherOrder() {
        var a = new Outcome(UUID.randomUUID(), "a", 80);
        var b = new Outcome(UUID.randomUUID(), "b", 12);
        var c = new Outcome(UUID.randomUUID(), "c", 8);
        var push = new SimultaneousShift(new ProbabilityShift.Push(a.outcomeId()), 20);
        var suppress = new SimultaneousShift(new ProbabilityShift.Suppress(a.outcomeId()), -20);

        for (var order : List.of(List.of(push, suppress), List.of(suppress, push))) {
            var event = drafted(UUID.randomUUID(), a, b, c);
            var result = event.applySimultaneousShifts(order, 0, 90);
            assertThat(result.directGains())
                    .containsExactlyElementsOf(order.getFirst() == push ? List.of(10, 0) : List.of(0, 10));

            // PUSH alone can only add 10 below the 90 ceiling; SUPPRESS alone removes 20.
            assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(70, 18, 12);
        }
    }

    @Test
    void directGainUsesOnlyTheSwingDestinationAndAvailableSourceWeight() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(UUID.randomUUID(), a, b, c);
        var swing = new SimultaneousShift(new ProbabilityShift.Swing(c.outcomeId(), a.outcomeId()), 30);

        var result = event.applySimultaneousShifts(List.of(swing), 5, 90);

        assertThat(result.directGains()).containsExactly(15);
    }

    @Test
    void applySimultaneousShifts_combinedOverflow_isFittedIntoBoundsPreservingTotal() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(UUID.randomUUID(), a, b, c);
        var push = new SimultaneousShift(new ProbabilityShift.Push(a.outcomeId()), 30);

        event.applySimultaneousShifts(List.of(push, push, push), 5, 90);

        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(90, 5, 5);
    }

    @Test
    void applySimultaneousShifts_fitRemainder_goesByDeclaredOutcomeOrder() {
        var a = new Outcome(UUID.randomUUID(), "a", 51);
        var b = new Outcome(UUID.randomUUID(), "b", 25);
        var c = new Outcome(UUID.randomUUID(), "c", 24);
        var event = drafted(UUID.randomUUID(), a, b, c);
        var push = new SimultaneousShift(new ProbabilityShift.Push(a.outcomeId()), 9);

        event.applySimultaneousShifts(List.of(push, push), 0, 60);

        // Summed 69/15/16: A caps at 60 and B/C share the 9 overflow points equally; the odd point stays off B.
        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(60, 19, 21);
    }

    @Test
    void applySimultaneousShifts_sameRoundPushOnCollidedPair_breaksTheTie() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(UUID.randomUUID(), a, b, c);

        var result = event.applySimultaneousShifts(
                List.of(
                        new SimultaneousShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0),
                        new SimultaneousShift(new ProbabilityShift.Push(b.outcomeId()), 20)),
                0,
                90);

        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(26, 60, 14);
        assertThat(event.collidedPairs()).isEmpty();
        assertThat(result.events()).singleElement().isInstanceOf(ProbabilityShifted.class);
    }

    @Test
    void applySimultaneousShifts_duplicateCollides_countOnceAndRecordThePair() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(id, a, b, c);

        var result = event.applySimultaneousShifts(
                List.of(
                        new SimultaneousShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0),
                        new SimultaneousShift(new ProbabilityShift.Collide(b.outcomeId(), a.outcomeId()), 0)),
                0,
                90);

        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(40, 40, 20);
        assertThat(event.collidedPairs()).containsExactly(new CollidedPair(a.outcomeId(), b.outcomeId()));
        assertThat(result.events()).hasSize(2).last().isInstanceOf(OutcomesCollided.class);
        assertThat(result.movedAlone()).containsExactly(true, true);
        assertThat(result.directGains()).containsExactly(0, 0);
    }

    @Test
    void applySimultaneousShifts_sealedOutcome_staysFixedAndDeclinedShiftDidNotMove() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 30);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var event = drafted(UUID.randomUUID(), a, b, c);
        event.sealOutcome(b.outcomeId());

        var result = event.applySimultaneousShifts(
                List.of(
                        new SimultaneousShift(new ProbabilityShift.Push(a.outcomeId()), 20),
                        new SimultaneousShift(new ProbabilityShift.Push(b.outcomeId()), 20),
                        new SimultaneousShift(new ProbabilityShift.Suppress(a.outcomeId()), -10)),
                0,
                90);

        assertThat(event.outcomes()).extracting(Outcome::probability).containsExactly(60, 30, 10);
        assertThat(result.movedAlone()).containsExactly(true, false, true);
        assertThat(result.directGains()).containsExactly(20, 0, 0);
    }

    @Test
    void applySimultaneousShifts_everyInputOrder_producesTheSameStateAndReplaysIdentically() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 45);
        var b = new Outcome(UUID.randomUUID(), "b", 35);
        var c = new Outcome(UUID.randomUUID(), "c", 20);
        var shifts = List.of(
                new SimultaneousShift(new ProbabilityShift.Collide(a.outcomeId(), b.outcomeId()), 0),
                new SimultaneousShift(new ProbabilityShift.Swing(c.outcomeId(), a.outcomeId()), 15),
                new SimultaneousShift(new ProbabilityShift.Push(a.outcomeId()), 30),
                new SimultaneousShift(new ProbabilityShift.Suppress(b.outcomeId()), -10));
        var reference = drafted(id, a, b, c);
        reference.applySimultaneousShifts(shifts, 5, 60);

        for (var order : permutations(shifts)) {
            var event = drafted(id, a, b, c);
            var result = event.applySimultaneousShifts(order, 5, 60);
            var history = new ArrayList<Object>();
            history.add(new FutureEventDrafted(id, List.of(a, b, c)));
            history.addAll(result.events());
            var replayed = FutureEvent.replay(id, history);

            assertThat(event.outcomes()).isEqualTo(reference.outcomes());
            assertThat(event.collidedPairs()).isEqualTo(reference.collidedPairs());
            assertThat(replayed.outcomes()).isEqualTo(reference.outcomes());
            assertThat(replayed.collidedPairs()).isEqualTo(reference.collidedPairs());
            assertThat(sum(event)).isEqualTo(100);
        }
    }

    @Test
    void applyShift_suppressAfterErasure_movesWeightOnlyToTheEligibleSurvivor() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 50);
        var c = new Outcome(UUID.randomUUID(), "c", 0, false, true);
        var event = drafted(UUID.randomUUID(), a, b, c);

        event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -30, FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(20, 80, 0);
    }

    @Test
    void applyShift_namingAnErasedOutcome_isDeclinedWithWeightsUnchanged() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 50);
        var c = new Outcome(UUID.randomUUID(), "c", 0, false, true);
        var event = drafted(UUID.randomUUID(), a, b, c);
        var before = event.outcomes();

        event.applyShift(new ProbabilityShift.Push(c.outcomeId()), 20, FLOOR, CEILING);
        event.applyShift(new ProbabilityShift.Swing(a.outcomeId(), c.outcomeId()), 20, FLOOR, CEILING);
        event.applyShift(new ProbabilityShift.Swing(c.outcomeId(), a.outcomeId()), 20, FLOOR, CEILING);
        var collide = event.applyShift(new ProbabilityShift.Collide(a.outcomeId(), c.outcomeId()), 0, FLOOR, CEILING);

        assertThat(event.outcomes()).isEqualTo(before);
        assertThat(collide).isInstanceOf(ProbabilityShifted.class);
        assertThat(event.collidedPairs()).isEmpty();
    }

    @Test
    void oneErasure_laterShiftsCannotMakeAnOutcomeCertain() {
        var a = new Outcome(UUID.randomUUID(), "a", 33);
        var b = new Outcome(UUID.randomUUID(), "b", 33);
        var c = new Outcome(UUID.randomUUID(), "c", 34);
        var event = drafted(UUID.randomUUID(), a, b, c);

        event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);
        event.applyShift(new ProbabilityShift.Suppress(b.outcomeId()), -30, FLOOR, CEILING);
        event.applyShift(new ProbabilityShift.Swing(b.outcomeId(), a.outcomeId()), 10, FLOOR, CEILING);
        event.applyShift(new ProbabilityShift.Swing(b.outcomeId(), a.outcomeId()), 10, FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(90, 10, 0);
    }

    @Test
    void carriedErasure_blocksASecondErasureAndKeepsDrawableWeight() {
        var id = UUID.randomUUID();
        var a = new Outcome(UUID.randomUUID(), "a", 33);
        var b = new Outcome(UUID.randomUUID(), "b", 33);
        var c = new Outcome(UUID.randomUUID(), "c", 34);
        var event = drafted(id, a, b, c);
        event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);
        event.markStalled();
        event.clearEraState();
        event.clearStalled();

        event.annihilateOutcome(c.outcomeId(), FLOOR, CEILING);

        assertThat(event.canAnnihilate(b.outcomeId(), FLOOR, CEILING)).isFalse();
        event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -30, FLOOR, CEILING);
        event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -10, FLOOR, CEILING);
        event.applyShift(new ProbabilityShift.Suppress(a.outcomeId()), -10, FLOOR, CEILING);
        assertThat(probabilities(event, a, b, c)).containsExactly(10, 90, 0);
        assertThat(event.hasDrawableWeight()).isTrue();
    }

    @Test
    void clearEraState_keepsAnErasedOutcomeAtZeroAndLetsShiftsRaiseIt() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 50);
        var c = new Outcome(UUID.randomUUID(), "c", 0, false, true);
        var event = drafted(UUID.randomUUID(), a, b, c);

        event.clearEraState();
        assertThat(event.isEligible(c.outcomeId())).isTrue();
        assertThat(probabilities(event, a, b, c)).containsExactly(50, 50, 0);

        event.applyShift(new ProbabilityShift.Push(c.outcomeId()), 10, FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(45, 45, 10);
    }

    @Test
    void applySimultaneousShifts_afterErasure_fitsTheCombinedResultAroundTheErasedOutcome() {
        var a = new Outcome(UUID.randomUUID(), "a", 50);
        var b = new Outcome(UUID.randomUUID(), "b", 50);
        var c = new Outcome(UUID.randomUUID(), "c", 0, false, true);
        var event = drafted(UUID.randomUUID(), a, b, c);
        var suppress = new SimultaneousShift(new ProbabilityShift.Suppress(a.outcomeId()), -30);

        event.applySimultaneousShifts(List.of(suppress, suppress), FLOOR, CEILING);

        assertThat(probabilities(event, a, b, c)).containsExactly(10, 90, 0);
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

    private static int byId(FutureEvent event, UUID outcomeId) {
        return event.outcomes().stream()
                .filter(o -> o.outcomeId().equals(outcomeId))
                .findFirst()
                .orElseThrow()
                .probability();
    }

    private static List<Integer> probabilities(FutureEvent event, Outcome... outcomes) {
        return Arrays.stream(outcomes).map(o -> byId(event, o.outcomeId())).toList();
    }

    private static int sum(FutureEvent event) {
        return event.outcomes().stream().mapToInt(Outcome::probability).sum();
    }
}
