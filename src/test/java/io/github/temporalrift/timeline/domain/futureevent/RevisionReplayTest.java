package io.github.temporalrift.timeline.domain.futureevent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;

class RevisionReplayTest {
    private final UUID event = UUID.randomUUID();
    private final UUID actor = UUID.randomUUID();
    private final UUID leader = UUID.randomUUID();
    private final UUID target = UUID.randomUUID();
    private final UUID third = UUID.randomUUID();

    private FutureEvent board(int a, int b, int c) {
        return new FutureEvent.Board(
                        event,
                        List.of(new Outcome(leader, "a", a), new Outcome(target, "b", b), new Outcome(third, "c", c)),
                        List.of(),
                        null)
                .restore();
    }

    private RevisionReplay lock(FutureEvent actual) {
        return RevisionReplay.lock(actor, target, EraOpeningPublished.Event.snapshot(actual), actual);
    }

    private SimultaneousShift swing(int magnitude) {
        return new SimultaneousShift(new ProbabilityShift.Swing(leader, target), magnitude);
    }

    @Test
    void aRoundTwoRewriteKeepsEarlierMovementButCannotClaimIt() {
        var opening = EraOpeningPublished.Event.snapshot(board(50, 35, 15));
        var afterRoundOne = board(35, 50, 15);
        var replay = RevisionReplay.lock(actor, target, opening, afterRoundOne);
        assertThat(replay.references()).containsExactly(leader);
        assertThat(replay.board()).isEqualTo(afterRoundOne.board());
        assertThat(replay.evaluate(afterRoundOne, true).reason()).isEqualTo(Reason.NO_CONTRIBUTION);
    }

    @Test
    void personalSwingIsNecessaryAndComparisonDoesNotMutateTheRealBoard() {
        var actual = board(50, 35, 15);
        var replay = lock(actual);
        actual.applySimultaneousShifts(List.of(swing(15)), 0, 90);
        var comparison = replay.advance(List.of(), true, 0, 90);
        assertThat(comparison.evaluate(actual, true).reason()).isEqualTo(Reason.QUALIFIED);
        assertThat(comparison.evaluate(actual, false).reason()).isEqualTo(Reason.NOT_CLEAN);
        assertThat(actual.outcomes()).extracting(Outcome::probability).containsExactly(35, 50, 15);
        assertThat(comparison.board().outcomes())
                .extracting(Outcome::probability)
                .containsExactly(50, 35, 15);
    }

    @Test
    void retainedPushRoundsAgainFromTheAlternativeOpeningAfterRecovery() {
        var actual = board(60, 25, 15);
        var replay = lock(actual).advance(List.of(), true, 0, 90);
        actual.applySimultaneousShifts(List.of(swing(15)), 0, 90);
        var mapper = JsonMapper.builder().build();
        var persisted = EraContributions.EMPTY.withRevision(replay);
        var restored = mapper.readValue(mapper.writeValueAsBytes(persisted), EraContributions.class);
        assertThat(restored).isEqualTo(persisted);
        var ally = List.of(new SimultaneousShift(new ProbabilityShift.Push(target), 10));
        actual.applySimultaneousShifts(ally, 0, 90);
        var comparison = restored.revision().advance(ally, false, 0, 90);
        assertThat(actual.outcomes()).extracting(Outcome::probability).containsExactly(38, 50, 12);
        assertThat(comparison.board().outcomes())
                .extracting(Outcome::probability)
                .containsExactly(52, 35, 13);
        assertThat(comparison.evaluate(actual, true).reason()).isEqualTo(Reason.QUALIFIED);
    }

    @Test
    void everyTiedReferenceMustBeBeatenAndAlliesAloneCannotEarnCredit() {
        var replay = lock(board(42, 16, 42));
        assertThat(replay.references()).containsExactly(leader, third);
        assertThat(replay.evaluate(board(20, 38, 42), true).reason()).isEqualTo(Reason.NOT_LEADING);
        assertThat(replay.evaluate(board(20, 45, 35), true).reason()).isEqualTo(Reason.NO_CONTRIBUTION);
        var sufficient = replay.advance(List.of(swing(30)), true, 0, 90);
        assertThat(sufficient.evaluate(board(10, 48, 42), true).reason()).isEqualTo(Reason.NOT_CAUSAL);
        var top = board(40, 40, 20);
        assertThatThrownBy(() -> lock(top)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void losingAnyReferenceOrTargetOnEitherBoardVoidsTheComparison() {
        var actual = board(35, 50, 15);
        var replay = lock(board(50, 35, 15)).advance(List.of(), true, 0, 90);
        var alternate = replay.board().restore();
        alternate.annihilateOutcome(leader, 0, 90);
        assertThat(replay.checkpoint(alternate, null).evaluate(actual, true).reason())
                .isEqualTo(Reason.REFERENCE_REMOVED);
        actual.annihilateOutcome(target, 0, 90);
        assertThat(replay.evaluate(actual, true).reason()).isEqualTo(Reason.TARGET_REMOVED);
    }

    @Test
    void aNewDeadHeatNeedsAnActualResponseAndACleanBoardSkipsReactions() {
        var replay = lock(board(50, 35, 15)).advance(List.of(), true, 0, 90);
        var actual = board(35, 50, 15);
        var tie = board(40, 40, 20);
        tie.applySimultaneousShifts(
                List.of(new SimultaneousShift(new ProbabilityShift.Collide(leader, target), 0)), 0, 90);
        var contested = replay.checkpoint(tie, null);
        assertThat(contested.evaluate(actual, true).reason()).isEqualTo(Reason.NO_VALID_COMPARISON);
        assertThat(contested
                        .react(List.of(), List.of(), true, 0, 90)
                        .evaluate(actual, true)
                        .reason())
                .isEqualTo(Reason.QUALIFIED);
        assertThat(replay.react(List.of(), List.of(), true, 0, 90)).isSameAs(replay);
    }

    @Test
    void fulfillmentIsRecomputedFromTheComparisonOpeningAndSpentOnlyOnce() {
        var start = board(60, 25, 15);
        start.writeOutcome(leader, 1);
        var comparison = lock(start).checkpoint(start, 55);
        var transfer = List.of(swing(10));
        var guarded = comparison.advance(transfer, true, 0, 90);
        assertThat(guarded.guard()).isNull();
        assertThat(guarded.board().outcomes().getFirst().probability()).isEqualTo(55);
        var spent = guarded.advance(transfer, false, 0, 90);
        assertThat(spent.board().outcomes().getFirst().probability()).isEqualTo(45);
        assertThat(start.outcomes().getFirst().probability()).isEqualTo(60);
    }

    @Test
    void reactionRemovesOnlyTheActorsPositivePushWhenTheComparisonStillHasADeadHeat() {
        var tie = board(40, 40, 20);
        tie.applySimultaneousShifts(
                List.of(new SimultaneousShift(new ProbabilityShift.Collide(leader, target), 0)), 0, 90);
        var replay = lock(board(50, 35, 15)).checkpoint(tie, null);
        var own = new SimultaneousShift(new ProbabilityShift.Push(target), 10);
        var ally = new SimultaneousShift(new ProbabilityShift.Push(leader), 10);
        var effects = List.of(
                EraContributions.Effect.of(actor, actor, EraContributions.Origin.ORDINARY, null, target, own, 10),
                EraContributions.Effect.of(third, third, EraContributions.Origin.ORDINARY, null, leader, ally, 10));
        var compared = replay.react(effects, List.of(own, ally), false, 0, 90);
        assertThat(compared.contributed()).isTrue();
        assertThat(compared.board().outcomes().getFirst().probability()).isEqualTo(50);
        assertThat(compared.evaluate(board(35, 50, 15), true).reason()).isEqualTo(Reason.QUALIFIED);
    }

    @Test
    void exclusionRequiresPositivePersonalMovementOnTheChosenTarget() {
        var replay = lock(board(50, 35, 15));
        var copy = EraContributions.Effect.of(
                UUID.randomUUID(), actor, EraContributions.Origin.MIMIC, null, target, swing(15), 15);
        var ally = EraContributions.Effect.of(
                UUID.randomUUID(), UUID.randomUUID(), EraContributions.Origin.ORDINARY, null, target, swing(15), 15);
        var blocked = EraContributions.Effect.of(
                UUID.randomUUID(), actor, EraContributions.Origin.ORDINARY, null, target, swing(15), 0);
        assertThat(replay.excludes(copy)).isTrue();
        assertThat(replay.excludes(ally)).isFalse();
        assertThat(replay.excludes(blocked)).isFalse();
    }
}
