package io.github.temporalrift.timeline.domain.futureevent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions.Campaign;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions.Effect;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions.Origin;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions.Phase;

class EraContributionsTest {
    private final UUID game = UUID.randomUUID();
    private final UUID event = UUID.randomUUID();
    private final UUID actor = UUID.randomUUID();
    private final UUID target = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();
    private final UUID third = UUID.randomUUID();
    private final Campaign campaign = new Campaign(actor, event, target, 60, false);

    private EraResolutionCompleted terminal(TerminalState state) {
        var result = new TerminalResolution(event, 0, state, state == TerminalState.OUTCOME_APPLIED ? other : null);
        return new EraResolutionCompleted(game, 1, List.of(result));
    }

    private List<Outcome> weights(int end) {
        return List.of(
                new Outcome(target, "target", end, false, end == 0),
                new Outcome(other, "other", 90 - end),
                new Outcome(third, "third", 10));
    }

    private Phase phase(UUID owner, Origin origin, ProbabilityShift shift, int gain) {
        var input = new SimultaneousShift(shift, 10);
        var effect = Effect.of(UUID.randomUUID(), owner, origin, other, target, input, gain);
        return new Phase(event, 1, false, weights(50), List.of(effect));
    }

    private Reason evaluate(int end, Phase... phases) {
        var history = new EraContributions(List.of(campaign), List.of(), List.of(phases));
        return history.evaluate(
                        terminal(TerminalState.OUTCOME_APPLIED),
                        id -> FutureEvent.replay(id, List.of(new FutureEventDrafted(id, weights(end)))))
                .getFirst()
                .reason();
    }

    @Test
    void requiresPersonalDirectOrdinaryMovementOnTheEffectiveTarget() {
        var push = new ProbabilityShift.Push(target);
        assertThat(evaluate(60)).isEqualTo(Reason.NO_CONTRIBUTION);
        assertThat(evaluate(60, phase(other, Origin.ORDINARY, push, 10))).isEqualTo(Reason.NO_CONTRIBUTION);
        assertThat(evaluate(60, phase(actor, Origin.THREAD, push, 10))).isEqualTo(Reason.NO_CONTRIBUTION);
        assertThat(evaluate(60, phase(actor, Origin.MIMIC, push, 10))).isEqualTo(Reason.NO_CONTRIBUTION);
        assertThat(evaluate(60, phase(actor, Origin.ORDINARY, push, 0))).isEqualTo(Reason.NO_CONTRIBUTION);
        assertThat(evaluate(60, phase(actor, Origin.ORDINARY, new ProbabilityShift.Push(other), 10)))
                .isEqualTo(Reason.NO_CONTRIBUTION);
        assertThat(evaluate(60, phase(actor, Origin.ORDINARY, new ProbabilityShift.Suppress(target), 0)))
                .isEqualTo(Reason.NO_CONTRIBUTION);
        assertThat(evaluate(60, phase(actor, Origin.ORDINARY, new ProbabilityShift.Collide(other, target), 0)))
                .isEqualTo(Reason.NO_CONTRIBUTION);
    }

    @Test
    void checksFinalWeightAgainstOpeningEvenIfTheDrawChoosesAnotherBranch() {
        var push = phase(actor, Origin.ORDINARY, new ProbabilityShift.Push(target), 10);
        assertThat(evaluate(60, push)).isEqualTo(Reason.QUALIFIED);
        assertThat(evaluate(59, push)).isEqualTo(Reason.INSUFFICIENT_GAIN);
        assertThat(evaluate(0, push)).isEqualTo(Reason.TARGET_REMOVED);
        var swing = phase(actor, Origin.ORDINARY, new ProbabilityShift.Swing(other, target), 5);
        assertThat(evaluate(61, swing)).isEqualTo(Reason.QUALIFIED);
        assertThat(evaluate(60, new Phase(event, 3, true, weights(50), push.effects())))
                .isEqualTo(Reason.QUALIFIED);
    }

    @Test
    void cancellationsAndNonDrawsNeverReadFinalWeights() {
        var cancelled = new Campaign(actor, event, target, 60, true);
        var history = new EraContributions(List.of(cancelled), List.of(), List.of());
        assertThat(history.evaluate(terminal(TerminalState.OUTCOME_APPLIED), _ -> null)
                        .getFirst()
                        .reason())
                .isEqualTo(Reason.CANCELLED);
        var removal = new ObjectiveEvaluation(other, event, target, true, Reason.QUALIFIED);
        var pending = new EraContributions(List.of(campaign), List.of(removal), List.of());
        assertThat(pending.evaluate(terminal(TerminalState.CASCADED), _ -> null))
                .extracting(ObjectiveEvaluation::reason)
                .containsExactly(Reason.NOT_CLEAN, Reason.NOT_CLEAN);
    }

    @Test
    void refundPreservesTheAttemptAndPrivateTraceAcrossLaterPhasesAndReload() {
        var refused = new ObjectiveEvaluation(actor, event, target, false, Reason.INFEASIBLE);
        var shift = phase(actor, Origin.ORDINARY, new ProbabilityShift.Push(target), 10);
        var history = EraContributions.EMPTY
                .append(List.of(), List.of(refused), List.of())
                .append(List.of(), List.of(), List.of(shift));
        var mapper = JsonMapper.builder().build();
        var restored = mapper.readValue(mapper.writeValueAsString(history), EraContributions.class);

        assertThat(restored).isEqualTo(history);
        assertThat(restored.evaluate(terminal(TerminalState.OUTCOME_APPLIED), _ -> null))
                .containsExactly(refused);
        List<Campaign> declarations = List.of();
        List<Phase> phases = List.of();
        var retry = List.of(refused);
        assertThatThrownBy(() -> restored.append(declarations, retry, phases))
                .isInstanceOf(IllegalStateException.class);
    }
}
