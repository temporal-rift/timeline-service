package io.github.temporalrift.timeline.domain.futureevent;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;

import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;

/** Private evidence for one era. A phase retains the ordered inputs even when opposing shifts cancel. */
public record EraContributions(
        List<Campaign> campaigns, List<ObjectiveEvaluation> removals, List<Phase> phases, RevisionReplay revision) {
    public EraContributions(List<Campaign> campaigns, List<ObjectiveEvaluation> removals, List<Phase> phases) {
        this(campaigns, removals, phases, null);
    }

    public EraContributions withRevision(RevisionReplay replay) {
        return new EraContributions(campaigns, removals, phases, replay);
    }

    public static final EraContributions EMPTY = new EraContributions(List.of(), List.of(), List.of());

    public EraContributions {
        campaigns = List.copyOf(campaigns);
        removals = List.copyOf(removals);
        phases = List.copyOf(phases);
    }

    public record Campaign(UUID player, UUID event, UUID target, int requiredWeight, boolean cancelled) {}

    public enum Origin {
        ORDINARY,
        THREAD,
        MIMIC
    }

    public record Effect(
            UUID identity,
            UUID player,
            Origin origin,
            UUID submittedSource,
            UUID submittedTarget,
            String kind,
            UUID source,
            UUID target,
            int magnitude,
            int gain) {
        public static Effect of(
                UUID identity,
                UUID player,
                Origin origin,
                UUID submittedSource,
                UUID submittedTarget,
                SimultaneousShift input,
                int gain) {
            var magnitude = input.magnitude();
            return switch (input.shift()) {
                case ProbabilityShift.Push(var target) ->
                    new Effect(
                            identity,
                            player,
                            origin,
                            submittedSource,
                            submittedTarget,
                            "PUSH",
                            null,
                            target,
                            magnitude,
                            gain);
                case ProbabilityShift.Swing(var source, var target) ->
                    new Effect(
                            identity,
                            player,
                            origin,
                            submittedSource,
                            submittedTarget,
                            "SWING",
                            source,
                            target,
                            magnitude,
                            gain);
                case ProbabilityShift.Suppress(var target) ->
                    new Effect(
                            identity,
                            player,
                            origin,
                            submittedSource,
                            submittedTarget,
                            "SUPPRESS",
                            null,
                            target,
                            magnitude,
                            0);
                case ProbabilityShift.Collide(var a, var b) ->
                    new Effect(
                            identity, player, origin, submittedSource, submittedTarget, "COLLIDE", a, b, magnitude, 0);
            };
        }
    }

    /** Reactive submissions have one slot per player, identified by that player within the phase. */
    public record Phase(UUID event, int round, boolean reactive, List<Outcome> opening, List<Effect> effects) {
        public Phase {
            opening = List.copyOf(opening);
            effects = List.copyOf(effects);
        }
    }

    public EraContributions append(
            List<Campaign> declarations, List<ObjectiveEvaluation> attempts, List<Phase> shifts) {
        if (!attempts.isEmpty() && !removals.isEmpty()) {
            throw new IllegalStateException("Erasure attempts already recorded for round two");
        }
        var history = new ArrayList<>(phases);
        history.addAll(shifts);
        return new EraContributions(
                declarations.isEmpty() ? campaigns : declarations,
                attempts.isEmpty() ? removals : attempts,
                history,
                revision);
    }

    public List<ObjectiveEvaluation> evaluate(EraResolutionCompleted result, Function<UUID, FutureEvent> events) {
        var evaluations = new ArrayList<ObjectiveEvaluation>();
        for (var attempt : removals) {
            evaluations.add(
                    attempt.qualified() && !clean(result, attempt.eventId())
                            ? new ObjectiveEvaluation(
                                    attempt.playerId(),
                                    attempt.eventId(),
                                    attempt.targetOutcomeId(),
                                    false,
                                    Reason.NOT_CLEAN)
                            : attempt);
        }
        for (var campaign : campaigns) {
            var reason = evaluateCampaign(campaign, result, events);
            evaluations.add(new ObjectiveEvaluation(
                    campaign.player(), campaign.event(), campaign.target(), reason == Reason.QUALIFIED, reason));
        }
        if (revision != null) {
            var id = revision.board().event();
            evaluations.add(revision.evaluate(events.apply(id), clean(result, id)));
        }
        evaluations.sort(Comparator.comparing(ObjectiveEvaluation::playerId));
        return List.copyOf(evaluations);
    }

    private Reason evaluateCampaign(
            Campaign campaign, EraResolutionCompleted result, Function<UUID, FutureEvent> events) {
        if (campaign.cancelled()) {
            return Reason.CANCELLED;
        }
        if (!clean(result, campaign.event())) {
            return Reason.NOT_CLEAN;
        }
        var target = events.apply(campaign.event()).outcomes().stream()
                .filter(branch -> branch.outcomeId().equals(campaign.target()) && !branch.annihilated())
                .findFirst();
        if (target.isEmpty()) {
            return Reason.TARGET_REMOVED;
        }
        boolean contributed = phases.stream()
                .filter(phase -> phase.event().equals(campaign.event()))
                .flatMap(phase -> phase.effects().stream())
                .anyMatch(effect -> effect.origin() == Origin.ORDINARY
                        && effect.player().equals(campaign.player())
                        && effect.target().equals(campaign.target())
                        && effect.gain() > 0);
        if (!contributed) {
            return Reason.NO_CONTRIBUTION;
        }
        return target.get().probability() >= campaign.requiredWeight() ? Reason.QUALIFIED : Reason.INSUFFICIENT_GAIN;
    }

    private static boolean clean(EraResolutionCompleted result, UUID event) {
        return result.terminalResolutions().stream()
                .anyMatch(terminal ->
                        terminal.eventId().equals(event) && terminal.terminalState() == TerminalState.OUTCOME_APPLIED);
    }
}
