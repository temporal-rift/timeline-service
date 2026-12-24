package io.github.temporalrift.timeline.domain.futureevent;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;

/** The comparison advances beside the real era. Only its immutable board crosses a round boundary. */
public record RevisionReplay(
        UUID player,
        UUID target,
        List<UUID> references,
        FutureEvent.Board board,
        boolean contributed,
        Integer guard,
        boolean stabilized) {
    public RevisionReplay {
        references = List.copyOf(references);
        if (references.isEmpty() || references.contains(target)) {
            throw new IllegalArgumentException("Invalid Rewrite references");
        }
    }

    public static RevisionReplay lock(
            UUID player, UUID target, EraOpeningPublished.Event opening, FutureEvent current) {
        if (!opening.eventId().equals(current.id())) {
            throw new IllegalArgumentException("Rewrite opening mismatch");
        }
        var eligible = opening.outcomes().stream()
                .filter(EraOpeningPublished.Branch::eligible)
                .toList();
        int highest = eligible.stream()
                .mapToInt(EraOpeningPublished.Branch::weight)
                .max()
                .orElseThrow();
        if (highest <= 0 || eligible.stream().noneMatch(o -> o.outcomeId().equals(target) && o.weight() < highest)) {
            throw new IllegalArgumentException("Rewrite requires a trailing opening outcome");
        }
        var leaders = eligible.stream()
                .filter(o -> o.weight() == highest)
                .map(EraOpeningPublished.Branch::outcomeId)
                .toList();
        return new RevisionReplay(player, target, leaders, current.board(), false, null, false);
    }

    public boolean excludes(EraContributions.Effect effect) {
        return effect.player().equals(player)
                && target.equals(effect.target())
                && effect.gain() > 0
                && effect.origin() != EraContributions.Origin.THREAD;
    }

    public RevisionReplay checkpoint(FutureEvent event, Integer minimum) {
        return new RevisionReplay(player, target, references, event.board(), contributed, minimum, stabilized);
    }

    public RevisionReplay advance(List<SimultaneousShift> retained, boolean removed, int floor, int ceiling) {
        var replay = board.restore();
        if (!retained.isEmpty()) {
            replay.applySimultaneousShifts(retained, floor, ceiling);
        }
        var minimum = guard;
        if (guard != null && board.writing() != null) {
            var written = board.writing().outcomeId();
            if (replay.isEligible(written)
                    && weight(board.outcomes(), written) >= guard
                    && weight(replay.outcomes(), written) < guard) {
                replay.fulfill(written, guard, floor, ceiling);
                minimum = null;
            }
        }
        return new RevisionReplay(player, target, references, replay.board(), contributed || removed, minimum, false);
    }

    public RevisionReplay react(
            List<EraContributions.Effect> effects,
            List<SimultaneousShift> shifts,
            boolean supported,
            int floor,
            int ceiling) {
        if (ParadoxDetector.detect(board.outcomes(), board.collisions()).isEmpty()) {
            return this;
        }
        var retained = new ArrayList<SimultaneousShift>();
        for (int i = 0; i < effects.size(); i++) {
            if (!excludes(effects.get(i))) {
                retained.add(shifts.get(i));
            }
        }
        var next = advance(retained, retained.size() != shifts.size(), floor, ceiling);
        return new RevisionReplay(
                player, target, references, next.board(), next.contributed(), next.guard(), supported);
    }

    public ObjectiveEvaluation evaluate(FutureEvent actual, boolean clean) {
        var reason = clean ? compare(actual, board.restore()) : Reason.NOT_CLEAN;
        return new ObjectiveEvaluation(player, board.event(), target, reason == Reason.QUALIFIED, reason);
    }

    private Reason compare(FutureEvent actual, FutureEvent replay) {
        if (!actual.isEligible(target) || !replay.isEligible(target)) {
            return Reason.TARGET_REMOVED;
        }
        if (references.stream().anyMatch(id -> !actual.isEligible(id) || !replay.isEligible(id))) {
            return Reason.REFERENCE_REMOVED;
        }
        if (!ahead(actual)) {
            return Reason.NOT_LEADING;
        }
        if (!contributed) {
            return Reason.NO_CONTRIBUTION;
        }
        if (!replay.hasDrawableWeight()
                || (!stabilized
                        && !ParadoxDetector.detect(board.outcomes(), board.collisions())
                                .isEmpty())) {
            return Reason.NO_VALID_COMPARISON;
        }
        return ahead(replay) ? Reason.NOT_CAUSAL : Reason.QUALIFIED;
    }

    private boolean ahead(FutureEvent event) {
        int finalWeight = weight(event.outcomes(), target);
        return references.stream().allMatch(id -> finalWeight > weight(event.outcomes(), id));
    }

    private static int weight(List<Outcome> outcomes, UUID id) {
        return outcomes.stream()
                .filter(o -> o.outcomeId().equals(id))
                .findFirst()
                .orElseThrow()
                .probability();
    }
}
