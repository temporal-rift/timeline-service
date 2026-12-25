package io.github.temporalrift.timeline.domain.futureevent;

import java.util.ArrayList;
import java.util.List;

/**
 * Detects paradox conditions on a {@link FutureEvent}'s final, post-effects outcome state. Plain
 * domain logic — no framework dependency — so it can run ahead of the weighted draw in the resolution use case.
 * A tie or an annihilated leader is not a paradox by itself: the draw settles both. A single call reports every
 * paradox type independently satisfied by the given state, not just the first one found.
 */
public final class ParadoxDetector {

    private ParadoxDetector() {}

    /**
     * {@code collidedPairs} is {@link FutureEvent#collidedPairs()}. Detection stays a pure function of
     * the final outcome state and this era's collision history.
     */
    public static List<DetectedParadox> detect(List<Outcome> outcomes, List<CollidedPair> collidedPairs) {
        var paradoxes = new ArrayList<DetectedParadox>();
        paradoxes.addAll(detectDeadHeat(outcomes, collidedPairs));
        paradoxes.addAll(detectImpossibleErasure(outcomes));
        return List.copyOf(paradoxes);
    }

    /**
     * Reports one {@link DetectedParadox} of type {@code DEAD_HEAT} when two or more non-annihilated outcomes share
     * the highest, positive non-annihilated probability and a {@code COLLIDE} this era equalized a pair among them —
     * {@code affectedOutcomeIds} contains every tied outcome's id. Ties reached any other way go to the draw.
     */
    private static List<DetectedParadox> detectDeadHeat(List<Outcome> outcomes, List<CollidedPair> collidedPairs) {
        var nonAnnihilated = outcomes.stream().filter(o -> !o.annihilated()).toList();
        if (nonAnnihilated.isEmpty()) {
            return List.of();
        }
        int highest =
                nonAnnihilated.stream().mapToInt(Outcome::probability).max().orElseThrow();
        var tied = nonAnnihilated.stream()
                .filter(o -> o.probability() == highest)
                .map(Outcome::outcomeId)
                .toList();
        if (highest == 0 || tied.size() < 2 || collidedPairs.stream().noneMatch(pair -> pair.within(tied))) {
            return List.of();
        }
        return List.of(new DetectedParadox(
                ParadoxType.DEAD_HEAT, tied, "Collided outcomes " + tied + " are tied at the highest eligible weight"));
    }

    /**
     * Reports one {@link DetectedParadox} of type {@code IMPOSSIBLE_ERASURE} when erasure leaves the
     * non-annihilated outcomes no weight to draw from (including none remaining) — {@code affectedOutcomeIds}
     * contains every annihilated outcome's id.
     */
    private static List<DetectedParadox> detectImpossibleErasure(List<Outcome> outcomes) {
        var annihilated = outcomes.stream()
                .filter(Outcome::annihilated)
                .map(Outcome::outcomeId)
                .toList();
        int eligibleWeight = outcomes.stream()
                .filter(o -> !o.annihilated())
                .mapToInt(Outcome::probability)
                .sum();
        if (annihilated.isEmpty() || eligibleWeight > 0) {
            return List.of();
        }
        return List.of(new DetectedParadox(
                ParadoxType.IMPOSSIBLE_ERASURE,
                annihilated,
                "Annihilated outcomes " + annihilated + " leave no eligible outcome with weight to draw"));
    }
}
