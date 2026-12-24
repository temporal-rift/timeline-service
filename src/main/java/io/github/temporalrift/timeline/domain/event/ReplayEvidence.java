package io.github.temporalrift.timeline.domain.event;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Per-era publication identities and the rounds observed by the upgraded publisher. */
public record ReplayEvidence(List<UUID> actions, List<UUID> copies, List<Integer> rounds) {
    public static final ReplayEvidence EMPTY = new ReplayEvidence(List.of(), List.of(), List.of());

    public ReplayEvidence {
        actions = List.copyOf(actions);
        copies = List.copyOf(copies);
        rounds = List.copyOf(rounds);
    }

    public ReplayEvidence action(UUID id) {
        return new ReplayEvidence(append(actions, id), copies, rounds);
    }

    public ReplayEvidence copy(UUID id) {
        return new ReplayEvidence(actions, append(copies, id), rounds);
    }

    public ReplayEvidence observed(int round) {
        return new ReplayEvidence(actions, copies, append(rounds, round));
    }

    public boolean complete() {
        return rounds.containsAll(List.of(1, 2, 3));
    }

    private static <T> List<T> append(List<T> values, T value) {
        if (values.contains(value)) {
            return values;
        }
        var result = new ArrayList<>(values);
        result.add(value);
        return result;
    }
}
