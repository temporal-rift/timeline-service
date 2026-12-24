package io.github.temporalrift.timeline.domain.event;

import java.util.HashSet;
import java.util.List;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.futureevent.Outcome;

/**
 * One affected event that retains paradox findings after its resolution phase. The event produces no outcome
 * this era and carries {@code carryForwardProbabilityState} into the next era.
 */
public record ParadoxCascaded(
        UUID gameId,
        int eraNumber,
        List<UUID> paradoxIds,
        UUID affectedEventId,
        List<Outcome> carryForwardProbabilityState,
        List<UUID> detonatedByPlayerIds) {

    public ParadoxCascaded {
        paradoxIds = List.copyOf(paradoxIds);
        if (paradoxIds.isEmpty() || new HashSet<>(paradoxIds).size() != paradoxIds.size()) {
            throw new IllegalArgumentException("paradoxIds must be nonempty and unique");
        }
        carryForwardProbabilityState = List.copyOf(carryForwardProbabilityState);
        detonatedByPlayerIds = List.copyOf(detonatedByPlayerIds);
    }
}
