package io.github.temporalrift.timeline.domain.event;

import java.util.UUID;

public record ObjectiveEvaluation(UUID playerId, UUID eventId, UUID targetOutcomeId, boolean qualified, Reason reason) {
    public enum Reason {
        QUALIFIED,
        CANCELLED,
        TARGET_REMOVED,
        NOT_CLEAN,
        NOT_SOLE_LEADER,
        NO_CONTRIBUTION,
        INSUFFICIENT_GAIN,
        INFEASIBLE,
        BLOCKED,
        NOT_LEADING,
        NOT_CAUSAL,
        REFERENCE_REMOVED,
        NO_VALID_COMPARISON,
        RESTART_INELIGIBLE
    }

    public ObjectiveEvaluation {
        if (qualified != (reason == Reason.QUALIFIED)) {
            throw new IllegalArgumentException("Qualification must agree with the objective reason");
        }
    }
}
