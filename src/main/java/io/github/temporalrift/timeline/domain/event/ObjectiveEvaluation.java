package io.github.temporalrift.timeline.domain.event;

import java.util.UUID;

public record ObjectiveEvaluation(UUID playerId, UUID eventId, UUID targetOutcomeId, boolean qualified, Reason reason) {
    public enum Reason {
        QUALIFIED,
        CANCELLED,
        TARGET_REMOVED,
        NOT_CLEAN,
        NOT_LEADING,
        RESTART_INELIGIBLE
    }

    public ObjectiveEvaluation {
        if (qualified != (reason == Reason.QUALIFIED)) {
            throw new IllegalArgumentException("Qualification must agree with the objective reason");
        }
    }
}
