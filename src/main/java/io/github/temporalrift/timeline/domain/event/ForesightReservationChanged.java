package io.github.temporalrift.timeline.domain.event;

import java.util.UUID;

public record ForesightReservationChanged(
        UUID gameId,
        int eraNumber,
        UUID playerId,
        int reservedEra,
        UUID catalogEventId,
        int outcomeIndex,
        Status status,
        UUID boundEventId,
        UUID boundOutcomeId) {
    public enum Status {
        RESERVED,
        ACTIVATED,
        EXPIRED
    }
}
