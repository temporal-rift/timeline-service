package io.github.temporalrift.timeline.domain.event;

import java.util.UUID;

public record ForesightWritingStateChanged(
        UUID gameId, int eraNumber, UUID playerId, UUID eventId, UUID outcomeId, State state) {
    public enum State {
        ACTIVE,
        VOIDED
    }
}
