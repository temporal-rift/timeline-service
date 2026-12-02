package io.github.temporalrift.timeline.domain.event;

import java.util.UUID;

/** Service-only scoring fact. The copied card and its player are private. */
public record MimicCopyResolved(
        UUID gameId,
        int eraNumber,
        int roundNumber,
        UUID mimickingPlayerId,
        UUID targetEventId,
        UUID targetOutcomeId,
        boolean copied,
        boolean tookEffect) {}
