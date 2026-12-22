package io.github.temporalrift.timeline.domain.event;

import java.util.UUID;

/**
 * What one non-cancelled {@code ANNIHILATE} did to its target, read from the event's state before the round's
 * Annihilates applied. {@code wasLeading} includes ties. {@code erased} is false if the outcome was already
 * ineligible or this play was blocked by Tapestry. The fact feeds scoring and is not event-sourced.
 */
public record AnnihilationResolved(
        UUID gameId,
        int eraNumber,
        int roundNumber,
        UUID annihilatingPlayerId,
        UUID targetEventId,
        UUID targetOutcomeId,
        boolean erased,
        boolean wasLeading,
        boolean blockedByChainProtection,
        Boolean wasSoleLeading) {
    public AnnihilationResolved(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            UUID annihilatingPlayerId,
            UUID targetEventId,
            UUID targetOutcomeId,
            boolean erased,
            boolean wasLeading,
            boolean blockedByChainProtection) {
        this(
                gameId,
                eraNumber,
                roundNumber,
                annihilatingPlayerId,
                targetEventId,
                targetOutcomeId,
                erased,
                wasLeading,
                blockedByChainProtection,
                null);
    }
}
