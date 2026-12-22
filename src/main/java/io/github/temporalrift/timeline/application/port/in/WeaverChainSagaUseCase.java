package io.github.temporalrift.timeline.application.port.in;

import java.util.Set;
import java.util.UUID;

/** Driving port for the cross-era Weaver chain saga. */
public interface WeaverChainSagaUseCase {

    /**
     * Validates one THREAD play — a single not-yet-resolved current-era coordinate — opening a pending link on
     * the player's chain, or privately rejecting it. Returns whether it was accepted; the caller owns the
     * accepted link's probability shift.
     */
    boolean playThread(UUID gameId, int eraNumber, UUID playerId, UUID eventId, UUID outcomeId);

    /** Arms TAPESTRY protection on a 2+ link chain, once per era, or privately rejects it. */
    void playTapestry(UUID gameId, int eraNumber, UUID playerId);

    /** Moves the chain's pending link to a different live outcome of the current era; the link stays pending. */
    void playReweave(UUID gameId, int eraNumber, UUID playerId, UUID targetEventId, UUID targetOutcomeId);

    boolean protectsPending(UUID gameId, int eraNumber, UUID eventId, UUID outcomeId);

    /** Consumes any matching current-era blocking protection before erasure. Returns whether to block this play. */
    boolean blockAnnihilate(UUID gameId, int eraNumber, UUID targetEventId, UUID targetOutcomeId);

    /**
     * Reacts after a direct Annihilate or a carried Cascade applies its erasure. Direct Annihilate must first pass
     * {@link #blockAnnihilate}. Cascade reapplies its erasure at era setup before current-era protection can arm.
     */
    void annihilateOutcome(UUID gameId, int eraNumber, UUID targetEventId, UUID targetOutcomeId);

    /**
     * Confirms or clears the game's pending chain link once its event draws a winner — the only path that
     * confirms a link: confirmed when {@code winningOutcomeId} matches the pending link's outcome. Otherwise the
     * link clears: as a cleared Chain Conflict when its outcome is among {@code annihilatedOutcomeIds}, which no
     * opponent-erased link is penalized for, or as a lost draw when it is not.
     */
    void resolvePendingLink(
            UUID gameId, int eraNumber, UUID eventId, UUID winningOutcomeId, Set<UUID> annihilatedOutcomeIds);

    /**
     * Expires the matching pending link when its event ends {@code eraNumber} without a winner — it Stalls or
     * cascades. Publishes one link invalidation without a penalty; repeated calls leave confirmed links unchanged.
     */
    void expireWinnerlessPendingLink(UUID gameId, int eraNumber, UUID eventId);

    /** Breaks the game's chain whose pending link's {@code CHAIN_CONFLICT} paradox cascaded unresolved. */
    void breakChainOnCascadedParadox(UUID gameId, int eraNumber, UUID eventId, UUID outcomeId, UUID paradoxId);

    /** Ends every open chain in the game, expiring any pending link without a completion bonus. */
    void endGame(UUID gameId);
}
