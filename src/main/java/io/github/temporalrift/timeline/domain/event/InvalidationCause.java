package io.github.temporalrift.timeline.domain.event;

/** Why a Weaver chain's pending link cleared without confirming. */
public enum InvalidationCause {
    /** The linked event resolved with a winning outcome other than the linked one, which was not annihilated. */
    RESOLVED_DIFFERENTLY,
    /** The linked event stalled or cascaded, or the link expired because its era ended without the event resolving. */
    NO_WINNER,
    /**
     * The linked outcome was annihilated and its Chain Conflict was cleared, or the conflict cascaded after Tapestry
     * protection was consumed against the link.
     */
    CHAIN_CONFLICT_CLEARED,
    /** Armed Tapestry absorbed an Annihilate against the link under the absorbing rule. */
    ANNIHILATE_ABSORBED,
    /** The linked outcome was erased with Chain Conflict detection disabled. */
    OUTCOME_ANNIHILATED,
    /** The game ended with the link pending. */
    GAME_ENDED
}
