package io.github.temporalrift.timeline.domain.port.out;

import io.github.temporalrift.timeline.domain.weaverchain.TapestryProtection;

/** Configured effect of armed Tapestry on an Annihilate targeting the pending link. */
public interface TapestryRulesPort {

    TapestryProtection protection();
}
