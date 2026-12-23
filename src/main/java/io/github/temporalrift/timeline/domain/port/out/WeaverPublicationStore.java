package io.github.temporalrift.timeline.domain.port.out;

import java.util.UUID;

import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;

/** Serializes chain replacements and era closure within the publishing transaction. */
public interface WeaverPublicationStore {
    WeaverPublicationState lock(UUID gameId);

    void save(UUID gameId, WeaverPublicationState state);
}
