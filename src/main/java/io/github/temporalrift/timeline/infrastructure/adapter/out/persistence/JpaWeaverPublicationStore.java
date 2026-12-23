package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;

@Repository
@Profile("!in-memory")
class JpaWeaverPublicationStore implements WeaverPublicationStore {
    private final WeaverPublicationJpaRepository states;
    private final ObjectMapper mapper;

    JpaWeaverPublicationStore(WeaverPublicationJpaRepository states, ObjectMapper mapper) {
        this.states = states;
        this.mapper = mapper;
    }

    @Override
    public WeaverPublicationState lock(UUID gameId) {
        states.anchor(gameId);
        var payload = states.findByGameId(gameId).payload();
        return payload == null ? new WeaverPublicationState() : mapper.readValue(payload, WeaverPublicationState.class);
    }

    @Override
    public void save(UUID gameId, WeaverPublicationState state) {
        states.findByGameId(gameId).update(mapper.writeValueAsString(state));
    }
}
