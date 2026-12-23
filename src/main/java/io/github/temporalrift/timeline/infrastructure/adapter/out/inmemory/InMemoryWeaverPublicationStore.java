package io.github.temporalrift.timeline.infrastructure.adapter.out.inmemory;

import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;

@Component
@Profile("in-memory")
class InMemoryWeaverPublicationStore implements WeaverPublicationStore {
    private final Table<UUID, WeaverPublicationState> states;

    InMemoryWeaverPublicationStore(InMemoryDatabase database) {
        states = database.table("weaver_publication");
    }

    @Override
    public WeaverPublicationState lock(UUID gameId) {
        states.insertIfAbsent(gameId, new WeaverPublicationState());
        return states.findForUpdate(gameId).orElseThrow();
    }

    @Override
    public void save(UUID gameId, WeaverPublicationState state) {
        states.put(gameId, state);
    }
}
