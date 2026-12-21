package io.github.temporalrift.timeline.infrastructure.adapter.out.inmemory;

import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;

@Component
@Profile("in-memory")
class InMemoryRoundHandoffAdapter implements RoundHandoffPort {
    private final Table<UUID, Boolean> modes;
    private final Table<Coordinate, Handoff> rounds;

    InMemoryRoundHandoffAdapter(InMemoryDatabase database) {
        modes = database.table("two_slot_game");
        rounds = database.table("round_handoff");
    }

    @Override
    public void selectTwoSlot(UUID gameId) {
        modes.insertIfAbsent(gameId, true);
    }

    @Override
    public boolean isTwoSlot(UUID gameId) {
        return modes.find(gameId).isPresent();
    }

    @Override
    public Handoff lock(Coordinate coordinate) {
        return rounds.findForUpdate(coordinate).orElse(Handoff.EMPTY);
    }

    @Override
    public void save(Coordinate coordinate, Handoff state) {
        rounds.put(coordinate, state);
    }
}
