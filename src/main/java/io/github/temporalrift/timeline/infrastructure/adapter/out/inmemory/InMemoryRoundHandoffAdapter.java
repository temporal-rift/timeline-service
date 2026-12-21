package io.github.temporalrift.timeline.infrastructure.adapter.out.inmemory;

import java.util.Map.Entry;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;

@Component
@Profile("in-memory")
class InMemoryRoundHandoffAdapter implements RoundHandoffPort {
    private final Table<UUID, Integer> modes;
    private final Table<Coordinate, Handoff> rounds;

    InMemoryRoundHandoffAdapter(InMemoryDatabase database) {
        modes = database.table("two_slot_game");
        rounds = database.table("round_handoff");
    }

    @Override
    public void selectTwoSlot(UUID gameId) {
        modes.insertIfAbsent(gameId, 0);
    }

    @Override
    public boolean isTwoSlot(UUID gameId) {
        return modes.find(gameId).isPresent();
    }

    @Override
    public void retireThrough(UUID gameId, int eraNumber) {
        modes.findForUpdate(gameId).ifPresent(retired -> modes.put(gameId, Math.max(retired, eraNumber)));
        rounds.entries(row -> true).stream()
                .map(Entry::getKey)
                .filter(key -> key.gameId().equals(gameId) && key.eraNumber() <= eraNumber)
                .forEach(rounds::remove);
    }

    @Override
    public Handoff lock(Coordinate coordinate) {
        selectTwoSlot(coordinate.gameId());
        if (coordinate.eraNumber() <= modes.findForUpdate(coordinate.gameId()).orElseThrow()) {
            return Handoff.PROCESSED;
        }
        return rounds.findForUpdate(coordinate).orElse(Handoff.EMPTY);
    }

    @Override
    public void save(Coordinate coordinate, Handoff state) {
        rounds.put(coordinate, state);
    }
}
