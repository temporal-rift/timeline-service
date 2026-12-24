package io.github.temporalrift.timeline.infrastructure.adapter.out.inmemory;

import java.util.Map.Entry;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;

@Component
@Profile("in-memory")
class InMemoryRoundHandoffAdapter implements RoundHandoffPort {
    private final Table<UUID, Integer> retirements;
    private final Table<Coordinate, Handoff> rounds;

    InMemoryRoundHandoffAdapter(InMemoryDatabase database) {
        retirements = database.table("round_game_state");
        rounds = database.table("round_handoff");
    }

    private int lockGame(UUID gameId) {
        retirements.insertIfAbsent(gameId, 0);
        return retirements.findForUpdate(gameId).orElseThrow();
    }

    @Override
    public void retireThrough(UUID gameId, int eraNumber) {
        var current = lockGame(gameId);
        retirements.put(gameId, Math.max(current, eraNumber));
        rounds.entries(row -> true).stream()
                .map(Entry::getKey)
                .filter(key -> key.gameId().equals(gameId) && key.eraNumber() <= eraNumber)
                .forEach(rounds::remove);
    }

    @Override
    public Handoff lock(Coordinate coordinate) {
        if (coordinate.eraNumber() <= lockGame(coordinate.gameId())) {
            return Handoff.RETIRED;
        }
        return rounds.findForUpdate(coordinate).orElse(Handoff.EMPTY);
    }

    @Override
    public void save(Coordinate coordinate, Handoff state) {
        rounds.put(coordinate, state);
    }
}
