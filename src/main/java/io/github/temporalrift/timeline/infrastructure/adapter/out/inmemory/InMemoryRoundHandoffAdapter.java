package io.github.temporalrift.timeline.infrastructure.adapter.out.inmemory;

import java.util.Map.Entry;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;

@Component
@Profile("in-memory")
class InMemoryRoundHandoffAdapter implements RoundHandoffPort {
    private final Table<UUID, GameState> modes;
    private final Table<Coordinate, Handoff> rounds;

    InMemoryRoundHandoffAdapter(InMemoryDatabase database) {
        modes = database.table("round_game_state");
        rounds = database.table("round_handoff");
    }

    @Override
    public void selectTwoSlot(UUID gameId) {
        var current = lockGame(gameId);
        modes.put(gameId, new GameState(true, current.retiredThrough()));
    }

    private record GameState(boolean twoSlot, int retiredThrough) {}

    private GameState lockGame(UUID gameId) {
        modes.insertIfAbsent(gameId, new GameState(false, 0));
        return modes.findForUpdate(gameId).orElseThrow();
    }

    @Override
    public boolean isTwoSlot(UUID gameId) {
        return modes.find(gameId).map(GameState::twoSlot).orElse(false);
    }

    @Override
    public void retireThrough(UUID gameId, int eraNumber) {
        var current = lockGame(gameId);
        modes.put(gameId, new GameState(current.twoSlot(), Math.max(current.retiredThrough(), eraNumber)));
        rounds.entries(row -> true).stream()
                .map(Entry::getKey)
                .filter(key -> key.gameId().equals(gameId) && key.eraNumber() <= eraNumber)
                .forEach(rounds::remove);
    }

    @Override
    public Handoff lock(Coordinate coordinate) {
        if (coordinate.eraNumber() <= lockGame(coordinate.gameId()).retiredThrough()) {
            return Handoff.RETIRED;
        }
        return rounds.findForUpdate(coordinate).orElse(Handoff.EMPTY);
    }

    @Override
    public void save(Coordinate coordinate, Handoff state) {
        rounds.put(coordinate, state);
    }
}
