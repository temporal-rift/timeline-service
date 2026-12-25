package io.github.temporalrift.timeline.infrastructure.adapter.out.inmemory;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

@Component
@Profile("in-memory")
class InMemoryFutureEventEraIndexAdapter implements FutureEventEraIndexPort {

    private final Table<UUID, Entry> index;

    InMemoryFutureEventEraIndexAdapter(InMemoryDatabase database) {
        this.index = database.table(TableNames.FUTURE_EVENT_ERA_INDEX);
        games = database.table("objective_game");
        openings = database.table("objective_era");
        writings = database.table("objective_writing");
        reservations = database.table("objective_reservation");
        connections = database.table("objective_connections");
        contributions = database.table("objective_contributions");
        settlements = database.table("objective_settlement");
    }

    private record Era(UUID gameId, int number) {}

    private final Table<UUID, ObjectiveRules> games;
    private final Table<Era, EraOpeningPublished> openings;
    private final Table<Era, Writing> writings;
    private final Table<Era, Reservation> reservations;
    private final Table<Era, WeaverConnections> connections;
    private final Table<Era, EraContributions> contributions;

    @Override
    public Optional<EraContributions> contributions(UUID gameId, int eraNumber) {
        return contributions.findForUpdate(new Era(gameId, eraNumber));
    }

    @Override
    public void saveContributions(UUID gameId, int eraNumber, EraContributions state) {
        var key = new Era(gameId, eraNumber);
        if (openings.findForUpdate(key).isEmpty() || settlements.find(key).isPresent()) {
            throw new IllegalStateException("Cannot update contributions outside an open era");
        }
        contributions.put(key, state);
    }

    @Override
    public Optional<Integer> latestConnectionEra(UUID gameId) {
        return connections.entries(state -> true).stream()
                .map(Map.Entry::getKey)
                .filter(key -> key.gameId().equals(gameId))
                .map(Era::number)
                .max(Integer::compare);
    }

    @Override
    public Optional<WeaverConnections> readConnections(UUID gameId, int eraNumber) {
        return connections.find(new Era(gameId, eraNumber));
    }

    @Override
    public Optional<WeaverConnections> connections(UUID gameId, int eraNumber) {
        return connections.findForUpdate(new Era(gameId, eraNumber));
    }

    @Override
    public void saveConnections(UUID gameId, int eraNumber, WeaverConnections state) {
        connections.put(new Era(gameId, eraNumber), state);
    }

    private final Table<Era, EraResolutionCompleted> settlements;

    @Override
    public void pinObjectiveRules(UUID gameId, ObjectiveRules rules) {
        games.insertIfAbsent(gameId, rules);
        if (!rules.equals(objectiveRules(gameId).orElseThrow())) {
            throw new IllegalStateException("Conflicting objective rules or seat order");
        }
    }

    @Override
    public Optional<ObjectiveRules> objectiveRules(UUID gameId) {
        return games.find(gameId);
    }

    @Override
    public boolean open(EraOpeningPublished opening) {
        return openings.insertIfAbsent(new Era(opening.gameId(), opening.eraNumber()), opening);
    }

    @Override
    public Optional<EraOpeningPublished> opening(UUID gameId, int eraNumber) {
        return openings.find(new Era(gameId, eraNumber));
    }

    @Override
    public void complete(EraResolutionCompleted result) {
        settlements.insert(new Era(result.gameId(), result.eraNumber()), result);
    }

    @Override
    public Optional<EraResolutionCompleted> settlement(UUID gameId, int eraNumber) {
        return settlements.find(new Era(gameId, eraNumber));
    }

    @Override
    public Optional<Writing> writing(UUID gameId, int eraNumber) {
        return writings.find(new Era(gameId, eraNumber));
    }

    @Override
    public void saveWriting(UUID gameId, int eraNumber, Writing writing) {
        var era = new Era(gameId, eraNumber);
        if (openings.find(era).isEmpty() || settlements.find(era).isPresent()) {
            throw new IllegalStateException("Cannot update writing outside an open era");
        }
        writings.put(era, writing);
    }

    @Override
    public Optional<Reservation> reservation(UUID gameId, int eraNumber) {
        return reservations.find(new Era(gameId, eraNumber));
    }

    @Override
    public boolean reserve(UUID gameId, int eraNumber, Reservation reservation) {
        var era = new Era(gameId, eraNumber);
        return openings.find(era).isPresent()
                && settlements.find(era).isEmpty()
                && reservations.insertIfAbsent(era, reservation);
    }

    @Override
    public void add(UUID eventId, UUID gameId, int eraNumber, int revealIndex) {
        index.put(eventId, new Entry(eventId, gameId, eraNumber, revealIndex));
    }

    @Override
    public List<IndexedEventId> findByGameIdAndEraNumber(UUID gameId, int eraNumber) {
        return index.list(entry -> entry.gameId().equals(gameId) && entry.eraNumber() == eraNumber).stream()
                .sorted(Comparator.comparingInt(Entry::revealIndex))
                .map(entry -> new IndexedEventId(entry.eventId(), entry.revealIndex()))
                .toList();
    }

    private record Entry(UUID eventId, UUID gameId, int eraNumber, int revealIndex) {}
}
