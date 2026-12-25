package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

@Repository
@Profile("!in-memory")
class JpaFutureEventEraIndexAdapter implements FutureEventEraIndexPort {

    private final FutureEventEraIndexJpaRepository repository;
    private final ObjectiveEraJpaRepository objectives;
    private final ObjectiveGameJpaRepository games;
    private final ObjectMapper mapper;

    JpaFutureEventEraIndexAdapter(
            FutureEventEraIndexJpaRepository repository,
            ObjectiveEraJpaRepository objectives,
            ObjectiveGameJpaRepository games,
            ObjectMapper mapper) {
        this.objectives = objectives;
        this.games = games;
        this.mapper = mapper;
        this.repository = repository;
    }

    @Override
    public Optional<Integer> latestConnectionEra(UUID gameId) {
        return objectives.latestConnectionEra(gameId);
    }

    @Override
    public Optional<WeaverConnections> connections(UUID gameId, int eraNumber) {
        objectives.lockEra(gameId, eraNumber);
        return readConnections(gameId, eraNumber);
    }

    @Override
    public Optional<WeaverConnections> readConnections(UUID gameId, int eraNumber) {
        return objectives
                .findByGameIdAndEraNumber(gameId, eraNumber, ObjectiveEraJpaRepository.Connections.class)
                .map(ObjectiveEraJpaRepository.Connections::connections)
                .map(json -> mapper.readValue(json, WeaverConnections.class));
    }

    @Override
    public void saveConnections(UUID gameId, int eraNumber, WeaverConnections state) {
        int count = objectives.saveConnections(gameId, eraNumber, mapper.writeValueAsString(state));
        if (count != 1) {
            throw new IllegalStateException("Cannot update connections outside an open era");
        }
    }

    @Override
    public Optional<EraContributions> contributions(UUID gameId, int eraNumber) {
        objectives.lockEra(gameId, eraNumber);
        return objectives
                .findByGameIdAndEraNumber(gameId, eraNumber, ObjectiveEraJpaRepository.Contributions.class)
                .map(ObjectiveEraJpaRepository.Contributions::contributions)
                .map(json -> mapper.readValue(json, EraContributions.class));
    }

    @Override
    public void saveContributions(UUID gameId, int eraNumber, EraContributions state) {
        int count = objectives.saveContributions(gameId, eraNumber, mapper.writeValueAsString(state));
        if (count != 1) {
            throw new IllegalStateException("Cannot update contributions outside an open era");
        }
    }

    @Override
    public void pinObjectiveRules(UUID gameId, ObjectiveRules rules) {
        games.pinRules(gameId, mapper.writeValueAsString(rules));
        if (!rules.equals(objectiveRules(gameId).orElseThrow())) {
            throw new IllegalStateException("Conflicting objective rules or seat order");
        }
    }

    @Override
    public Optional<ObjectiveRules> objectiveRules(UUID gameId) {
        return games.findById(gameId).map(game -> mapper.readValue(game.rules(), ObjectiveRules.class));
    }

    @Override
    public boolean open(EraOpeningPublished opening) {
        return objectives.open(opening.gameId(), opening.eraNumber(), mapper.writeValueAsString(opening)) == 1;
    }

    @Override
    public Optional<EraOpeningPublished> opening(UUID gameId, int eraNumber) {
        return objectives
                .findByGameIdAndEraNumber(gameId, eraNumber, ObjectiveEraJpaRepository.Opening.class)
                .map(ObjectiveEraJpaRepository.Opening::opening)
                .map(json -> mapper.readValue(json, EraOpeningPublished.class));
    }

    @Override
    public void complete(EraResolutionCompleted result) {
        int count = objectives.saveSettlement(result.gameId(), result.eraNumber(), mapper.writeValueAsString(result));
        if (count != 1) {
            throw new IllegalStateException("Expected one unsettled objective era");
        }
    }

    @Override
    public Optional<EraResolutionCompleted> settlement(UUID gameId, int eraNumber) {
        return objectives
                .findByGameIdAndEraNumber(gameId, eraNumber, ObjectiveEraJpaRepository.Settlement.class)
                .map(ObjectiveEraJpaRepository.Settlement::settlement)
                .map(json -> mapper.readValue(json, EraResolutionCompleted.class));
    }

    @Override
    public Optional<Writing> writing(UUID gameId, int eraNumber) {
        return objectives
                .findByGameIdAndEraNumber(gameId, eraNumber, ObjectiveEraJpaRepository.Writing.class)
                .map(ObjectiveEraJpaRepository.Writing::writing)
                .map(json -> mapper.readValue(json, Writing.class));
    }

    @Override
    public void saveWriting(UUID gameId, int eraNumber, Writing writing) {
        int count = objectives.saveWriting(gameId, eraNumber, mapper.writeValueAsString(writing));
        if (count != 1) {
            throw new IllegalStateException("Cannot update writing outside an open era");
        }
    }

    @Override
    public Optional<Reservation> reservation(UUID gameId, int eraNumber) {
        return objectives
                .findByGameIdAndEraNumber(gameId, eraNumber, ObjectiveEraJpaRepository.Reservation.class)
                .map(ObjectiveEraJpaRepository.Reservation::reservation)
                .map(json -> mapper.readValue(json, Reservation.class));
    }

    @Override
    public boolean reserve(UUID gameId, int eraNumber, Reservation reservation) {
        return objectives.reserve(gameId, eraNumber, mapper.writeValueAsString(reservation)) == 1;
    }

    @Override
    public void add(UUID eventId, UUID gameId, int eraNumber, int revealIndex) {
        repository.save(new FutureEventEraIndexEntity(eventId, gameId, eraNumber, revealIndex));
    }

    @Override
    public List<IndexedEventId> findByGameIdAndEraNumber(UUID gameId, int eraNumber) {
        return repository.findByGameIdAndEraNumberOrderByRevealIndexAsc(gameId, eraNumber).stream()
                .map(entity -> new IndexedEventId(entity.eventId(), entity.revealIndex()))
                .toList();
    }
}
