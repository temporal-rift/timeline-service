package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Lineage;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Print;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.TapestryState;

@Repository
@Profile("!in-memory")
class JpaFutureEventEraIndexAdapter implements FutureEventEraIndexPort {

    // Retain the two flags in the existing objective_era JSON while the domain uses one state.
    private record StoredConnections(
            Lineage lineage,
            Map<UUID, Print> cards,
            List<UUID> matches,
            Target pending,
            boolean guarded,
            boolean tapestrySpent,
            ObjectiveEvaluation failure) {
        static StoredConnections from(WeaverConnections state) {
            return new StoredConnections(
                    state.lineage(),
                    state.cards(),
                    state.matches(),
                    state.pending(),
                    state.guarded(),
                    state.tapestry() == TapestryState.SPENT,
                    state.failure());
        }

        WeaverConnections restore() {
            if (guarded && tapestrySpent) {
                throw new IllegalStateException("Stored Tapestry cannot be armed and spent");
            }
            var protection = tapestrySpent ? TapestryState.SPENT : TapestryState.AVAILABLE;
            return new WeaverConnections(
                    lineage, cards, matches, pending, guarded ? TapestryState.ARMED : protection, failure);
        }
    }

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
    public Optional<WeaverConnections> connections(UUID gameId, int eraNumber) {
        objectives.lockEra(gameId, eraNumber);
        return objectives
                .findByGameIdAndEraNumber(gameId, eraNumber, ObjectiveEraJpaRepository.Connections.class)
                .map(ObjectiveEraJpaRepository.Connections::connections)
                .map(json -> mapper.readValue(json, StoredConnections.class).restore());
    }

    @Override
    public void saveConnections(UUID gameId, int eraNumber, WeaverConnections state) {
        int count =
                objectives.saveConnections(gameId, eraNumber, mapper.writeValueAsString(StoredConnections.from(state)));
        if (count != 1) {
            throw new IllegalStateException("Cannot update connections outside an open era");
        }
    }

    @Override
    public void pinObjectiveRules(UUID gameId, int maxEras) {
        games.pinRules(gameId, maxEras);
    }

    @Override
    public int objectiveEras(UUID gameId) {
        return games.findById(gameId).map(ObjectiveGameEntity::maxEras).orElse(0);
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
