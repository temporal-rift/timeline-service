package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

@Repository
@Profile("!in-memory")
class JpaFutureEventEraIndexAdapter implements FutureEventEraIndexPort {

    private final FutureEventEraIndexJpaRepository repository;

    JpaFutureEventEraIndexAdapter(FutureEventEraIndexJpaRepository repository, JdbcClient jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.repository = repository;
    }

    private final JdbcClient jdbc;
    private final ObjectMapper mapper;

    @Override
    public Optional<WeaverConnections> connections(UUID gameId, int eraNumber) {
        return jdbc.sql("""
SELECT connections FROM objective_era
WHERE game_id=? AND era_number=? AND connections IS NOT NULL
""")
                .params(gameId, eraNumber)
                .query(String.class)
                .optional()
                .map(json -> mapper.readValue(json, WeaverConnections.class));
    }

    @Override
    public void saveConnections(UUID gameId, int eraNumber, WeaverConnections state) {
        int count = jdbc.sql("""
UPDATE objective_era SET connections=?
WHERE game_id=? AND era_number=? AND settlement IS NULL
""")
                .params(mapper.writeValueAsString(state), gameId, eraNumber)
                .update();
        if (count != 1) {
            throw new IllegalStateException("Cannot update connections outside an open era");
        }
    }

    @Override
    public void pinObjectiveRules(UUID gameId, int maxEras) {
        jdbc.sql("INSERT INTO objective_game(game_id,max_eras) VALUES (?,?) ON CONFLICT DO NOTHING")
                .params(gameId, maxEras)
                .update();
    }

    @Override
    public int objectiveEras(UUID gameId) {
        return jdbc.sql("SELECT max_eras FROM objective_game WHERE game_id=?")
                .param(gameId)
                .query(Integer.class)
                .optional()
                .orElse(0);
    }

    @Override
    public boolean open(EraOpeningPublished opening) {
        return jdbc.sql("INSERT INTO objective_era(game_id,era_number,opening) VALUES (?,?,?) ON CONFLICT DO NOTHING")
                        .params(opening.gameId(), opening.eraNumber(), mapper.writeValueAsString(opening))
                        .update()
                == 1;
    }

    @Override
    public Optional<EraOpeningPublished> opening(UUID gameId, int eraNumber) {
        return jdbc.sql("SELECT opening FROM objective_era WHERE game_id=? AND era_number=?")
                .params(gameId, eraNumber)
                .query(String.class)
                .optional()
                .map(json -> mapper.readValue(json, EraOpeningPublished.class));
    }

    @Override
    public void complete(EraResolutionCompleted result) {
        int count = jdbc.sql(
                        "UPDATE objective_era SET settlement=? WHERE game_id=? AND era_number=? AND settlement IS NULL")
                .params(mapper.writeValueAsString(result), result.gameId(), result.eraNumber())
                .update();
        if (count != 1) {
            throw new IllegalStateException("Expected one unsettled objective era");
        }
    }

    @Override
    public Optional<EraResolutionCompleted> settlement(UUID gameId, int eraNumber) {
        return jdbc.sql("""
                        SELECT settlement FROM objective_era
                        WHERE game_id=? AND era_number=? AND settlement IS NOT NULL
                        """)
                .params(gameId, eraNumber)
                .query(String.class)
                .optional()
                .map(json -> mapper.readValue(json, EraResolutionCompleted.class));
    }

    @Override
    public Optional<Writing> writing(UUID gameId, int eraNumber) {
        return jdbc.sql("SELECT writing FROM objective_era WHERE game_id=? AND era_number=? AND writing IS NOT NULL")
                .params(gameId, eraNumber)
                .query(String.class)
                .optional()
                .map(json -> mapper.readValue(json, Writing.class));
    }

    @Override
    public void saveWriting(UUID gameId, int eraNumber, Writing writing) {
        int count = jdbc.sql("""
                UPDATE objective_era SET writing=?
                WHERE game_id=? AND era_number=? AND settlement IS NULL
                """)
                .params(mapper.writeValueAsString(writing), gameId, eraNumber)
                .update();
        if (count != 1) {
            throw new IllegalStateException("Cannot update writing outside an open era");
        }
    }

    @Override
    public Optional<Reservation> reservation(UUID gameId, int eraNumber) {
        return jdbc.sql("""
                SELECT reservation FROM objective_era
                WHERE game_id=? AND era_number=? AND reservation IS NOT NULL
                """)
                .params(gameId, eraNumber)
                .query(String.class)
                .optional()
                .map(json -> mapper.readValue(json, Reservation.class));
    }

    @Override
    public boolean reserve(UUID gameId, int eraNumber, Reservation reservation) {
        return jdbc.sql("""
                UPDATE objective_era SET reservation=?
                WHERE game_id=? AND era_number=? AND reservation IS NULL AND settlement IS NULL
                """)
                        .params(mapper.writeValueAsString(reservation), gameId, eraNumber)
                        .update()
                == 1;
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
