package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface ObjectiveEraJpaRepository extends Repository<ObjectiveEraEntity, ObjectiveEraEntity.Key> {
    record Opening(String opening) {}

    record Connections(String connections) {}

    record Contributions(String contributions) {}

    record Settlement(String settlement) {}

    record Writing(String writing) {}

    record Reservation(String reservation) {}

    <T> Optional<T> findByGameIdAndEraNumber(UUID gameId, int eraNumber, Class<T> projection);

    @Query("select max(e.eraNumber) from ObjectiveEraEntity e where e.gameId = :gameId and e.connections is not null")
    Optional<Integer> latestConnectionEra(UUID gameId);

    @Query(
            value = "SELECT era_number FROM objective_era WHERE game_id=:gameId AND era_number=:eraNumber FOR UPDATE",
            nativeQuery = true)
    Optional<Integer> lockEra(UUID gameId, int eraNumber);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO objective_era(game_id,era_number,opening)
            VALUES (:gameId,:eraNumber,:opening) ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int open(UUID gameId, int eraNumber, String opening);

    @Modifying
    @Transactional
    @Query("""
            update ObjectiveEraEntity era set era.connections = :connections
            where era.gameId = :gameId and era.eraNumber = :eraNumber and era.settlement is null
            """)
    int saveConnections(UUID gameId, int eraNumber, String connections);

    @Modifying
    @Transactional
    @Query("""
            update ObjectiveEraEntity era set era.contributions = :contributions
            where era.gameId = :gameId and era.eraNumber = :eraNumber and era.settlement is null
            """)
    int saveContributions(UUID gameId, int eraNumber, String contributions);

    @Modifying
    @Transactional
    @Query("""
            update ObjectiveEraEntity era set era.settlement = :settlement
            where era.gameId = :gameId and era.eraNumber = :eraNumber and era.settlement is null
            """)
    int saveSettlement(UUID gameId, int eraNumber, String settlement);

    @Modifying
    @Transactional
    @Query("""
            update ObjectiveEraEntity era set era.writing = :writing
            where era.gameId = :gameId and era.eraNumber = :eraNumber and era.settlement is null
            """)
    int saveWriting(UUID gameId, int eraNumber, String writing);

    @Modifying
    @Transactional
    @Query("""
            update ObjectiveEraEntity era set era.reservation = :reservation
            where era.gameId = :gameId and era.eraNumber = :eraNumber
              and era.reservation is null and era.settlement is null
            """)
    int reserve(UUID gameId, int eraNumber, String reservation);
}
