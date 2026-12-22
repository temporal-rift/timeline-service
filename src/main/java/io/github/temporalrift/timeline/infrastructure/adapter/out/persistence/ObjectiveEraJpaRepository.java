package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface ObjectiveEraJpaRepository extends Repository<ObjectiveEraEntity, ObjectiveEraEntity.Key> {
    @Modifying
    @Transactional
    @Query(
            value = "INSERT INTO objective_game(game_id,max_eras) VALUES (:gameId,:maxEras) ON CONFLICT DO NOTHING",
            nativeQuery = true)
    void pinRules(UUID gameId, int maxEras);

    @Query(value = "SELECT max_eras FROM objective_game WHERE game_id=:gameId", nativeQuery = true)
    Optional<Integer> maxEras(UUID gameId);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO objective_era(game_id,era_number,opening)
            VALUES (:gameId,:eraNumber,:opening) ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int open(UUID gameId, int eraNumber, String opening);

    @Query("""
            select era.opening from ObjectiveEraEntity era
            where era.gameId = :gameId and era.eraNumber = :eraNumber
            """)
    Optional<String> opening(UUID gameId, int eraNumber);

    @Query("""
            select era.connections from ObjectiveEraEntity era
            where era.gameId = :gameId and era.eraNumber = :eraNumber
            """)
    Optional<String> connections(UUID gameId, int eraNumber);

    @Query("""
            select era.settlement from ObjectiveEraEntity era
            where era.gameId = :gameId and era.eraNumber = :eraNumber
            """)
    Optional<String> settlement(UUID gameId, int eraNumber);

    @Query("""
            select era.writing from ObjectiveEraEntity era
            where era.gameId = :gameId and era.eraNumber = :eraNumber
            """)
    Optional<String> writing(UUID gameId, int eraNumber);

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

    @Query("""
            select era.reservation from ObjectiveEraEntity era
            where era.gameId = :gameId and era.eraNumber = :eraNumber
            """)
    Optional<String> reservation(UUID gameId, int eraNumber);

    @Modifying
    @Transactional
    @Query("""
            update ObjectiveEraEntity era set era.reservation = :reservation
            where era.gameId = :gameId and era.eraNumber = :eraNumber
              and era.reservation is null and era.settlement is null
            """)
    int reserve(UUID gameId, int eraNumber, String reservation);
}
