package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface ClosedGameJpaRepository extends Repository<ClosedGameEntity, UUID> {
    boolean existsById(UUID gameId);

    @Transactional
    @Modifying
    @Query("delete from ClosedGameEntity game where game.caseKey = :caseKey")
    void deleteByCaseKey(UUID caseKey);

    @Modifying
    @Query(value = """
            INSERT INTO simulation_closed_game (game_id, case_key)
            SELECT game_id, case_key FROM simulation_execution WHERE id = 1 AND game_id IS NOT NULL
            ON CONFLICT (game_id) DO NOTHING
            """, nativeQuery = true)
    void rememberGame();
}
