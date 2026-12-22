package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface ObjectiveGameJpaRepository extends Repository<ObjectiveGameEntity, UUID> {
    Optional<ObjectiveGameEntity> findById(UUID gameId);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO objective_game(game_id,max_eras) VALUES (:gameId,:maxEras) ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    void pinRules(UUID gameId, int maxEras);
}
