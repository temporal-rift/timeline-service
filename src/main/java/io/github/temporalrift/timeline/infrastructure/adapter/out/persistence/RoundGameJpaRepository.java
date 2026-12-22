package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface RoundGameJpaRepository extends Repository<RoundGameEntity, UUID> {

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO round_game_state(game_id,two_slot) VALUES (:gameId,true)
            ON CONFLICT(game_id) DO UPDATE SET two_slot=true
            """, nativeQuery = true)
    void selectTwoSlot(UUID gameId);

    boolean existsByGameIdAndTwoSlotTrue(UUID gameId);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO round_game_state(game_id,retired_through) VALUES (:gameId,:eraNumber)
            ON CONFLICT(game_id) DO UPDATE
            SET retired_through=GREATEST(round_game_state.retired_through,excluded.retired_through)
            """, nativeQuery = true)
    void retireThrough(UUID gameId, int eraNumber);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO round_game_state(game_id) VALUES (:gameId) ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    void ensureGame(UUID gameId);

    record Retirement(int retiredThrough) {}

    @Transactional
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<Retirement> findLockedByGameId(UUID gameId);
}
