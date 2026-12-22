package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface RoundHandoffJpaRepository extends Repository<RoundHandoffEntity, RoundHandoffEntity.Key> {

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO round_game_state(game_id,two_slot) VALUES (:gameId,true)
            ON CONFLICT(game_id) DO UPDATE SET two_slot=true
            """, nativeQuery = true)
    void selectTwoSlot(UUID gameId);

    @Query(value = """
            SELECT EXISTS(SELECT 1 FROM round_game_state WHERE game_id = :gameId AND two_slot)
            """, nativeQuery = true)
    boolean isTwoSlot(UUID gameId);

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
    @Query("""
            delete from RoundHandoffEntity handoff where handoff.gameId=:gameId and handoff.eraNumber<=:eraNumber
            """)
    void deleteThrough(UUID gameId, int eraNumber);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO round_game_state(game_id) VALUES (:gameId) ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    void ensureGame(UUID gameId);

    @Query(value = """
            SELECT retired_through FROM round_game_state WHERE game_id=:gameId FOR UPDATE
            """, nativeQuery = true)
    int lockGame(UUID gameId);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO round_handoff(game_id,era_number,round_number)
            VALUES (:gameId,:eraNumber,:roundNumber) ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    void ensureHandoff(UUID gameId, int eraNumber, int roundNumber);

    @Query(value = """
            SELECT state FROM round_handoff
            WHERE game_id=:gameId AND era_number=:eraNumber AND round_number=:roundNumber FOR UPDATE
            """, nativeQuery = true)
    Optional<String> lockState(UUID gameId, int eraNumber, int roundNumber);

    @Modifying
    @Transactional
    @Query("""
            update RoundHandoffEntity handoff set handoff.state=:state
            where handoff.gameId=:gameId and handoff.eraNumber=:eraNumber and handoff.roundNumber=:roundNumber
            """)
    void saveState(UUID gameId, int eraNumber, int roundNumber, String state);
}
