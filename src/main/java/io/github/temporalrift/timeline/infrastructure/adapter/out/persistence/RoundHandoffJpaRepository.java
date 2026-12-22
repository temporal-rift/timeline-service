package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface RoundHandoffJpaRepository extends Repository<RoundHandoffEntity, RoundHandoffEntity.Key> {

    @Modifying
    @Transactional
    @Query("""
            delete from RoundHandoffEntity handoff where handoff.gameId=:gameId and handoff.eraNumber<=:eraNumber
            """)
    void deleteThrough(UUID gameId, int eraNumber);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO round_handoff(game_id,era_number,round_number)
            VALUES (:gameId,:eraNumber,:roundNumber) ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    void ensureHandoff(UUID gameId, int eraNumber, int roundNumber);

    record StoredState(String state) {}

    @Transactional
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<StoredState> findByGameIdAndEraNumberAndRoundNumber(UUID gameId, int eraNumber, int roundNumber);

    @Modifying
    @Transactional
    @Query("""
            update RoundHandoffEntity handoff set handoff.state=:state
            where handoff.gameId=:gameId and handoff.eraNumber=:eraNumber and handoff.roundNumber=:roundNumber
            """)
    void saveState(UUID gameId, int eraNumber, int roundNumber, String state);
}
