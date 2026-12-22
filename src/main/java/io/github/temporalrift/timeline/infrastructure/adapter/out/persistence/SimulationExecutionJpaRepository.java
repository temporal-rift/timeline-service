package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.domain.execution.Execution;

interface SimulationExecutionJpaRepository extends Repository<SimulationExecutionEntity, Short> {
    String SELECT_BOUNDS = """
            SELECT case_key AS "caseKey", game_id AS "gameId" FROM simulation_execution WHERE id = 1
            """;

    interface Binding {
        UUID getCaseKey();

        UUID getGameId();
    }

    interface Snapshot extends Binding {
        String getSeed();

        String getEntropyVersion();

        String getManifestDigest();

        String getRules();

        String getRulesDigest();

        Instant getConfiguredLogicalTime();

        Instant getLogicalTime();

        long getRevision();
    }

    interface Seat {
        int getSeatIndex();

        UUID getPlayerId();

        String getFaction();
    }

    @Query(value = "SELECT * FROM simulation_execution WHERE id = 1", nativeQuery = true)
    Optional<Snapshot> current();

    @Query(value = """
            SELECT * FROM simulation_execution WHERE id = 1 FOR UPDATE
            """, nativeQuery = true)
    Optional<Snapshot> lockCurrent();

    @Query(value = SELECT_BOUNDS, nativeQuery = true)
    Optional<Binding> bounds();

    @Query(value = SELECT_BOUNDS + "FOR SHARE", nativeQuery = true)
    Optional<Binding> shareBounds();

    @Query(value = SELECT_BOUNDS + "FOR UPDATE", nativeQuery = true)
    Optional<Binding> lockBounds();

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO simulation_execution
                (id, case_key, seed, entropy_version, manifest_digest, rules, rules_digest,
                 configured_logical_time, logical_time, revision)
            VALUES (1, :#{#execution.context.caseKey}, :#{#execution.context.seed.decimal},
                    :#{#execution.context.entropyVersion.name()}, :#{#execution.context.manifestDigest},
                    :#{#execution.context.rules.canonicalJson()}, :#{#execution.context.rulesDigest},
                    :#{#execution.context.logicalTime}, :#{#execution.logicalTime}, :#{#execution.revision})
            ON CONFLICT (id) DO NOTHING
            """, nativeQuery = true)
    int insert(Execution execution);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO simulation_seat (seat_index, player_id, faction) VALUES (:seatIndex, :playerId, :faction)
            """, nativeQuery = true)
    void addSeat(int seatIndex, UUID playerId, String faction);

    @Query(value = """
            SELECT seat_index, player_id, faction FROM simulation_seat ORDER BY seat_index
            """, nativeQuery = true)
    List<Seat> seats();

    @Modifying
    @Transactional
    @Query("""
            update SimulationExecutionEntity execution
            set execution.logicalTime=:logicalTime, execution.revision=:revision
            where execution.id = 1
            """)
    void advance(Instant logicalTime, long revision);

    @Modifying
    @Transactional
    @Query("""
            update SimulationExecutionEntity execution set execution.gameId=:gameId
            where execution.id = 1 and execution.caseKey=:caseKey and execution.gameId is null
            """)
    int bind(UUID caseKey, UUID gameId);

    @Query(value = """
            SELECT EXISTS(SELECT 1 FROM simulation_closed_game WHERE game_id = :gameId)
            """, nativeQuery = true)
    boolean isClosedGame(UUID gameId);

    @Modifying
    @Transactional
    @Query(value = """
            DELETE FROM simulation_closed_game WHERE case_key = :caseKey
            """, nativeQuery = true)
    void forgetClosedGames(UUID caseKey);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO simulation_closed_game (game_id, case_key)
            SELECT game_id, case_key FROM simulation_execution WHERE id = 1 AND game_id IS NOT NULL
            ON CONFLICT (game_id) DO NOTHING
            """, nativeQuery = true)
    void rememberGame();

    @Modifying
    @Transactional
    @Query(value = """
            DELETE FROM simulation_seat
            """, nativeQuery = true)
    void clearSeats();

    @Modifying
    @Transactional
    @Query("""
            delete from SimulationExecutionEntity execution where execution.id = 1
            """)
    void clearExecution();

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO simulation_closed_execution (id, case_key) VALUES (1, :caseKey)
            ON CONFLICT (id) DO UPDATE SET case_key = EXCLUDED.case_key
            """, nativeQuery = true)
    void rememberCase(UUID caseKey);

    @Query(value = """
            SELECT case_key FROM simulation_closed_execution WHERE id = 1
            """, nativeQuery = true)
    Optional<UUID> lastClosedCaseKey();

    @Query("""
            select execution.gameId from SimulationExecutionEntity execution where execution.id = 1
            """)
    Optional<UUID> gameId();

    @Query(value = """
            SELECT EXISTS(SELECT 1 FROM processed_events WHERE consumer = :consumer)
            """, nativeQuery = true)
    boolean processed(String consumer);

    @Query(value = """
            SELECT count(*) FROM paradox_resolution_phase
            WHERE game_id = :gameId AND status = 'WAITING' AND timer_expires_at <= :now
            """, nativeQuery = true)
    int dueTimers(UUID gameId, Instant now);

    @Query(value = """
            SELECT timer_expires_at FROM paradox_resolution_phase
            WHERE game_id = :gameId AND status = 'WAITING' AND timer_expires_at > :now
            ORDER BY timer_expires_at LIMIT 1
            """, nativeQuery = true)
    Optional<Instant> nextDeadline(UUID gameId, Instant now);

    @Query(value = """
            SELECT count(*) FROM outbox_events WHERE status <> 'SENT'
            """, nativeQuery = true)
    int pendingPublications();
}
