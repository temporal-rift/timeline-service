package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.domain.execution.Execution;

interface SimulationExecutionJpaRepository extends Repository<SimulationExecutionEntity, Short> {
    short ACTIVE_ID = 1;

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

    Optional<Snapshot> findSnapshotById(short id);

    @Transactional
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<Snapshot> findLockedSnapshotById(short id);

    Optional<Binding> findBindingById(short id);

    // Include in-flight, delayed and failed deliveries across all partitions.
    @Query(value = "SELECT count(*) FROM outbox_record WHERE status <> 'COMPLETED'", nativeQuery = true)
    int pendingPublications();

    @Transactional
    @Lock(LockModeType.PESSIMISTIC_READ)
    Optional<Binding> findSharedBindingById(short id);

    @Transactional
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<Binding> findLockedBindingById(short id);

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

    void deleteById(Short id);
}
