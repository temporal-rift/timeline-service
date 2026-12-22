package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface ClockOperationJpaRepository extends Repository<ClockOperationEntity, UUID> {
    interface Operation {
        long getExpectedRevision();

        Instant getTargetTime();

        long getAppliedRevision();

        Instant getLogicalTime();
    }

    Optional<Operation> findByOperationId(UUID operationId);

    @Modifying
    @Transactional
    @Query("""
            insert into ClockOperationEntity (operationId, expectedRevision, targetTime, appliedRevision, logicalTime)
            values (:operationId, :expectedRevision, :targetTime, :appliedRevision, :logicalTime)
            """)
    void recordOperation(
            UUID operationId, long expectedRevision, Instant targetTime, long appliedRevision, Instant logicalTime);

    void deleteAllInBatch();
}
