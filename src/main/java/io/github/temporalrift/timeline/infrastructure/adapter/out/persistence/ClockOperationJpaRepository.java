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

    @Query("""
            select operation.expectedRevision as expectedRevision, operation.targetTime as targetTime,
                   operation.appliedRevision as appliedRevision, operation.logicalTime as logicalTime
            from ClockOperationEntity operation where operation.operationId=:operationId
            """)
    Optional<Operation> operation(UUID operationId);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO simulation_clock_operation
                (operation_id, expected_revision, target_time, applied_revision, logical_time)
            VALUES (:operationId, :expectedRevision, :targetTime, :appliedRevision, :logicalTime)
            """, nativeQuery = true)
    void recordOperation(
            UUID operationId, long expectedRevision, Instant targetTime, long appliedRevision, Instant logicalTime);

    @Modifying
    @Transactional
    @Query("""
            delete from ClockOperationEntity
            """)
    void clearOperations();
}
