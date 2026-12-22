package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_clock_operation")
class ClockOperationEntity {

    @Id
    @Column(name = "operation_id")
    private UUID operationId;

    @Column(name = "expected_revision")
    private long expectedRevision;

    @Column(name = "target_time")
    private Instant targetTime;

    @Column(name = "applied_revision")
    private long appliedRevision;

    @Column(name = "logical_time")
    private Instant logicalTime;
}
