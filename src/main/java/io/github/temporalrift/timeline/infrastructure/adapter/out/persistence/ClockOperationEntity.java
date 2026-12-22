package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_clock_operation")
class ClockOperationEntity {

    @Id
    private UUID operationId;

    private long expectedRevision;
    private Instant targetTime;
    private long appliedRevision;
    private Instant logicalTime;
}
