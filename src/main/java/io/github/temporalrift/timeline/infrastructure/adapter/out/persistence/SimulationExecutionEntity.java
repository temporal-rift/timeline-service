package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_execution")
class SimulationExecutionEntity {

    @Id
    @Column(name = "id")
    private Short id;

    @Column(name = "case_key")
    private UUID caseKey;

    @Column(name = "logical_time")
    private Instant logicalTime;

    @Column(name = "revision")
    private long revision;

    @Column(name = "game_id")
    private UUID gameId;
}
