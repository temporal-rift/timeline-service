package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_execution")
class SimulationExecutionEntity {

    @Id
    private Short id;

    private UUID caseKey;
    private String seed;
    private String entropyVersion;
    private String manifestDigest;
    private String rules;
    private String rulesDigest;
    private Instant configuredLogicalTime;
    private Instant logicalTime;
    private long revision;
    private UUID gameId;
}
