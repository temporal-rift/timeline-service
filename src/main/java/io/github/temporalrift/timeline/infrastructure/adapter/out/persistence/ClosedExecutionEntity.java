package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_closed_execution")
class ClosedExecutionEntity {
    @Id
    @Column(name = "id")
    private Short id;

    @Column(name = "case_key")
    private UUID caseKey;
}
