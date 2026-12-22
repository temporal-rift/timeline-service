package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_entropy_decision")
@IdClass(EntropyDecisionEntity.Key.class)
class EntropyDecisionEntity {
    record Key(String purpose, String coordinate, int drawIndex) {}

    @Id
    private String purpose;

    @Id
    private String coordinate;

    @Id
    private int drawIndex;

    private long word;
}
