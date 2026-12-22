package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import jakarta.persistence.Column;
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
    @Column(name = "purpose")
    private String purpose;

    @Id
    @Column(name = "coordinate")
    private String coordinate;

    @Id
    @Column(name = "draw_index")
    private int drawIndex;

    @Column(name = "word")
    private long word;
}
