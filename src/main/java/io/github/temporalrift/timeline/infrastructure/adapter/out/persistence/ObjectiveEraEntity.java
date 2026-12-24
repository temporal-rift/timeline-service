package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;

@Entity
@Table(name = "objective_era")
@IdClass(ObjectiveEraEntity.Key.class)
class ObjectiveEraEntity {
    record Key(UUID gameId, int eraNumber) {}

    @Id
    @Column(name = "game_id")
    private UUID gameId;

    @Id
    @Column(name = "era_number")
    private int eraNumber;

    @Column(name = "opening")
    private String opening;

    @Column(name = "connections")
    private String connections;

    @Column(name = "contributions")
    private String contributions;

    @Column(name = "writing")
    private String writing;

    @Column(name = "reservation")
    private String reservation;

    @Column(name = "settlement")
    private String settlement;
}
