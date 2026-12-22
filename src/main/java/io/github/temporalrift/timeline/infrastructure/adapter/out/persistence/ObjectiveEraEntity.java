package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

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
    private UUID gameId;

    @Id
    private int eraNumber;

    private String opening;
    private String connections;
    private String writing;
    private String settlement;
}
