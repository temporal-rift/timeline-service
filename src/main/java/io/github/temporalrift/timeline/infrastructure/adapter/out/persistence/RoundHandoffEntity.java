package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;

@Entity
@Table(name = "round_handoff")
@IdClass(RoundHandoffEntity.Key.class)
class RoundHandoffEntity {
    record Key(UUID gameId, int eraNumber, int roundNumber) {}

    @Id
    private UUID gameId;

    @Id
    private int eraNumber;

    @Id
    private int roundNumber;

    private String state;
}
