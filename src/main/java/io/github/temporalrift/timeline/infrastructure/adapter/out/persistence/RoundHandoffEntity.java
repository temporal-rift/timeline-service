package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Column;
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
    @Column(name = "game_id")
    private UUID gameId;

    @Id
    @Column(name = "era_number")
    private int eraNumber;

    @Id
    @Column(name = "round_number")
    private int roundNumber;

    @Column(name = "state")
    private String state;
}
