package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "round_game_state")
class RoundGameEntity {
    @Id
    @Column(name = "game_id")
    private UUID gameId;

    @Column(name = "two_slot")
    private boolean twoSlot;

    @Column(name = "retired_through")
    private int retiredThrough;
}
