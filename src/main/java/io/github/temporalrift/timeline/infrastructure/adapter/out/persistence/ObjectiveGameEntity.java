package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "objective_game")
class ObjectiveGameEntity {
    @Id
    @Column(name = "game_id")
    private UUID gameId;

    @Column(name = "max_eras")
    private int maxEras;

    int maxEras() {
        return maxEras;
    }
}
