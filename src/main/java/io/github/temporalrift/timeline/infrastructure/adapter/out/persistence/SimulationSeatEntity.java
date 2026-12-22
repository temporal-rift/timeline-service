package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_seat")
class SimulationSeatEntity {
    @Id
    @Column(name = "seat_index")
    private int seatIndex;

    @Column(name = "player_id")
    private UUID playerId;

    @Column(name = "faction")
    private String faction;
}
