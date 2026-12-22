package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

interface SimulationSeatJpaRepository extends Repository<SimulationSeatEntity, Integer> {
    record Seat(int seatIndex, UUID playerId, String faction) {}

    List<Seat> findAllByOrderBySeatIndexAsc();

    @Modifying
    @Query("""
            insert into SimulationSeatEntity (seatIndex, playerId, faction)
            values (:seatIndex, :playerId, :faction)
            """)
    void addSeat(int seatIndex, UUID playerId, String faction);

    void deleteAllInBatch();
}
