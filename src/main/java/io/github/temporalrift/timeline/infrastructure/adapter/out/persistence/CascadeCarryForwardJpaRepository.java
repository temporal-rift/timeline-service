package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

interface CascadeCarryForwardJpaRepository extends JpaRepository<CascadeCarryForwardEntity, UUID> {

    List<CascadeCarryForwardEntity> findByGameIdAndEraNumber(UUID gameId, int eraNumber);

    Optional<CascadeCarryForwardEntity> findByGameIdAndEraNumberAndEventIdAndOutcomeId(
            UUID gameId, int eraNumber, UUID eventId, UUID outcomeId);

    @Modifying
    @Query("delete from CascadeCarryForwardEntity carry where carry.gameId = :gameId")
    void deleteByGameId(UUID gameId);
}
