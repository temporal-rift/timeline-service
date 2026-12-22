package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

interface ScanEntitlementJpaRepository extends JpaRepository<ScanEntitlementEntity, UUID> {

    boolean existsByGameIdAndEraNumberAndPlayerIdAndEventId(UUID gameId, int eraNumber, UUID playerId, UUID eventId);

    List<ScanEntitlementEntity> findByGameIdAndEraNumber(UUID gameId, int eraNumber);

    @Modifying
    @Query("""
            delete from ScanEntitlementEntity scan
            where scan.gameId = :gameId and scan.eraNumber = :eraNumber
            """)
    void deleteByGameIdAndEraNumber(UUID gameId, int eraNumber);

    @Modifying
    @Query("delete from ScanEntitlementEntity scan where scan.gameId = :gameId")
    void deleteByGameId(UUID gameId);
}
