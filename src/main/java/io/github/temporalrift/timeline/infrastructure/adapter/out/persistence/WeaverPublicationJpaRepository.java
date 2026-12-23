package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

interface WeaverPublicationJpaRepository extends Repository<WeaverPublicationEntity, UUID> {
    @Modifying
    @Query(
            value = "INSERT INTO weaver_publication(game_id) VALUES (:gameId) ON CONFLICT DO NOTHING",
            nativeQuery = true)
    void anchor(UUID gameId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    WeaverPublicationEntity findByGameId(UUID gameId);
}
