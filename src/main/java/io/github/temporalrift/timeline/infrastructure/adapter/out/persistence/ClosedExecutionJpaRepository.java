package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

interface ClosedExecutionJpaRepository extends Repository<ClosedExecutionEntity, Short> {
    record LastCase(UUID caseKey) {}

    Optional<LastCase> findFirstBy();

    @Modifying
    @Query(value = """
            INSERT INTO simulation_closed_execution (id, case_key) VALUES (1, :caseKey)
            ON CONFLICT (id) DO UPDATE SET case_key = EXCLUDED.case_key
            """, nativeQuery = true)
    void rememberCase(UUID caseKey);
}
