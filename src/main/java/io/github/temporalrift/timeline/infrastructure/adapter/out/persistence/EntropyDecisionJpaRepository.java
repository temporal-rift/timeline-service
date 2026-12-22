package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

interface EntropyDecisionJpaRepository extends Repository<EntropyDecisionEntity, EntropyDecisionEntity.Key> {

    record Decision(long word) {}

    Optional<Decision> findByPurposeAndCoordinateAndDrawIndex(String purpose, String coordinate, int drawIndex);

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO simulation_entropy_decision (purpose, coordinate, draw_index, word)
            VALUES (:purpose, :coordinate, :drawIndex, :word)
            ON CONFLICT (purpose, coordinate, draw_index) DO NOTHING
            """, nativeQuery = true)
    void recordWord(String purpose, String coordinate, int drawIndex, long word);

    void deleteAllInBatch();
}
