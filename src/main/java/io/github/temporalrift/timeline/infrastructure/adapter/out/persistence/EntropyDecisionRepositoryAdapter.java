package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.EntropyDecisionRepository;

@Component
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
@Profile("!in-memory")
class EntropyDecisionRepositoryAdapter implements EntropyDecisionRepository {

    private final EntropyDecisionJpaRepository decisions;

    EntropyDecisionRepositoryAdapter(EntropyDecisionJpaRepository decisions) {
        this.decisions = decisions;
    }

    @Override
    public Optional<Long> find(String purpose, String coordinate, int drawIndex) {
        return decisions
                .findByPurposeAndCoordinateAndDrawIndex(purpose, coordinate, drawIndex)
                .map(EntropyDecisionJpaRepository.Decision::word);
    }

    @Override
    public void save(String purpose, String coordinate, int drawIndex, long word) {
        decisions.recordWord(purpose, coordinate, drawIndex, word);
    }

    @Override
    public void clear() {
        decisions.deleteAllInBatch();
    }
}
