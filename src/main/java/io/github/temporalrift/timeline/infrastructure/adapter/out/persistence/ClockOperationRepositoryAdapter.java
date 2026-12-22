package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.execution.ClockAcknowledgement;
import io.github.temporalrift.timeline.domain.execution.ClockAdvance;
import io.github.temporalrift.timeline.domain.execution.ClockOperation;
import io.github.temporalrift.timeline.domain.port.out.ClockOperationRepository;

@Component
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
@Profile("!in-memory")
class ClockOperationRepositoryAdapter implements ClockOperationRepository {

    private final ClockOperationJpaRepository operations;

    ClockOperationRepositoryAdapter(ClockOperationJpaRepository operations) {
        this.operations = operations;
    }

    @Override
    public Optional<ClockOperation> find(UUID operationId) {
        return operations
                .findByOperationId(operationId)
                .map(stored -> new ClockOperation(
                        new ClockAdvance(operationId, stored.getExpectedRevision(), stored.getTargetTime()),
                        new ClockAcknowledgement(operationId, stored.getAppliedRevision(), stored.getLogicalTime())));
    }

    @Override
    public void save(ClockOperation operation) {
        var request = operation.request();
        var acknowledgement = operation.acknowledgement();
        operations.recordOperation(
                request.operationId(),
                request.expectedRevision(),
                request.targetTime(),
                acknowledgement.appliedRevision(),
                acknowledgement.logicalTime());
    }

    @Override
    public void clear() {
        operations.deleteAllInBatch();
    }
}
