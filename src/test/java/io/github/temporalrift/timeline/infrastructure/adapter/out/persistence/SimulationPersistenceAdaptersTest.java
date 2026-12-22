package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.BDDMockito;

import io.github.temporalrift.timeline.domain.execution.ClockAcknowledgement;
import io.github.temporalrift.timeline.domain.execution.ClockAdvance;
import io.github.temporalrift.timeline.domain.execution.ClockOperation;
import io.github.temporalrift.timeline.domain.execution.Execution;
import io.github.temporalrift.timeline.domain.execution.ExecutionContextTestData;
import io.github.temporalrift.timeline.infrastructure.adapter.out.outbox.OutboxEventJpaRepository;

class SimulationPersistenceAdaptersTest {

    private final SimulationExecutionJpaRepository repository = mock(SimulationExecutionJpaRepository.class);

    @Test
    @DisplayName("a repeated lookup of an unknown entropy word finds nothing")
    void entropyDecisions_unknownWord_isEmpty() {
        var words = mock(EntropyDecisionJpaRepository.class);
        var decisions = new EntropyDecisionRepositoryAdapter(words);

        assertThat(decisions.find("CARD_DEAL", "era=1", 0)).isEmpty();
        decisions.save("CARD_DEAL", "era=1", 0, 7L);

        verify(words).recordWord("CARD_DEAL", "era=1", 0, 7L);
    }

    @Test
    @DisplayName("an unknown clock operation is absent and saving one writes its request and acknowledgement")
    void clockOperations_unknownOperation_isAbsent() {
        var clock = mock(ClockOperationJpaRepository.class);
        var operations = new ClockOperationRepositoryAdapter(clock);
        var operationId = UUID.randomUUID();
        var instant = Instant.parse("2026-03-01T10:00:00Z");

        assertThat(operations.find(operationId)).isEmpty();
        operations.save(new ClockOperation(
                new ClockAdvance(operationId, 0, instant), new ClockAcknowledgement(operationId, 1, instant)));

        verify(clock).recordOperation(operationId, 0, instant, 1, instant);
    }

    @Test
    @DisplayName("an unconfigured lane has no execution, and a rejected insert reports it was not stored")
    void executions_emptyLane_hasNoExecution() {
        var executions = new ExecutionRepositoryAdapter(
                repository,
                mock(SimulationSeatJpaRepository.class),
                mock(ClosedGameJpaRepository.class),
                mock(ClosedExecutionJpaRepository.class));
        var execution = Execution.configure(ExecutionContextTestData.context("42"));

        assertThat(executions.find()).isEmpty();
        assertThat(executions.findWithLock()).isEmpty();
        assertThat(executions.insertIfAbsent(execution)).isFalse();
        executions.update(execution);

        verify(repository).advance(execution.logicalTime(), execution.revision());
    }

    @Test
    @DisplayName("the execution probe counts unrelayed outbox records")
    void outbox_countsIncompletePublications() {
        var outbox = mock(OutboxEventJpaRepository.class);
        BDDMockito.given(outbox.pendingPublications()).willReturn(3);
        var probe = new ExecutionProbeAdapter(
                repository,
                mock(ProcessedEventJpaRepository.class),
                mock(ParadoxResolutionPhaseJpaRepository.class),
                outbox);
        assertThat(probe.pendingPublications()).isEqualTo(3);
    }
}
