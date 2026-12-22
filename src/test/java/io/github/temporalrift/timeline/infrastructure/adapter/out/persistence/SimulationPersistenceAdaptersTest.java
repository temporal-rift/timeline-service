package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.BDDMockito;

import io.github.temporalrift.timeline.domain.execution.ClockAcknowledgement;
import io.github.temporalrift.timeline.domain.execution.ClockAdvance;
import io.github.temporalrift.timeline.domain.execution.ClockOperation;
import io.github.temporalrift.timeline.domain.execution.Execution;
import io.github.temporalrift.timeline.domain.execution.ExecutionContextTestData;

class SimulationPersistenceAdaptersTest {

    private final SimulationExecutionJpaRepository repository = mock(SimulationExecutionJpaRepository.class);
    private final EntityManager entityManager = mock(EntityManager.class);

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
        var executions = new ExecutionRepositoryAdapter(repository);
        var execution = Execution.configure(ExecutionContextTestData.context("42"));

        assertThat(executions.find()).isEmpty();
        assertThat(executions.findWithLock()).isEmpty();
        assertThat(executions.insertIfAbsent(execution)).isFalse();
        executions.update(execution);

        verify(repository).advance(execution.logicalTime(), execution.revision());
    }

    @Test
    @DisplayName("the gameplay check looks at every non-control table")
    void gameplay_isCleanChecksGameplayTables() {
        givenTables("game_membership", "event_store");
        var existence = mock(Query.class);
        BDDMockito.given(entityManager.createNativeQuery(
                        ArgumentMatchers.contains("SELECT EXISTS"), ArgumentMatchers.eq(Boolean.class)))
                .willReturn(existence);
        BDDMockito.given(existence.getSingleResult()).willReturn(false);

        assertThat(new GameplayDiscardAdapter(entityManager).isClean()).isTrue();

        verify(entityManager)
                .createNativeQuery(ArgumentMatchers.contains("game_membership"), ArgumentMatchers.eq(Boolean.class));
    }

    @Test
    void discardLocksTheOutboxBeforeClaimsEvenWhenCatalogOrderIsReversed() {
        givenTables("outbox_delivery_claim", "outbox_events");

        var truncate = mock(Query.class);
        BDDMockito.given(entityManager.createNativeQuery(
                        "TRUNCATE TABLE \"outbox_events\", \"outbox_delivery_claim\" RESTART IDENTITY CASCADE"))
                .willReturn(truncate);
        new GameplayDiscardAdapter(entityManager).discardAll();
        verify(truncate).executeUpdate();
    }

    @Test
    @DisplayName("the execution probe counts unrelayed outbox records")
    void outbox_countsIncompletePublications() {
        BDDMockito.given(repository.pendingPublications()).willReturn(3);
        assertThat(new ExecutionProbeAdapter(repository).pendingPublications()).isEqualTo(3);
    }

    private void givenTables(String... tables) {
        var catalog = mock(Query.class);
        BDDMockito.given(entityManager.createNativeQuery(
                        ArgumentMatchers.contains("pg_tables"), ArgumentMatchers.eq(String.class)))
                .willReturn(catalog);
        BDDMockito.given(catalog.getResultList()).willReturn(List.of(tables));
    }
}
