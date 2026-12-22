package io.github.temporalrift.timeline.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

import io.github.temporalrift.timeline.domain.execution.ClockAcknowledgement;
import io.github.temporalrift.timeline.domain.execution.ClockAdvance;
import io.github.temporalrift.timeline.domain.execution.ClockOperation;
import io.github.temporalrift.timeline.domain.execution.Execution;
import io.github.temporalrift.timeline.domain.execution.ExecutionContext;
import io.github.temporalrift.timeline.domain.execution.ExecutionContextTestData;
import io.github.temporalrift.timeline.domain.port.out.ClockOperationRepository;
import io.github.temporalrift.timeline.domain.port.out.EntropyDecisionRepository;
import io.github.temporalrift.timeline.domain.port.out.ExecutionRepository;

/** The three simulation-only repositories: the pinned execution, its recorded clock operations and entropy words. */
public interface SimulationRepositoriesContract extends TransactionalContract {

    ExecutionRepository executions();

    ClockOperationRepository clockOperations();

    EntropyDecisionRepository entropyDecisions();

    @Test
    @DisplayName("executions: the first configuration is stored, a second is refused, and none exists beforehand")
    default void executions_firstConfigurationWins() {
        var configured = Execution.configure(ExecutionContextTestData.context("42"));
        assertThat(executions().find()).isEmpty();
        assertThat(executions().findWithLock()).isEmpty();

        assertThat(executions().insertIfAbsent(configured)).isTrue();
        assertThat(executions().insertIfAbsent(Execution.configure(ExecutionContextTestData.context("43"))))
                .isFalse();

        assertThat(executions().find()).contains(configured);
        assertThat(executions().findWithLock()).contains(configured);
    }

    @Test
    @DisplayName("executions: an update moves only the revision and logical time")
    default void executions_updateMovesRevisionAndTime() {
        var configured = Execution.configure(ExecutionContextTestData.context("42"));
        executions().insertIfAbsent(configured);
        var later = configured.logicalTime().plusSeconds(30);

        executions().update(new Execution(configured.context(), 3, later, null));

        assertThat(executions().find()).contains(new Execution(configured.context(), 3, later, null));
    }

    @Test
    @DisplayName("executions: a transaction holding the execution lock makes another one wait for its commit")
    default void executions_lockWaitsForTheHolder() throws Exception {
        var configured = Execution.configure(ExecutionContextTestData.context("42"));
        executions().insertIfAbsent(configured);
        var held = holdTransaction(() -> executions().findWithLock());
        var second = CompletableFuture.supplyAsync(
                () -> transactions().execute(status -> executions().findWithLock()));

        await().during(Duration.ofMillis(300))
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(second).isNotDone());
        assertThat(held.commit()).contains(configured);
        assertThat(second.get(30, TimeUnit.SECONDS)).contains(configured);
    }

    @Test
    @DisplayName("executions: a game binds once, close records it, and the next case stays accepted")
    default void executions_bindAndCloseRememberTheGameAndCase() {
        var configured = Execution.configure(ExecutionContextTestData.context("42"));
        var gameId = UUID.randomUUID();
        executions().insertIfAbsent(configured);

        assertThat(executions().bindGame(configured.context().caseKey(), gameId))
                .isTrue();
        assertThat(executions().find())
                .contains(new Execution(configured.context(), 0, configured.logicalTime(), gameId));
        assertThat(executions().bindGame(configured.context().caseKey(), UUID.randomUUID()))
                .isFalse();
        assertThat(executions().isClosedGame(gameId)).isFalse();
        assertThat(executions().lastClosedCaseKey()).isEmpty();

        executions().close(configured.context().caseKey());

        assertThat(executions().find()).isEmpty();
        assertThat(executions().isClosedGame(gameId)).isTrue();
        assertThat(executions().lastClosedCaseKey())
                .contains(configured.context().caseKey());
        assertThat(executions().insertIfAbsent(Execution.configure(ExecutionContextTestData.context("43"))))
                .isTrue();
    }

    @Test
    @DisplayName("executions: reopening a case admits its closed game again while another case's stays closed")
    default void executions_reopenedCaseForgetsOnlyItsClosedGame() {
        var first = Execution.configure(ExecutionContextTestData.context("42"));
        var firstGame = UUID.randomUUID();
        executions().insertIfAbsent(first);
        executions().bindGame(first.context().caseKey(), firstGame);
        executions().close(first.context().caseKey());
        var anotherGame = UUID.randomUUID();
        executions().insertIfAbsent(first);
        executions().bindGame(first.context().caseKey(), anotherGame);
        executions().close(first.context().caseKey());
        var base = ExecutionContextTestData.context("43");
        var second = Execution.configure(new ExecutionContext(
                UUID.randomUUID(),
                base.seed(),
                base.entropyVersion(),
                base.manifestDigest(),
                base.rules(),
                base.rulesDigest(),
                base.logicalTime(),
                base.seats()));
        var secondGame = UUID.randomUUID();
        executions().insertIfAbsent(second);
        executions().bindGame(second.context().caseKey(), secondGame);
        executions().close(second.context().caseKey());

        assertThat(executions().isClosedGame(firstGame)).isTrue();
        assertThat(executions().isClosedGame(anotherGame)).isTrue();
        executions().forgetClosedGames(first.context().caseKey());

        assertThat(executions().isClosedGame(firstGame)).isFalse();
        assertThat(executions().isClosedGame(anotherGame)).isFalse();
        assertThat(executions().isClosedGame(secondGame)).isTrue();
    }

    @Test
    @DisplayName("executions: a handler's scope lock makes a close wait for its commit")
    default void executions_scopeLockMakesCloseWait() throws Exception {
        var configured = Execution.configure(ExecutionContextTestData.context("42"));
        executions().insertIfAbsent(configured);
        var held = holdTransaction(() -> executions().findBoundsForHandling());
        var close = CompletableFuture.supplyAsync(
                () -> transactions().execute(status -> executions().findWithLock()));

        await().during(Duration.ofMillis(300))
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(close).isNotDone());
        assertThat(held.commit()).isPresent();
        assertThat(close.get(30, TimeUnit.SECONDS)).isPresent();
    }

    @Test
    @DisplayName("executions: a context whose rules exceed the double range still round-trips")
    default void executions_largeRulesRoundTrip() {
        var properties = ExecutionContextTestData.baselineProperties();
        properties.put("game.rules.large-integer", 9007199254740993L);
        properties.put("game.rules.fraction", 0.30000000000000004441);
        var context = ExecutionContextTestData.context("42", ExecutionContextTestData.rules(properties));
        var configured = Execution.configure(context);
        executions().insertIfAbsent(configured);

        assertThat(executions().find()).contains(configured);
    }

    @Test
    @DisplayName("clock operations: a saved operation reads back and saving it again is refused")
    default void clockOperations_savedOperationReadsBack() {
        var operationId = UUID.randomUUID();
        var instant = Instant.parse("2026-03-01T10:00:00Z");
        var operation = new ClockOperation(
                new ClockAdvance(operationId, 0, instant), new ClockAcknowledgement(operationId, 1, instant));
        assertThat(clockOperations().find(operationId)).isEmpty();

        clockOperations().save(operation);

        assertThat(clockOperations().find(operationId)).contains(operation);
        var repository = clockOperations();
        assertThatThrownBy(() -> repository.save(operation)).isInstanceOf(DataIntegrityViolationException.class);

        clockOperations().clear();

        assertThat(clockOperations().find(operationId)).isEmpty();
    }

    @Test
    @DisplayName("entropy decisions: the first word drawn at a position is kept")
    default void entropyDecisions_firstWordIsKept() {
        var coordinate = "era=1;" + UUID.randomUUID();
        assertThat(entropyDecisions().find("CARD_DEAL", coordinate, 0)).isEmpty();

        entropyDecisions().save("CARD_DEAL", coordinate, 0, 7L);
        entropyDecisions().save("CARD_DEAL", coordinate, 0, 9L);
        entropyDecisions().save("CARD_DEAL", coordinate, 1, 11L);

        assertThat(entropyDecisions().find("CARD_DEAL", coordinate, 0)).contains(7L);
        assertThat(entropyDecisions().find("CARD_DEAL", coordinate, 1)).contains(11L);
        assertThat(entropyDecisions().find("OTHER", coordinate, 0)).isEmpty();

        entropyDecisions().clear();

        assertThat(entropyDecisions().find("CARD_DEAL", coordinate, 0)).isEmpty();
    }
}
