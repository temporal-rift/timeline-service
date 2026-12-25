package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

import io.github.temporalrift.timeline.application.port.in.ReplayRoundActionsUseCase;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;

/** The era barrier identifies each committed Annihilate result, including after replay recovery. */
@TimelineServiceIntegrationTest
class AnnihilationResolvedIT {

    private static final String ANNIHILATION_RESOLVED = "AnnihilationResolved";
    private static final String ERA_RESOLUTION_COMPLETED = "EraResolutionCompleted";

    @Autowired
    GameEventsTestPublisher publisher;

    @Autowired
    TimelineEventsTestCollector collector;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    TransactionTemplate transactions;

    @Autowired
    ReplayRoundActionsUseCase replay;

    @Autowired
    RoundHandoffPort handoffs;

    @Autowired
    ApplicationContext infrastructure;

    @EnableTransactionManagement
    static class TransactionalReplay {}

    @BeforeEach
    void clearCollector() {
        collector.received.clear();
    }

    @Test
    void failedDrainRecoversInFreshTransactionsWithoutDuplicateFacts() throws Exception {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var leader = UUID.randomUUID();
        var last = new Coordinate(game, 1, 3);
        publisher.gameStarted(game);
        publisher.threeOutcomeEventDrawn(game, 1, event, leader, 40, UUID.randomUUID(), 35, UUID.randomUUID(), 25);
        publisher.specialActionPlayed(game, 1, 2, event, "ANNIHILATE", leader);
        publisher.actionRoundClosed(game, 1, 3);
        publisher.actionRoundClosed(game, 1, 2);
        var request = UUID.randomUUID();
        publisher.resolutionStarted(game, 1, request);
        var empty = new FrozenRound(List.of(), Set.of());
        replay.receive(new Coordinate(game, 1, 1), empty);
        var waiting = Handoff.EMPTY.receive(empty).close().requestResolution();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(handoffs.lock(last)).isEqualTo(waiting);
            assertThat(handoffs.lock(new Coordinate(game, 1, 2)).ready()).isTrue();
        });
        assertThat(collector.eventTypesFor(game)).doesNotContain(ANNIHILATION_RESOLVED, ERA_RESOLUTION_COMPLETED);
        int before = publicationCount(game);

        transactions.executeWithoutResult(status -> {
            replay.replay(game, 1, 1);
            assertThat(handoffs.lock(last).settled()).isTrue();
            status.setRollbackOnly();
        });
        assertThat(handoffs.lock(last)).isEqualTo(waiting);
        assertThat(publicationCount(game)).isEqualTo(before);
        for (int round = 1; round <= 3; round++) {
            assertThat(handoffs.lock(new Coordinate(game, 1, round)).settled()).isFalse();
        }

        var other = UUID.randomUUID();
        publisher.gameStarted(other);
        publisher.threeOutcomeEventDrawn(
                other, 1, UUID.randomUUID(), UUID.randomUUID(), 50, UUID.randomUUID(), 30, UUID.randomUUID(), 20);
        for (int round = 1; round <= 3; round++) {
            publisher.actionRoundClosed(other, 1, round);
        }
        publisher.resolutionStarted(other, 1, UUID.randomUUID());
        await().atMost(Duration.ofSeconds(30))
                .until(() -> collector.eventTypesFor(other).contains(ERA_RESOLUTION_COMPLETED));
        assertThat(collector.eventTypesFor(game)).doesNotContain(ERA_RESOLUTION_COMPLETED);

        raceRedeliveries(game, 1);
        publisher.resolutionStarted(game, 1, request);
        var duplicate = publisher.actionRoundClosed(game, 1, 3);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(jdbcTemplate.queryForObject(
                            "SELECT COUNT(*) FROM processed_events WHERE event_id = ?", Integer.class, duplicate))
                    .isPositive();
            assertThat(collector.eventTypesFor(game)).containsOnlyOnce(ANNIHILATION_RESOLVED, ERA_RESOLUTION_COMPLETED);
        });
        var messages = collector.messagesFor(game);
        var id = messages.stream()
                .filter(m -> ANNIHILATION_RESOLVED.equals(m.eventType()))
                .findFirst()
                .orElseThrow()
                .eventId();
        var closure = messages.stream()
                .filter(m -> ERA_RESOLUTION_COMPLETED.equals(m.eventType()))
                .findFirst()
                .orElseThrow();
        assertThat(closure.payload())
                .containsEntry("actionFactEventIds", List.of(id))
                .containsEntry("mimicCopyEventIds", List.of());
        assertThat(handoffs.lock(last)).isEqualTo(waiting.finish());
    }

    private int publicationCount(UUID game) {
        return jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_record WHERE record_key = ?", Integer.class, game.toString());
    }

    @Test
    void restartedHandlerRacesFinalClosesAfterCommittedRounds() throws Exception {
        var game = UUID.randomUUID();
        publisher.gameStarted(game);
        publisher.threeOutcomeEventDrawn(
                game, 1, UUID.randomUUID(), UUID.randomUUID(), 50, UUID.randomUUID(), 30, UUID.randomUUID(), 20);
        publisher.actionRoundClosed(game, 1, 1);
        publisher.actionRoundClosed(game, 1, 2);
        publisher.resolutionStarted(game, 1, UUID.randomUUID());
        var last = new Coordinate(game, 1, 3);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(handoffs.lock(last)).isEqualTo(Handoff.EMPTY.requestResolution()));
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(
                                handoffs.lock(new Coordinate(game, 1, 2)).settled())
                        .isTrue());
        var empty = new FrozenRound(List.of(), Set.of());
        replay.receive(last, empty);
        assertThat(collector.eventTypesFor(game)).doesNotContain(ERA_RESOLUTION_COMPLETED);
        raceRedeliveries(game, 3);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(
                        () -> assertThat(collector.eventTypesFor(game)).containsOnlyOnce(ERA_RESOLUTION_COMPLETED));
        assertThat(handoffs.lock(last))
                .isEqualTo(Handoff.EMPTY.close().receive(empty).finish().requestResolution());
        assertThat(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_record WHERE record_key = ? "
                                + "AND payload::jsonb->'headers'->>'eventType' = ?",
                        Integer.class,
                        game.toString(),
                        ERA_RESOLUTION_COMPLETED))
                .isOne();
    }

    private void raceRedeliveries(UUID game, int missingRound) throws Exception {
        var start = new CountDownLatch(1);
        try (var restarted = new AnnotationConfigApplicationContext();
                var pool = Executors.newFixedThreadPool(4)) {
            restarted.setParent(infrastructure);
            restarted.register(TransactionalReplay.class, AopUtils.getTargetClass(replay));
            restarted.refresh();
            var fresh = restarted.getBean(ReplayRoundActionsUseCase.class);
            assertThat(fresh).isNotSameAs(replay);
            var runs = List.<Runnable>of(
                    () -> fresh.replay(game, 1, missingRound),
                    () -> fresh.replay(game, 1, 3),
                    () -> fresh.replay(game, 1, 3),
                    () -> fresh.requestResolution(game, 1));
            var attempts = runs.stream()
                    .map(run -> pool.submit(() -> {
                        start.await();
                        run.run();
                        return true;
                    }))
                    .toList();
            start.countDown();
            for (var attempt : attempts) {
                assertThat(attempt.get(30, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void annihilateOnTheLeader_isPublishedBeforeTheEraResolutionBarrier() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var leaderId = UUID.randomUUID();
        publisher.gameStarted(gameId);
        publisher.threeOutcomeEventDrawn(
                gameId, 1, eventId, leaderId, 40, UUID.randomUUID(), 35, UUID.randomUUID(), 25);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT COUNT(*) FROM future_event_era_index WHERE game_id = ? AND era_number = ?",
                                Integer.class,
                                gameId,
                                1))
                        .isEqualTo(1));

        publisher.specialActionPlayed(gameId, 1, 2, eventId, "ANNIHILATE", leaderId);
        publisher.actionRoundClosed(gameId, 1, 1);
        publisher.actionRoundClosed(gameId, 1, 2);
        publisher.actionRoundClosed(gameId, 1, 3);
        publisher.resolutionStarted(gameId, 1, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(collector.eventTypesFor(gameId)).contains(ERA_RESOLUTION_COMPLETED));
        var eventTypes = collector.eventTypesFor(gameId);
        assertThat(eventTypes).containsOnlyOnce(ANNIHILATION_RESOLVED);
        assertThat(eventTypes.indexOf(ANNIHILATION_RESOLVED)).isLessThan(eventTypes.indexOf(ERA_RESOLUTION_COMPLETED));
        var resolution = collector.messagesFor(gameId).stream()
                .filter(m -> ANNIHILATION_RESOLVED.equals(m.eventType()))
                .findFirst()
                .orElseThrow()
                .payload();
        assertThat(resolution)
                .containsEntry("erased", true)
                .containsEntry("wasLeading", true)
                .doesNotContainKey("blockedByChainProtection");
        assertThat(resolution.get("targetOutcomeId")).hasToString(leaderId.toString());
    }
}
