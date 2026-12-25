package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import io.github.temporalrift.timeline.application.command.ConnectionSettlement;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

/** Persistence and concurrency guarantees at the chain publication boundary. */
@TimelineServiceIntegrationTest
class WeaverChainSagaIT {

    private static final String CHAIN_LINK_THREADED = "ChainLinkThreaded";
    private static final String CHAIN_LINK_ADDED = "ChainLinkAdded";

    @Autowired
    GameEventsTestPublisher rounds;

    @Autowired
    TimelineEventsTestCollector collector;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    DrawRoll drawRoll;

    @Autowired
    WeaverChainSagaUseCase saga;

    @Autowired
    WeaverPublicationStore publications;

    @Autowired
    TransactionTemplate transactions;

    @Autowired
    WeaverChainRepository chains;

    @Autowired
    TimelineEventPublisher publisher;

    @Autowired
    FutureEventEraIndexPort index;

    @Test
    void closedManifestRollsBackChainAppendAndPublication() {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var outcome = UUID.randomUUID();
        draftEra(game, event, outcome);
        assertThat(saga.playThread(game, 1, UUID.randomUUID(), event, outcome)).isTrue();
        awaitChainLinkThreaded(game, 1);
        var before = transactions.execute(tx -> {
            var closed = publications.lock(game).close(1);
            publications.save(game, closed);
            return closed;
        });
        Set<UUID> annihilated = Set.of();
        assertThatThrownBy(() -> saga.resolvePendingLink(game, 1, event, outcome, annihilated))
                .hasMessageContaining("Chain fact after scoring manifest closed");
        transactions.executeWithoutResult(tx -> {
            assertThat(publications.lock(game)).isEqualTo(before);
            var chain = chains.findById(before.snapshot().chainId());
            assertThat(chain.links()).isEmpty();
            assertThat(chain.pendingLink().eventId()).isEqualTo(event);
            assertThat(chain.pendingLink().outcomeId()).isEqualTo(outcome);
        });
        assertThat(jdbcTemplate.queryForList(
                        "SELECT payload::jsonb->'headers'->>'eventType' FROM outbox_record WHERE record_key=?",
                        String.class,
                        game.toString()))
                .doesNotContain(CHAIN_LINK_ADDED);
        assertThat(payloadsOf(messagesFor(game), CHAIN_LINK_ADDED)).isEmpty();
    }

    @Test
    void concurrentThreadsAndObjectiveUpdatePreserveBothPublishedStates() throws Exception {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        var event = UUID.randomUUID();
        var outcome = UUID.randomUUID();
        draftEra(game, event, outcome);
        transactions.executeWithoutResult(tx -> {
            index.open(new EraOpeningPublished(game, 3, List.of()));
            index.saveConnections(
                    game, 3, WeaverConnections.atOpening(WeaverConnections.Lineage.EMPTY, Map.of(), List.of()));
        });
        var start = new CyclicBarrier(3);
        Callable<Boolean> thread = () -> {
            start.await(10, TimeUnit.SECONDS);
            return saga.playThread(game, 1, player, event, outcome);
        };
        var target = new Target(UUID.randomUUID(), UUID.randomUUID());
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = workers.submit(thread);
            var second = workers.submit(thread);
            var update = workers.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                transactions.executeWithoutResult(tx -> {
                    var before = index.connections(game, 3).orElseThrow();
                    var after = before.thread(player, target, WeaverConnections.ThreadStatus.LIVE);
                    new ConnectionSettlement(index, publisher, Clock.systemUTC()).save(game, 3, before, after);
                });
                return true;
            });
            assertThat(first.get(20, TimeUnit.SECONDS)).isNotEqualTo(second.get(20, TimeUnit.SECONDS));
            assertThat(update.get(20, TimeUnit.SECONDS)).isTrue();
        }
        transactions.executeWithoutResult(tx -> {
            var state = publications.lock(game);
            assertThat(state.revision()).isOne();
            assertThat(state.snapshot().pending()).isEqualTo(new Target(event, outcome));
            assertThat(state.connections().get(3).revision()).isOne();
            assertThat(index.connections(game, 3).orElseThrow().pending()).isEqualTo(target);
        });
        awaitChainLinkThreaded(game, 1);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(game), "WeaverConnectionStatePublished"))
                        .singleElement()
                        .satisfies(payload ->
                                assertThat(payload.get("connectionRevision")).hasToString("1")));
    }

    @BeforeEach
    void clearCollector() {
        drawRoll.pin(0);
        collector.received.clear();
    }

    @AfterEach
    void releaseDrawRoll() {
        drawRoll.release();
    }

    private void draftEra(UUID game, UUID event, UUID outcome) {
        rounds.gameStarted(game);
        rounds.threeOutcomeEventDrawn(game, 1, event, outcome, 60, UUID.randomUUID(), 25, UUID.randomUUID(), 15);
        awaitFutureEventIndexed(game, 1);
    }

    private void awaitChainLinkThreaded(UUID gameId, int expectedCount) {
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_LINK_THREADED))
                        .hasSize(expectedCount));
    }

    private void awaitFutureEventIndexed(UUID gameId, int eraNumber) {
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT COUNT(*) FROM future_event_era_index WHERE game_id = ? AND era_number = ?",
                                Integer.class,
                                gameId,
                                eraNumber))
                        .isPositive());
    }

    private List<TimelineEventsTestCollector.CollectedMessage> messagesFor(UUID gameId) {
        return collector.received.stream()
                .filter(m -> gameId.toString().equals(m.payload().get("gameId")))
                .toList();
    }

    private static List<Map<String, Object>> payloadsOf(
            List<TimelineEventsTestCollector.CollectedMessage> messages, String eventType) {
        return messages.stream()
                .filter(m -> eventType.equals(m.eventType()))
                .map(TimelineEventsTestCollector.CollectedMessage::payload)
                .toList();
    }
}
