package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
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

/**
 * Kafka-level proof of the Weaver chain saga: THREAD opens a pending link on a not-yet-resolved current-era
 * outcome; the pending link confirms (ChainLinkAdded) when its era resolves as predicted, growing the same chain
 * across era boundaries until the third link completes it; a redelivered THREAD emits only one ChainLinkThreaded;
 * GameEnded invalidates an incomplete chain's pending link; REWEAVE moves an annihilated pending link to a live
 * outcome that confirms only by winning; and an Annihilate naming an already-resolved,
 * confirmed-linked outcome is a no-op (only the chain's open pending link, if any, can ever be invalidated).
 */
@TimelineServiceIntegrationTest
class WeaverChainSagaIT {

    private static final String GAME_EVENTS_TOPIC = "game.events";
    private static final String OUTCOME_APPLIED = "OutcomeApplied";
    private static final String CHAIN_LINK_THREADED = "ChainLinkThreaded";
    private static final String CHAIN_LINK_ADDED = "ChainLinkAdded";
    private static final String CHAIN_COMPLETED = "ChainCompleted";
    private static final String CHAIN_RE_ANCHORED = "ChainReAnchored";
    private static final String CHAIN_LINK_INVALIDATED = "ChainLinkInvalidated";
    private static final String PARADOX_DETECTED = "ParadoxDetected";

    @Autowired
    KafkaTemplate<Object, Object> kafkaTemplate;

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
        draftEra(game, 2, event, outcome);
        assertThat(saga.playThread(game, 2, UUID.randomUUID(), event, outcome)).isTrue();
        awaitChainLinkThreaded(game, 1);
        var before = transactions.execute(tx -> {
            var closed = publications.lock(game).close(2);
            publications.save(game, closed);
            return closed;
        });
        Set<UUID> annihilated = Set.of();
        assertThatThrownBy(() -> saga.resolvePendingLink(game, 2, event, outcome, annihilated))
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
        draftEra(game, 2, event, outcome);
        transactions.executeWithoutResult(tx -> {
            index.open(new EraOpeningPublished(game, 3, List.of()));
            index.saveConnections(
                    game, 3, WeaverConnections.atOpening(WeaverConnections.Lineage.EMPTY, Map.of(), List.of()));
        });
        var start = new CyclicBarrier(3);
        Callable<Boolean> thread = () -> {
            start.await(10, TimeUnit.SECONDS);
            return saga.playThread(game, 2, player, event, outcome);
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

    @Test
    void threadAcrossThreeEras_completesChainAndEndsSaga() {
        var gameId = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var era2Event = UUID.randomUUID();
        var era2Winner = UUID.randomUUID();
        var era3Event = UUID.randomUUID();
        var era3Winner = UUID.randomUUID();
        var era4Event = UUID.randomUUID();
        var era4Winner = UUID.randomUUID();

        draftDeterministicEra(gameId, 2, era2Event, era2Winner);
        publishThread(gameId, 2, 2, weaver, era2Event, era2Winner, UUID.randomUUID());
        publishActionRoundClosed(gameId, 2, 2);
        awaitChainLinkThreaded(gameId, 1);
        resolveEra(gameId, 2, era2Event, era2Winner);
        awaitChainLinkAdded(gameId, 1);

        draftDeterministicEra(gameId, 3, era3Event, era3Winner);
        publishThread(gameId, 3, 2, weaver, era3Event, era3Winner, UUID.randomUUID());
        publishActionRoundClosed(gameId, 3, 2);
        awaitChainLinkThreaded(gameId, 2);
        resolveEra(gameId, 3, era3Event, era3Winner);
        awaitChainLinkAdded(gameId, 2);

        draftDeterministicEra(gameId, 4, era4Event, era4Winner);
        publishThread(gameId, 4, 2, weaver, era4Event, era4Winner, UUID.randomUUID());
        publishActionRoundClosed(gameId, 4, 2);
        awaitChainLinkThreaded(gameId, 3);
        resolveEra(gameId, 4, era4Event, era4Winner);

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(
                        () -> assertThat(eventTypesOf(messagesFor(gameId))).contains(CHAIN_COMPLETED));

        var added = payloadsOf(messagesFor(gameId), CHAIN_LINK_ADDED);
        var chainId = assertChainGrowth(added, era2Event);
        var completed = payloadsOf(messagesFor(gameId), CHAIN_COMPLETED).getFirst();
        assertThat(completed.get("chainId")).hasToString(chainId);
        assertThat(completed.get("playerId")).hasToString(weaver.toString());
        assertThat((List<?>) completed.get("links")).hasSize(3);
        assertCompletedSnapshot(
                completed, added.getLast(), List.of(era2Event.toString(), era3Event.toString(), era4Event.toString()));
        assertFinalReceipts(gameId);
    }

    private static String assertChainGrowth(List<Map<String, Object>> added, UUID era2Event) {
        assertThat(added).hasSize(3);
        var chainId = added.get(0).get("chainId").toString();
        assertThat(added)
                .allSatisfy(payload -> assertThat(payload.get("chainId")).hasToString(chainId));
        assertThat(added.get(0)).containsEntry("chainLength", 1).containsEntry("eraNumber", 2);
        assertThat(added.get(1)).containsEntry("chainLength", 2);
        assertThat(added.get(2)).containsEntry("chainLength", 3);
        assertThat(added.get(0).get("linkedEventId")).hasToString(era2Event.toString());
        assertThat(added.get(1).get("previousLinkEventId")).hasToString(era2Event.toString());
        return chainId;
    }

    private static void assertCompletedSnapshot(
            Map<String, Object> completed, Map<String, Object> last, List<String> ids) {
        var snapshot = completed.get("chainState");
        assertThat(snapshot).isEqualTo(last.get("chainState"));
        Map<Object, Object> fields = new HashMap<>((Map<?, ?>) snapshot);
        assertThat(fields)
                .containsEntry("chainId", completed.get("chainId"))
                .containsEntry("status", "COMPLETED")
                .containsEntry("length", 3)
                .containsEntry("confirmedEventIds", ids)
                .containsEntry("revision", 6)
                .doesNotContainKey("playerId");
    }

    private void assertFinalReceipts(UUID gameId) {
        var expected = messagesFor(gameId).stream()
                .filter(m -> CHAIN_LINK_ADDED.equals(m.eventType()) || CHAIN_COMPLETED.equals(m.eventType()))
                .filter(m -> Integer.valueOf(4).equals(m.payload().get("eraNumber")))
                .map(TimelineEventsTestCollector.CollectedMessage::eventId)
                .toList();
        assertThat(expected).hasSize(2).doesNotContainNull();
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), "EraResolutionCompleted"))
                        .anySatisfy(payload -> {
                            assertThat(payload).containsEntry("eraNumber", 4);
                            assertThat(payload).containsEntry("chainFactEventIds", expected);
                        }));
    }

    @Test
    void reweaveOffAnnihilatedPendingOutcome_confirmsOnlyWhenNewOutcomeWins() {
        var gameId = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        for (var era : List.of(1, 2)) {
            var eventId = UUID.randomUUID();
            var winner = UUID.randomUUID();
            draftDeterministicEra(gameId, era, eventId, winner);
            publishThread(gameId, era, 2, weaver, eventId, winner, UUID.randomUUID());
            publishActionRoundClosed(gameId, era, 2);
            awaitChainLinkThreaded(gameId, era);
            resolveEra(gameId, era, eventId, winner);
            awaitChainLinkAdded(gameId, era);
        }

        var event = UUID.randomUUID();
        var predicted = UUID.randomUUID();
        var reAimed = UUID.randomUUID();
        var other = UUID.randomUUID();
        publishEraStarted(gameId, 3);
        publishEventsDrawn(gameId, 3, event, reAimed, predicted, other);
        awaitFutureEventIndexed(gameId, 3);
        publishThread(gameId, 3, 1, weaver, event, predicted, UUID.randomUUID());
        publishActionRoundClosed(gameId, 3, 1);
        awaitChainLinkThreaded(gameId, 3);
        // Submitted before the Annihilates, yet judged after them: Reweave escapes the same round's erasure.
        publishReweave(gameId, 3, 2, weaver, event, reAimed);
        publishSpecialActionPlayed(gameId, 3, 2, UUID.randomUUID(), "ANNIHILATE", event, predicted);
        publishActionRoundClosed(gameId, 3, 2);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_RE_ANCHORED))
                        .hasSize(1));
        assertThat(eventTypesOf(messagesFor(gameId))).doesNotContain(CHAIN_COMPLETED);

        resolveEra(gameId, 3, event, reAimed);

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_COMPLETED))
                        .hasSize(1));
        var reAnchored = payloadsOf(messagesFor(gameId), CHAIN_RE_ANCHORED).getFirst();
        assertThat(reAnchored).containsEntry("chainLength", 2);
        assertThat(reAnchored.get("discardedOutcomeId")).hasToString(predicted.toString());
        assertThat(payloadsOf(messagesFor(gameId), CHAIN_LINK_ADDED)).anySatisfy(payload -> {
            assertThat(payload).containsEntry("chainLength", 3);
            assertThat(payload.get("linkedOutcomeId")).hasToString(reAimed.toString());
        });
        assertThat(eventTypesOf(messagesFor(gameId))).doesNotContain(PARADOX_DETECTED);
        var chainId = UUID.fromString(reAnchored.get("chainId").toString());
        assertThat(jdbcTemplate.queryForObject(
                        "SELECT reweave_used_era FROM weaver_chain_saga WHERE chain_id = ?", Integer.class, chainId))
                .isEqualTo(3);
    }

    /**
     * A confirmed chain link always references an already-resolved {@code FutureEvent}, and every
     * {@code FutureEvent} mutation — including {@code annihilateOutcome} — refuses to touch a resolved event.
     * Game-service does not restrict Annihilate's target to the current era, so a client can legitimately name a
     * past, already-resolved, confirmed-linked event. Only the chain's open pending link (naming a not-yet-resolved
     * current-era outcome) can ever be invalidated by an Annihilate; a confirmed link is untouched either way.
     */
    @Test
    void annihilateAgainstAnAlreadyResolvedConfirmedLink_doesNotInvalidateIt() {
        var gameId = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var era1Event = UUID.randomUUID();
        var era1Winner = UUID.randomUUID();
        var era2Event = UUID.randomUUID();
        var era2Winner = UUID.randomUUID();

        draftDeterministicEra(gameId, 1, era1Event, era1Winner);
        publishThread(gameId, 1, 2, weaver, era1Event, era1Winner, UUID.randomUUID());
        publishActionRoundClosed(gameId, 1, 2);
        awaitChainLinkThreaded(gameId, 1);
        resolveEra(gameId, 1, era1Event, era1Winner);
        awaitChainLinkAdded(gameId, 1);

        draftEra(gameId, 2, era2Event, era2Winner);
        publishSpecialActionPlayed(gameId, 2, UUID.randomUUID(), "ANNIHILATE", era1Event, era1Winner);
        publishActionRoundClosed(gameId, 2, 1);
        resolveEra(gameId, 2, era2Event, era2Winner);

        assertThat(eventTypesOf(messagesFor(gameId))).doesNotContain(CHAIN_LINK_INVALIDATED);
    }

    @Test
    void redeliveredThread_emitsOnlyOneChainLinkThreaded() {
        var gameId = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var era2Event = UUID.randomUUID();
        var era2Winner = UUID.randomUUID();
        var threadEventId = UUID.randomUUID();

        draftEra(gameId, 2, era2Event, era2Winner);
        publishThread(gameId, 2, 1, weaver, era2Event, era2Winner, threadEventId);
        publishThread(gameId, 2, 1, weaver, era2Event, era2Winner, threadEventId);
        publishActionRoundClosed(gameId, 2, 1);
        awaitChainLinkThreaded(gameId, 1);

        await().pollDelay(Duration.ofSeconds(5))
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_LINK_THREADED))
                        .hasSize(1));
    }

    @Test
    void gameEnded_invalidatesPendingLinkWithoutFurtherChainEvents() {
        var gameId = UUID.randomUUID();
        var weaver = UUID.randomUUID();
        var era2Event = UUID.randomUUID();
        var era2Winner = UUID.randomUUID();

        draftEra(gameId, 2, era2Event, era2Winner);
        publishThread(gameId, 2, 1, weaver, era2Event, era2Winner, UUID.randomUUID());
        publishActionRoundClosed(gameId, 2, 1);
        awaitChainLinkThreaded(gameId, 1);
        publishGameEnded(gameId);
        // Wait until GameEnded closes the saga and invalidates its pending link before ANNIHILATE arrives.
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT COUNT(*) FROM weaver_chain_saga WHERE game_id = ? AND status = 'OPEN'",
                                Integer.class,
                                gameId))
                        .isZero());
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_LINK_INVALIDATED))
                        .hasSize(1));
        publishSpecialActionPlayed(gameId, 2, 2, UUID.randomUUID(), "ANNIHILATE", era2Event, era2Winner);
        publishActionRoundClosed(gameId, 2, 2);

        await().pollDelay(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_LINK_INVALIDATED))
                        .hasSize(1));
    }

    private void draftEra(UUID gameId, int eraNumber, UUID eventId, UUID winner) {
        publishEraStarted(gameId, eraNumber);
        publishEventsDrawn(gameId, eraNumber, eventId, winner);
        awaitFutureEventIndexed(gameId, eraNumber);
    }

    /**
     * Drafts an era whose threaded outcome is declared first, so the pinned roll draws it. No outcome can be
     * guaranteed, so without the pin the weighted draw would only <i>likely</i> confirm the link.
     */
    private void draftDeterministicEra(UUID gameId, int eraNumber, UUID eventId, UUID winner) {
        publishEraStarted(gameId, eraNumber);
        publishEventsDrawn(gameId, eraNumber, eventId, winner, UUID.randomUUID(), UUID.randomUUID());
        awaitFutureEventIndexed(gameId, eraNumber);
        publishActionRoundClosed(gameId, eraNumber, 1);
    }

    private void resolveEra(UUID gameId, int eraNumber, UUID eventId, UUID expectedWinnerId) {
        publishActionRoundClosed(gameId, eraNumber, 2);
        publishActionRoundClosed(gameId, eraNumber, 3);
        publish(gameId, "ResolutionStarted", Map.of("gameId", gameId, "eraNumber", eraNumber));
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), OUTCOME_APPLIED))
                        .anySatisfy(payload -> {
                            assertThat(payload.get("eventId")).hasToString(eventId.toString());
                            assertThat(payload.get("winningOutcomeId")).hasToString(expectedWinnerId.toString());
                        }));
    }

    private void awaitChainLinkThreaded(UUID gameId, int expectedCount) {
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_LINK_THREADED))
                        .hasSize(expectedCount));
    }

    private void awaitChainLinkAdded(UUID gameId, int chainLength) {
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(payloadsOf(messagesFor(gameId), CHAIN_LINK_ADDED))
                        .anySatisfy(payload -> assertThat(payload).containsEntry("chainLength", chainLength)));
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

    private void publishThread(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            UUID playerId,
            UUID targetEventId,
            UUID targetOutcomeId,
            UUID eventId) {
        var payload = new HashMap<String, Object>();
        payload.put("gameId", gameId);
        payload.put("eraNumber", eraNumber);
        payload.put("roundNumber", roundNumber);
        payload.put("playerId", playerId);
        payload.put("faction", "WEAVERS");
        payload.put("specialAction", "THREAD");
        payload.put("sourceEventId", null);
        payload.put("sourceOutcomeId", null);
        payload.put("targetEventId", targetEventId);
        payload.put("targetOutcomeId", targetOutcomeId);
        payload.put("targetPlayerId", null);
        publish(gameId, "SpecialActionPlayed", payload, eventId);
    }

    private void publishReweave(
            UUID gameId, int eraNumber, int roundNumber, UUID playerId, UUID eventId, UUID outcomeId) {
        var payload = new HashMap<String, Object>();
        payload.put("gameId", gameId);
        payload.put("eraNumber", eraNumber);
        payload.put("roundNumber", roundNumber);
        payload.put("playerId", playerId);
        payload.put("faction", "WEAVERS");
        payload.put("specialAction", "REWEAVE");
        payload.put("sourceEventId", null);
        payload.put("sourceOutcomeId", null);
        payload.put("targetEventId", eventId);
        payload.put("targetOutcomeId", outcomeId);
        payload.put("targetPlayerId", null);
        publish(gameId, "SpecialActionPlayed", payload);
    }

    private void publishSpecialActionPlayed(
            UUID gameId, int eraNumber, UUID playerId, String specialAction, UUID targetEventId, UUID targetOutcomeId) {
        publishSpecialActionPlayed(gameId, eraNumber, 1, playerId, specialAction, targetEventId, targetOutcomeId);
    }

    private void publishSpecialActionPlayed(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            UUID playerId,
            String specialAction,
            UUID targetEventId,
            UUID targetOutcomeId) {
        var payload = new HashMap<String, Object>();
        payload.put("gameId", gameId);
        payload.put("eraNumber", eraNumber);
        payload.put("roundNumber", roundNumber);
        payload.put("playerId", playerId);
        payload.put("faction", "ERASERS");
        payload.put("specialAction", specialAction);
        payload.put("sourceEventId", null);
        payload.put("sourceOutcomeId", null);
        payload.put("targetEventId", targetEventId);
        payload.put("targetOutcomeId", targetOutcomeId);
        payload.put("targetPlayerId", null);
        publish(gameId, "SpecialActionPlayed", payload);
    }

    private void publishActionRoundClosed(UUID gameId, int eraNumber, int roundNumber) {
        publish(
                gameId,
                "ActionRoundClosed",
                Map.of(
                        "gameId",
                        gameId,
                        "eraNumber",
                        eraNumber,
                        "roundNumber",
                        roundNumber,
                        "closedReason",
                        "ALL_SUBMITTED",
                        "totalActions",
                        1));
    }

    private void publishGameEnded(UUID gameId) {
        publish(
                gameId,
                "GameEnded",
                Map.of("gameId", gameId, "endReason", "SCORE_THRESHOLD", "finalScores", List.of()));
    }

    private void publishEraStarted(UUID gameId, int eraNumber) {
        publish(
                gameId,
                "EraStarted",
                Map.of(
                        "gameId",
                        gameId,
                        "eraNumber",
                        eraNumber,
                        "carryOverEventIds",
                        List.of(),
                        "playerIds",
                        List.of()));
    }

    /**
     * {@code winnerOutcomeId} is declared first with all the weight, so the pinned roll draws it even after a Thread
     * push spreads weight onto the others; this file tests Weaver chain mechanics, not the weighted draw itself.
     */
    private void publishEventsDrawn(UUID gameId, int eraNumber, UUID futureEventId, UUID winnerOutcomeId) {
        publishEventsDrawn(gameId, eraNumber, futureEventId, winnerOutcomeId, UUID.randomUUID(), UUID.randomUUID());
    }

    private void publishEventsDrawn(
            UUID gameId,
            int eraNumber,
            UUID futureEventId,
            UUID winnerOutcomeId,
            UUID secondOutcomeId,
            UUID thirdOutcomeId) {
        publish(
                gameId,
                "EventsDrawn",
                Map.of(
                        "gameId",
                        gameId,
                        "eraNumber",
                        eraNumber,
                        "events",
                        List.of(Map.of(
                                "eventId",
                                futureEventId,
                                "title",
                                "Test Future Event",
                                "carryOverState",
                                "FRESH",
                                "outcomes",
                                List.of(
                                        outcome(winnerOutcomeId, "winner", 100),
                                        outcome(secondOutcomeId, "second", 0),
                                        outcome(thirdOutcomeId, "third", 0))))));
    }

    private static Map<String, Object> outcome(UUID outcomeId, String description, int initialProbability) {
        return Map.of("outcomeId", outcomeId, "description", description, "initialProbability", initialProbability);
    }

    private void publish(UUID gameId, String eventType, Object payload) {
        publish(gameId, eventType, payload, UUID.randomUUID());
    }

    private void publish(UUID gameId, String eventType, Object payload, UUID eventId) {
        Message<Object> message = MessageBuilder.withPayload(payload)
                .setHeader(KafkaHeaders.TOPIC, GAME_EVENTS_TOPIC)
                .setHeader(KafkaHeaders.KEY, gameId.toString())
                .setHeader("eventId", eventId.toString())
                .setHeader("aggregateId", gameId.toString())
                .setHeader("aggregateType", "Game")
                .setHeader("gameId", gameId.toString())
                .setHeader("occurredAt", Instant.now().toString())
                .setHeader("version", "1")
                .setHeader("eventType", eventType)
                .build();
        kafkaTemplate.send(message);
    }

    private List<TimelineEventsTestCollector.CollectedMessage> messagesFor(UUID gameId) {
        return collector.received.stream()
                .filter(m -> gameId.toString().equals(m.payload().get("gameId")))
                .toList();
    }

    private static List<String> eventTypesOf(List<TimelineEventsTestCollector.CollectedMessage> messages) {
        return messages.stream()
                .map(TimelineEventsTestCollector.CollectedMessage::eventType)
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
