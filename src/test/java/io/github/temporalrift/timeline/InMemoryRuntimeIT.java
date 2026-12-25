package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.domain.port.out.ExecutionProbe;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;
import io.github.temporalrift.timeline.domain.port.out.SourceWatermarks;

/** A game played through the in-memory boundary: records in through the delivery bean, published facts out the sink. */
class InMemoryRuntimeIT {

    private static final String LIFECYCLE_GROUP = "timeline-service.futureevent.game-events";
    private static final String REQUEST_GROUP = "timeline-service.futureevent.round-resolution";
    private static final String FACTION_GROUP = "timeline-service.membership.faction-assigned";
    private static final JsonMapper JSON =
            JsonMapper.builder().findAndAddModules().build();

    private final List<Map<String, Object>> published = new CopyOnWriteArrayList<>();

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void redriveRestoresLaunchThenOpeningThenTheMissingHalfOfTheRound(boolean closeFirst) {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var game = UUID.randomUUID();
            var seats = List.of(UUID.randomUUID(), UUID.randomUUID());
            var event = UUID.randomUUID();
            var draw = GameEventRecords.threeOutcomeEventDrawn(
                    game,
                    UUID.randomUUID(),
                    1,
                    event,
                    UUID.randomUUID(),
                    50,
                    UUID.randomUUID(),
                    30,
                    UUID.randomUUID(),
                    20);
            var delivery = host.delivery();
            var index = host.bean(FutureEventEraIndexPort.class);
            assertThatThrownBy(() -> delivery.accept(draw))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Missing game rules");
            assertThat(index.opening(game, 1)).isEmpty();
            assertThat(index.findByGameIdAndEraNumber(game, 1)).isEmpty();
            assertThat(published).isEmpty();

            var handoffs = host.bean(RoundHandoffPort.class);
            var key = new Coordinate(game, 1, 1);
            var close = GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 1);
            var passes =
                    seats.stream().map(player -> Map.of("playerId", player)).toList();
            var plan = request(game, 1, passes, List.of());
            var parked = closeFirst ? plan : close;
            delivery.accept(closeFirst ? close : plan);
            var waiting = handoffs.lock(key);
            assertThat(waiting.closed()).isEqualTo(closeFirst);
            assertThat(waiting.input() != null).isEqualTo(!closeFirst);
            assertThatThrownBy(() -> delivery.accept(parked))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Missing game rules");
            assertThat(handoffs.lock(key)).isEqualTo(waiting);

            delivery.accept(GameEventRecords.gameStarted(game, seats));
            delivery.accept(GameEventRecords.eraStarted(game, UUID.randomUUID(), 1, seats));
            assertThatThrownBy(() -> delivery.accept(parked))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Missing objective opening");
            delivery.accept(draw);
            delivery.accept(draw);
            assertThat(index.opening(game, 1).orElseThrow().events())
                    .singleElement()
                    .satisfies(card -> assertThat(card.eventId()).isEqualTo(event));
            assertThat(handoffs.lock(key)).isEqualTo(waiting);
            delivery.accept(parked);
            delivery.accept(parked);
            assertThat(handoffs.lock(key).settled()).isTrue();
            await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(eventTypes(game))
                            .containsExactly("EraOpeningPublished", "RoundResolutionSettled"));
        }
    }

    @Test
    void retirementSurvivesLateRequests() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var handoffs = host.bean(RoundHandoffPort.class);
            var game = UUID.randomUUID();
            handoffs.retireThrough(game, 2);
            handoffs.retireThrough(game, 1);
            assertThat(handoffs.lock(new Coordinate(game, 2, 1))).isEqualTo(Handoff.RETIRED);
            assertThat(handoffs.lock(new Coordinate(game, 3, 1))).isEqualTo(Handoff.EMPTY);
            assertThat(handoffs.lock(new Coordinate(game, 1, 1))).isEqualTo(Handoff.RETIRED);
            handoffs.retireThrough(game, Integer.MAX_VALUE);
            assertThat(handoffs.lock(new Coordinate(game, 3, 1))).isEqualTo(Handoff.RETIRED);
            assertThat(handoffs.lock(new Coordinate(UUID.randomUUID(), 1, 1))).isEqualTo(Handoff.EMPTY);
        }
    }

    @Test
    @DisplayName("an era resolved under in-memory reaches the sink on timeline.events in outbox order")
    void resolvedEra_isRelayedToTheSink() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var gameId = UUID.randomUUID();
            deliverEra(host, gameId);

            await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(eventTypes(gameId))
                            .contains("ProbabilityStateCalculated", "OutcomeApplied", "EraResolutionCompleted"));

            var types = eventTypes(gameId);
            assertThat(types.indexOf("ProbabilityStateCalculated")).isLessThan(types.indexOf("OutcomeApplied"));
            assertThat(types.indexOf("OutcomeApplied")).isLessThan(types.indexOf("EraResolutionCompleted"));
            var first = published.getFirst();
            assertThat(first).containsEntry("topic", "timeline.events").containsEntry("key", gameId.toString());
            assertThat(headers(first))
                    .containsKeys("eventType", "eventId", "aggregateId", "aggregateType", "gameId", "occurredAt")
                    .containsEntry("gameId", gameId.toString())
                    .doesNotContainKeys("id", "timestamp");
            assertThat(JSON.readValue((byte[]) first.get("payload"), Map.class))
                    .containsEntry("gameId", gameId.toString());
        }
    }

    @Test
    @DisplayName("a record delivered twice runs its handler once")
    void duplicateDelivery_runsTheHandlerOnce() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var gameId = UUID.randomUUID();
            deliverEra(host, gameId);
            await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(eventTypes(gameId)).contains("EraResolutionCompleted"));
            var before = published.size();

            // Same eventId as the original ResolutionStarted: the idempotency claim must turn it away.
            host.delivery().accept(GameEventRecords.resolutionStarted(gameId, resolutionEventId(gameId), 1));

            await().pollDelay(Duration.ofMillis(500))
                    .atMost(Duration.ofSeconds(5))
                    .untilAsserted(() -> assertThat(published).hasSize(before));
        }
    }

    @Test
    @DisplayName("watermarks report each group one record further per handled record, and unknown topics are ignored")
    void watermarks_followDelivery() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var watermarks = host.bean(SourceWatermarks.class);
            assertThat(watermarks.current())
                    .extracting(w -> w.groupId() + "|" + w.nextOffset())
                    .containsExactly(LIFECYCLE_GROUP + "|0", REQUEST_GROUP + "|0", FACTION_GROUP + "|0");

            var gameId = UUID.randomUUID();
            host.delivery()
                    .accept(GameEventRecords.eraStarted(gameId, UUID.randomUUID(), 1, List.of(UUID.randomUUID())));
            host.delivery()
                    .accept(Map.of("topic", "other.events", "key", "k", "headers", Map.of(), "payload", new byte[0]));

            assertThat(watermarks.current())
                    .extracting(w -> w.groupId() + "|" + w.nextOffset())
                    .containsExactly(LIFECYCLE_GROUP + "|1", REQUEST_GROUP + "|0", FACTION_GROUP + "|1");
        }
    }

    @Test
    @DisplayName("two instances in one JVM share no state and no sink")
    void twoInstances_areIsolated() {
        var otherPublished = new CopyOnWriteArrayList<Map<String, Object>>();
        try (var first = InMemoryTimelineHost.start(published::add).configureExecution();
                var second = InMemoryTimelineHost.start(otherPublished::add).configureExecution()) {
            var gameId = UUID.randomUUID();
            deliverEra(first, gameId);
            await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(eventTypes(gameId)).contains("EraResolutionCompleted"));

            assertThat(otherPublished).isEmpty();
            assertThat(second.bean(SourceWatermarks.class).current())
                    .isNotEmpty()
                    .allSatisfy(w -> assertThat(w.nextOffset()).isZero());
            assertThat(first.bean(SourceWatermarks.class).current())
                    .anySatisfy(w -> assertThat(w.nextOffset()).isPositive());
        }
    }

    private void deliverEra(InMemoryTimelineHost host, UUID gameId) {
        var delivery = host.delivery();
        var player = UUID.randomUUID();
        delivery.accept(GameEventRecords.gameStarted(gameId, List.of(player)));
        delivery.accept(GameEventRecords.eraStarted(gameId, UUID.randomUUID(), 1, List.of(player)));
        delivery.accept(GameEventRecords.twoOutcomeEventDrawn(
                gameId, UUID.randomUUID(), 1, UUID.randomUUID(), UUID.randomUUID(), 70, UUID.randomUUID(), 30));
        for (int round = 1; round <= 3; round++) {
            delivery.accept(request(gameId, player, round));
        }
        delivery.accept(GameEventRecords.resolutionStarted(gameId, resolutionEventId(gameId), 1));
        delivery.accept(GameEventRecords.actionRoundClosed(gameId, UUID.randomUUID(), 1, 3));
        delivery.accept(GameEventRecords.actionRoundClosed(gameId, UUID.randomUUID(), 1, 2));
        var probe = host.bean(ExecutionProbe.class);
        await().atMost(Duration.ofSeconds(30)).until(() -> probe.pendingPublications() == 0);
        assertThat(eventTypes(gameId)).doesNotContain("OutcomeApplied", "EraResolutionCompleted");
        delivery.accept(GameEventRecords.actionRoundClosed(gameId, UUID.randomUUID(), 1, 1));
    }

    @Test
    void frozenDeclarationAndAllyTransferRespectTheMask() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var game = UUID.randomUUID();
            var actor = UUID.randomUUID();
            var ally = UUID.randomUUID();
            var eventId = UUID.randomUUID();
            var y = UUID.randomUUID();
            var delivery = host.delivery();
            var nullifier = UUID.randomUUID();
            var seats = List.of(actor, ally, nullifier);
            delivery.accept(GameEventRecords.gameStarted(game, seats));
            delivery.accept(GameEventRecords.eraStarted(game, UUID.randomUUID(), 1, seats));
            delivery.accept(GameEventRecords.threeOutcomeEventDrawn(
                    game, UUID.randomUUID(), 1, eventId, y, 40, UUID.randomUUID(), 30, UUID.randomUUID(), 30));
            var declaration = Map.of("mode", "RALLY", "targetEventId", eventId, "targetOutcomeId", y);
            var plans = List.of(
                    Map.of("playerId", actor, "card", push(eventId, y), "declaration", declaration),
                    Map.of("playerId", ally, "card", push(eventId, y)),
                    nullify(nullifier, actor, "CARD"));
            var mask = List.of(Map.of("playerId", actor, "slot", "CARD"));
            var request = request(game, 1, plans, mask);
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 1));
            delivery.accept(request);
            assertThat(host.bean(FutureEventRepository.class)
                            .findById(eventId)
                            .outcomes()
                            .getFirst()
                            .probability())
                    .isEqualTo(55);
        }
    }

    private static Map<String, Object> nullify(UUID player, UUID target, String slot) {
        return Map.of(
                "playerId",
                player,
                "card",
                Map.of(
                        "cardInstanceId",
                        UUID.randomUUID(),
                        "cardType",
                        "NULLIFY",
                        "grade",
                        "I",
                        "nullifyTargets",
                        List.of(Map.of("playerId", target, "slot", slot))));
    }

    private static Map<String, Object> push(UUID eventId, UUID y) {
        return Map.of(
                "cardInstanceId",
                UUID.randomUUID(),
                "cardType",
                "PUSH",
                "grade",
                "I",
                "targetEventId",
                eventId,
                "targetOutcomeId",
                y);
    }

    @Test
    void frozenMaskLeavesThePushLiveAndReplayCannotMoveItTwice() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var game = UUID.randomUUID();
            var actor = UUID.randomUUID();
            var eventId = UUID.randomUUID();
            var y = UUID.randomUUID();
            var delivery = host.delivery();
            var nullifier = UUID.randomUUID();
            var seats = List.of(actor, nullifier);
            delivery.accept(GameEventRecords.gameStarted(game, seats));
            delivery.accept(GameEventRecords.eraStarted(game, UUID.randomUUID(), 1, seats));
            delivery.accept(GameEventRecords.threeOutcomeEventDrawn(
                    game, UUID.randomUUID(), 1, eventId, y, 40, UUID.randomUUID(), 30, UUID.randomUUID(), 30));
            var card = push(eventId, y);
            var special = Map.of("specialAction", "REWEAVE", "targetEventId", eventId, "targetOutcomeId", y);
            var plan = Map.of("playerId", actor, "card", card, "special", special);
            var mask = List.of(Map.of("playerId", actor, "slot", "SPECIAL"));
            var plans = List.of(plan, nullify(nullifier, actor, "SPECIAL"));
            var request = request(game, 1, plans, mask);
            var events = host.bean(FutureEventRepository.class);
            delivery.accept(request);
            assertThat(events.findById(eventId).outcomes().getFirst().probability())
                    .isEqualTo(40);
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 1));
            delivery.accept(request);
            delivery.accept(request(game, 1, plans, mask));
            assertThat(events.findById(eventId).outcomes().getFirst().probability())
                    .isEqualTo(50);
            await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(eventTypes(game))
                            .containsOnlyOnce("EraOpeningPublished", "RoundResolutionSettled"));
        }
    }

    @Test
    void objectiveWritingSurvivesReorderedRoundsAndRestoresHighBeforeDraw() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var game = UUID.randomUUID();
            var actor = UUID.randomUUID();
            var event = UUID.randomUUID();
            var x = UUID.randomUUID();
            var delivery = host.delivery();
            delivery.accept(GameEventRecords.gameStarted(game, List.of(actor)));
            delivery.accept(GameEventRecords.eraStarted(game, UUID.randomUUID(), 1, List.of(actor)));
            delivery.accept(GameEventRecords.threeOutcomeEventDrawn(
                    game, UUID.randomUUID(), 1, event, x, 65, UUID.randomUUID(), 20, UUID.randomUUID(), 15));
            var index = host.bean(FutureEventEraIndexPort.class);
            var opening = index.opening(game, 1).orElseThrow();
            var write = Map.of(
                    "specialAction",
                    "FORESIGHT",
                    "foresightMode",
                    "WRITE_AND_PREVIEW",
                    "targetEventId",
                    event,
                    "targetOutcomeId",
                    x);
            var defend = Map.of("specialAction", "FULFILLMENT", "targetEventId", event);
            var suppress = Map.of(
                    "cardType",
                    "SUPPRESS",
                    "grade",
                    "I",
                    "cardInstanceId",
                    UUID.randomUUID(),
                    "targetEventId",
                    event,
                    "targetOutcomeId",
                    x);
            delivery.accept(request(game, 2, List.of(Map.of("playerId", actor, "special", defend)), List.of()));
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 2));
            delivery.accept(request(game, 1, List.of(Map.of("playerId", actor, "special", write)), List.of()));
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 1));
            assertThat(index.writing(game, 1).orElseThrow().highMinimum()).isEqualTo(61);
            delivery.accept(request(game, 3, List.of(Map.of("playerId", actor, "card", suppress)), List.of()));
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 3));
            assertThat(index.writing(game, 1).orElseThrow().highMinimum()).isNull();
            var board = host.bean(FutureEventRepository.class).findById(event);
            assertThat(board.outcomes().getFirst().probability()).isEqualTo(61);
            delivery.accept(GameEventRecords.resolutionStarted(game, UUID.randomUUID(), 1));
            delivery.accept(GameEventRecords.resolutionStarted(game, UUID.randomUUID(), 1));
            assertThat(index.settlement(game, 1).orElseThrow().terminalResolutions())
                    .hasSize(1);
            assertThat(index.opening(game, 1)).contains(opening);
            await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(eventTypes(game))
                            .containsOnlyOnce(
                                    "EraOpeningPublished", "ForesightWritingStateChanged", "EraResolutionCompleted"));
        }
    }

    @Test
    void frozenRoundWaitsForCloseAndAcknowledgesOnlyAfterBands() {
        try (var host = InMemoryTimelineHost.start(published::add).configureExecution()) {
            var game = UUID.randomUUID();
            var actor = UUID.randomUUID();
            var delivery = host.delivery();
            delivery.accept(GameEventRecords.gameStarted(game, List.of(actor)));
            delivery.accept(GameEventRecords.eraStarted(game, UUID.randomUUID(), 1, List.of(actor)));
            delivery.accept(GameEventRecords.threeOutcomeEventDrawn(
                    game,
                    UUID.randomUUID(),
                    1,
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    40,
                    UUID.randomUUID(),
                    30,
                    UUID.randomUUID(),
                    30));
            var close = GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 1);
            delivery.accept(close);
            delivery.accept(close);
            assertThat(host.bean(RoundHandoffPort.class)
                            .lock(new Coordinate(game, 1, 1))
                            .settled())
                    .isFalse();
            var first = request(game, actor, 1);
            delivery.accept(first);
            delivery.accept(first);
            delivery.accept(request(game, actor, 1));
            delivery.accept(request(game, actor, 2));
            delivery.accept(request(game, actor, 2));
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 2));
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 2));
            delivery.accept(request(game, actor, 2));
            delivery.accept(request(game, actor, 3));
            delivery.accept(GameEventRecords.actionRoundClosed(game, UUID.randomUUID(), 1, 3));
            var settled = "RoundResolutionSettled";
            await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(eventTypes(game))
                            .containsSubsequence(
                                    "EraOpeningPublished", settled, "AdjustedBandsPublished", settled, settled));
            var acknowledgements = published.stream()
                    .filter(event -> settled.equals(headers(event).get("eventType")))
                    .map(event -> JSON.readValue((byte[]) event.get("payload"), Map.class))
                    .toList();
            for (int round = 1; round <= 3; round++) {
                assertThat(acknowledgements.get(round - 1))
                        .isEqualTo(Map.of(
                                "gameId",
                                game.toString(),
                                "eraNumber",
                                1,
                                "roundNumber",
                                round,
                                "actionMode",
                                "TWO_SLOT"));
            }
        }
    }

    private static Map<String, Object> request(UUID game, UUID actor, int round) {
        return request(game, round, List.of(Map.of("playerId", actor)), List.of());
    }

    private static Map<String, Object> request(UUID game, int round, List<?> plans, List<?> mask) {
        return GameEventRecords.frozenRound(game, 1, round, plans, mask);
    }

    private static UUID resolutionEventId(UUID gameId) {
        return new UUID(gameId.getMostSignificantBits(), 1);
    }

    private List<String> eventTypes(UUID gameId) {
        return published.stream()
                .filter(event -> gameId.toString().equals(event.get("key")))
                .map(event -> headers(event).get("eventType"))
                .toList();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> headers(Map<String, Object> event) {
        return (Map<String, String>) event.get("headers");
    }
}
