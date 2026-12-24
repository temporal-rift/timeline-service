package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;

/**
 * End-to-end proof of the MVP2 walking skeleton: publishes real-shaped {@code EraStarted} /
 * {@code EventsDrawn} / {@code ResolutionStarted} messages (not the
 * hand-rolled body-envelope shape used elsewhere for {@code timeline.events} placeholders) onto
 * {@code game.events}, and asserts {@code OutcomeApplied} — preceded by {@code ProbabilityStateCalculated}
 * — lands on {@code timeline.events}. Also confirms the {@code eventType}
 * header round-trips end-to-end.
 */
@TimelineServiceIntegrationTest
class ResolutionWalkingSkeletonIT {

    private static final String GAME_EVENTS_TOPIC = "game.events";
    private static final String PROBABILITY_STATE_CALCULATED = "ProbabilityStateCalculated";
    private static final String OUTCOME_APPLIED = "OutcomeApplied";
    private static final String ERA_RESOLUTION_COMPLETED = "EraResolutionCompleted";

    @Autowired
    KafkaTemplate<Object, Object> kafkaTemplate;

    @Autowired
    TimelineEventsTestCollector collector;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    RoundHandoffPort handoffs;

    @BeforeEach
    void clearCollector() {
        // The Spring context (and this singleton collector bean) is shared across test methods —
        // without clearing, a message from one test can be mistaken for another's.
        collector.received.clear();
    }

    @Test
    void eraStartedEventsDrawnResolutionStarted_producesOutcomeAppliedAfterProbabilityStateCalculated() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var futureEventId = UUID.randomUUID();
        var winnerOutcomeId = UUID.randomUUID();
        var loserOutcomeId = UUID.randomUUID();

        publishEraStarted(gameId, eraNumber);
        publishEventsDrawn(gameId, eraNumber, futureEventId, winnerOutcomeId, 70, loserOutcomeId, 30);
        publishRounds(gameId, eraNumber, List.of());
        publishResolutionStarted(gameId, eraNumber, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(eventTypesOf(messagesFor(gameId)))
                        .contains(PROBABILITY_STATE_CALCULATED, OUTCOME_APPLIED, ERA_RESOLUTION_COMPLETED));

        var messages = messagesFor(gameId);
        var probabilityIndex = indexOfEventType(messages, PROBABILITY_STATE_CALCULATED);
        var outcomeIndex = indexOfEventType(messages, OUTCOME_APPLIED);
        var eraResolutionCompletedIndex = indexOfEventType(messages, ERA_RESOLUTION_COMPLETED);
        assertThat(probabilityIndex).isLessThan(outcomeIndex);
        assertThat(outcomeIndex).isLessThan(eraResolutionCompletedIndex);

        var outcomePayload = messages.get(outcomeIndex).payload();
        // The winner is now drawn, not deterministically the
        // higher-probability outcome — assert it's a valid outcome for this event, and that the same fact
        // flows through to EraResolutionCompleted's terminal resolution below, rather than hard-coding which
        // of the two actually won.
        assertThat(outcomePayload).containsEntry("eventId", futureEventId.toString());
        var winningOutcomeId = (String) outcomePayload.get("winningOutcomeId");
        assertThat(winningOutcomeId).isIn(winnerOutcomeId.toString(), loserOutcomeId.toString());

        var eraResolutionCompletedPayload =
                messages.get(eraResolutionCompletedIndex).payload();
        assertThat((List<?>) eraResolutionCompletedPayload.get("terminalResolutions"))
                .singleElement()
                .satisfies(entry -> {
                    @SuppressWarnings("unchecked")
                    var terminalResolution = (Map<String, Object>) entry;
                    assertThat(terminalResolution)
                            .containsEntry("eventId", futureEventId.toString())
                            .containsEntry("revealIndex", 0)
                            .containsEntry("terminalState", "OUTCOME_APPLIED")
                            .containsEntry("winningOutcomeId", winningOutcomeId);
                });
    }

    @Test
    void redeliveredResolutionStarted_doesNotDoubleResolveOrDuplicateEraResolutionCompleted() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var futureEventId = UUID.randomUUID();
        var winnerOutcomeId = UUID.randomUUID();
        var loserOutcomeId = UUID.randomUUID();
        var resolutionEventId = UUID.randomUUID();

        publishEraStarted(gameId, eraNumber);
        publishEventsDrawn(gameId, eraNumber, futureEventId, winnerOutcomeId, 60, loserOutcomeId, 40);
        awaitFutureEventIndexed(gameId, eraNumber);
        publishRounds(gameId, eraNumber, List.of());
        publishResolutionStarted(gameId, eraNumber, resolutionEventId);

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(eventTypesOf(messagesFor(gameId)))
                        .contains(OUTCOME_APPLIED, ERA_RESOLUTION_COMPLETED));
        var countAfterFirstDelivery = messagesFor(gameId).size();

        // Same envelope eventId — must be claimed-and-skipped, not re-resolved.
        publishResolutionStarted(gameId, eraNumber, resolutionEventId);

        await().pollDelay(Duration.ofSeconds(5))
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(messagesFor(gameId)).hasSize(countAfterFirstDelivery));
        assertThat(eventTypesOf(messagesFor(gameId)))
                .filteredOn(ERA_RESOLUTION_COMPLETED::equals)
                .hasSize(1);
    }

    @Test
    void pushCardPlayedBeforeResolution_flipsTheWinningOutcome() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var futureEventId = UUID.randomUUID();
        var initialWinnerOutcomeId = UUID.randomUUID();
        var pushedOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();

        publishEraStarted(gameId, eraNumber);
        publishEventsDrawnThreeOutcomes(
                gameId, eraNumber, futureEventId, initialWinnerOutcomeId, 50, pushedOutcomeId, 35, thirdOutcomeId, 15);
        awaitFutureEventIndexed(gameId, eraNumber);

        // Configured push-shift is +20 (application.yml game.rules.probability.push-shift): 35 + 20 = 55,
        // enough to overtake the initial 50-probability winner.
        publishRounds(
                gameId,
                eraNumber,
                List.of(cardPlan(UUID.randomUUID(), futureEventId, "PUSH", "II", pushedOutcomeId, null)));
        publishResolutionStarted(gameId, eraNumber, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(
                        () -> assertThat(eventTypesOf(messagesFor(gameId))).contains(OUTCOME_APPLIED));

        var messages = messagesFor(gameId);
        var outcomeIndex = indexOfEventType(messages, OUTCOME_APPLIED);
        var outcomePayload = messages.get(outcomeIndex).payload();
        // The winner is now drawn, not deterministically whichever
        // outcome leads — the PUSH mechanic itself is proven by the resulting probabilities: pushedOutcomeId
        // overtakes at 55 (35 + 20), with the -20 redistributed proportionally across the other two.
        assertThat(probabilityOf(outcomePayload, pushedOutcomeId)).isEqualTo(55);
        assertThat(probabilityOf(outcomePayload, initialWinnerOutcomeId)).isEqualTo(35);
        assertThat(probabilityOf(outcomePayload, thirdOutcomeId)).isEqualTo(10);
    }

    @Test
    void gradeIIIPushCardPlayed_appliesLargerMagnitudeThanGradeIIWouldAllow() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var futureEventId = UUID.randomUUID();
        var initialWinnerOutcomeId = UUID.randomUUID();
        var pushedOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();

        publishEraStarted(gameId, eraNumber);
        // Grade II's configured push-shift (+20) would only reach 55, not enough to overtake the 60-probability
        // winner — only grade III's configured +30 (35 + 30 = 65) flips it. Proves the grade on the wire
        // event, not a flat baseline, determines the applied magnitude.
        publishEventsDrawnThreeOutcomes(
                gameId, eraNumber, futureEventId, initialWinnerOutcomeId, 60, pushedOutcomeId, 35, thirdOutcomeId, 5);
        awaitFutureEventIndexed(gameId, eraNumber);

        publishRounds(
                gameId,
                eraNumber,
                List.of(cardPlan(UUID.randomUUID(), futureEventId, "PUSH", "III", pushedOutcomeId, null)));
        publishResolutionStarted(gameId, eraNumber, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(
                        () -> assertThat(eventTypesOf(messagesFor(gameId))).contains(OUTCOME_APPLIED));

        var messages = messagesFor(gameId);
        var outcomeIndex = indexOfEventType(messages, OUTCOME_APPLIED);
        var outcomePayload = messages.get(outcomeIndex).payload();
        // The winner is now drawn — grade III's larger magnitude is
        // proven by the resulting probabilities: pushedOutcomeId overtakes at 65 (35 + 30), with the -30
        // redistributed proportionally across the other two.
        assertThat(probabilityOf(outcomePayload, pushedOutcomeId)).isEqualTo(65);
        assertThat(probabilityOf(outcomePayload, initialWinnerOutcomeId)).isEqualTo(32);
        assertThat(probabilityOf(outcomePayload, thirdOutcomeId)).isEqualTo(3);
    }

    @Test
    void amplifyThenSuppress_doublesTheConfiguredSuppressMagnitudeAndFlipsTheWinner() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var futureEventId = UUID.randomUUID();
        var initialWinnerOutcomeId = UUID.randomUUID();
        var risingOutcomeId = UUID.randomUUID();
        var thirdOutcomeId = UUID.randomUUID();

        publishEraStarted(gameId, eraNumber);
        // configured suppress-shift is -20 (application.yml game.rules.probability). A single SUPPRESS on
        // the 70-probability outcome only drops it to 50 (still the winner); AMPLIFY doubling it to -40
        // drops it to 30, below the 47 the second outcome is redistributed up to.
        publishEventsDrawnThreeOutcomes(
                gameId, eraNumber, futureEventId, initialWinnerOutcomeId, 70, risingOutcomeId, 20, thirdOutcomeId, 10);
        awaitFutureEventIndexed(gameId, eraNumber);

        var suppressingPlayerId = UUID.randomUUID();
        publishRounds(
                gameId,
                eraNumber,
                List.of(
                        cardPlan(UUID.randomUUID(), futureEventId, "AMPLIFY", "II", null, suppressingPlayerId),
                        cardPlan(suppressingPlayerId, futureEventId, "SUPPRESS", "II", initialWinnerOutcomeId, null)));
        publishResolutionStarted(gameId, eraNumber, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(
                        () -> assertThat(eventTypesOf(messagesFor(gameId))).contains(OUTCOME_APPLIED));

        var messages = messagesFor(gameId);
        var outcomeIndex = indexOfEventType(messages, OUTCOME_APPLIED);
        var outcomePayload = messages.get(outcomeIndex).payload();
        // The winner is now drawn — AMPLIFY doubling SUPPRESS's
        // magnitude is proven by the resulting probabilities: initialWinnerOutcomeId drops to 30 (70 - 40),
        // below the 47 risingOutcomeId is redistributed up to.
        assertThat(probabilityOf(outcomePayload, initialWinnerOutcomeId)).isEqualTo(30);
        assertThat(probabilityOf(outcomePayload, risingOutcomeId)).isEqualTo(47);
        assertThat(probabilityOf(outcomePayload, thirdOutcomeId)).isEqualTo(23);
    }

    @Test
    void stallCard_excludesItsEventFromOutcomeAppliedAndCarriesItIntoTheNextEra() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var stalledEventId = UUID.randomUUID();
        var resolvedEventId = UUID.randomUUID();
        var winnerOutcomeId = UUID.randomUUID();
        var loserOutcomeId = UUID.randomUUID();

        publishEraStarted(gameId, eraNumber);
        publishEventsDrawn(gameId, eraNumber, stalledEventId, UUID.randomUUID(), 60, UUID.randomUUID(), 40);
        publishEventsDrawn(gameId, eraNumber, resolvedEventId, winnerOutcomeId, 70, loserOutcomeId, 30);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT COUNT(*) FROM future_event_era_index WHERE game_id = ? AND era_number = ?",
                                Integer.class,
                                gameId,
                                eraNumber))
                        .isEqualTo(2));

        publishRounds(
                gameId, eraNumber, List.of(cardPlan(UUID.randomUUID(), stalledEventId, "STALL", "II", null, null)));
        publishResolutionStarted(gameId, eraNumber, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(
                        () -> assertThat(eventTypesOf(messagesFor(gameId))).contains(ERA_RESOLUTION_COMPLETED));

        var messages = messagesFor(gameId);
        var outcomeAppliedEventIds = messages.stream()
                .filter(m -> OUTCOME_APPLIED.equals(m.eventType()))
                .map(m -> (Object) m.payload().get("eventId"))
                .toList();
        assertThat(outcomeAppliedEventIds)
                .contains(resolvedEventId.toString())
                .doesNotContain(stalledEventId.toString());

        var eraResolutionCompletedPayload = messages.stream()
                .filter(m -> ERA_RESOLUTION_COMPLETED.equals(m.eventType()))
                .findFirst()
                .orElseThrow()
                .payload();
        var terminalResolutions = (List<?>) eraResolutionCompletedPayload.get("terminalResolutions");
        var stalledEntry = terminalResolutionFor(terminalResolutions, stalledEventId);
        assertThat(stalledEntry).containsEntry("terminalState", "STALLED").doesNotContainKey("winningOutcomeId");
        var resolvedEntry = terminalResolutionFor(terminalResolutions, resolvedEventId);
        // The winner is now drawn, not deterministic — this test's
        // focus is the stalled event's exclusion, so just confirm the resolved event got a valid winner.
        assertThat(resolvedEntry).containsEntry("terminalState", "OUTCOME_APPLIED");
        assertThat((String) resolvedEntry.get("winningOutcomeId"))
                .isIn(winnerOutcomeId.toString(), loserOutcomeId.toString());

        assertThat(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM future_event_era_index WHERE event_id = ? AND era_number = ?",
                        Integer.class,
                        stalledEventId,
                        eraNumber + 1))
                .isEqualTo(1);

        // The one-era delay is spent: resolving era 2 directly (its era-index entry already exists from the
        // carry-over above) must produce a normal OUTCOME_APPLIED, proving the event doesn't stay stalled
        // forever.
        publishRounds(gameId, eraNumber + 1, List.of());
        publishResolutionStarted(gameId, eraNumber + 1, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            // Era 1's EraResolutionCompleted also carries an entry for this eventId (STALLED) — find the
            // one where it resolved (OUTCOME_APPLIED) specifically, not just any entry mentioning it.
            var resolvedInNextEra = messagesFor(gameId).stream()
                    .filter(m -> ERA_RESOLUTION_COMPLETED.equals(m.eventType()))
                    .map(m -> (List<?>) m.payload().get("terminalResolutions"))
                    .anyMatch(resolutions -> resolutions.stream().anyMatch(entry -> {
                        var terminalResolution = (Map<?, ?>) entry;
                        return stalledEventId.toString().equals(terminalResolution.get("eventId"))
                                && "OUTCOME_APPLIED".equals(terminalResolution.get("terminalState"));
                    }));
            assertThat(resolvedInNextEra).isTrue();
        });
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

    private void publishEventsDrawn(
            UUID gameId,
            int eraNumber,
            UUID futureEventId,
            UUID winnerOutcomeId,
            int winnerProbability,
            UUID loserOutcomeId,
            int loserProbability) {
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
                                        Map.of(
                                                "outcomeId",
                                                winnerOutcomeId,
                                                "description",
                                                "winner",
                                                "initialProbability",
                                                winnerProbability),
                                        Map.of(
                                                "outcomeId",
                                                loserOutcomeId,
                                                "description",
                                                "loser",
                                                "initialProbability",
                                                loserProbability))))));
    }

    private void publishEventsDrawnThreeOutcomes(
            UUID gameId,
            int eraNumber,
            UUID futureEventId,
            UUID outcomeId1,
            int probability1,
            UUID outcomeId2,
            int probability2,
            UUID outcomeId3,
            int probability3) {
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
                                "theme",
                                "POLITICS",
                                "successorThemes",
                                List.of("SURVIVAL", "CONFLICT"),
                                "title",
                                "Test Future Event",
                                "carryOverState",
                                "FRESH",
                                "outcomes",
                                List.of(
                                        Map.of(
                                                "outcomeId",
                                                outcomeId1,
                                                "description",
                                                "first",
                                                "initialProbability",
                                                probability1),
                                        Map.of(
                                                "outcomeId",
                                                outcomeId2,
                                                "description",
                                                "second",
                                                "initialProbability",
                                                probability2),
                                        Map.of(
                                                "outcomeId",
                                                outcomeId3,
                                                "description",
                                                "third",
                                                "initialProbability",
                                                probability3))))));
    }

    private static Map<String, Object> cardPlan(
            UUID actor, UUID event, String kind, String grade, UUID outcome, UUID player) {
        var card = new HashMap<String, Object>();
        card.put("cardInstanceId", UUID.randomUUID());
        card.put("cardType", kind);
        card.put("grade", grade);
        card.put("targetEventId", event);
        if (outcome != null) {
            card.put("targetOutcomeId", outcome);
        }
        if (player != null) {
            card.put("targetPlayerId", player);
        }
        return Map.of("playerId", actor, "card", card);
    }

    private void publishRounds(UUID game, int era, List<Map<String, Object>> firstRound) {
        publish(game, "RoundActionModeSelected", Map.of("gameId", game, "actionMode", "TWO_SLOT"));
        var passes = firstRound.isEmpty()
                ? List.of(Map.of("playerId", UUID.randomUUID()))
                : firstRound.stream()
                        .map(plan -> Map.of("playerId", plan.get("playerId")))
                        .toList();
        for (int round = 1; round <= 3; round++) {
            publish(
                    game,
                    "RoundResolutionRequested",
                    Map.of(
                            "gameId",
                            game,
                            "eraNumber",
                            era,
                            "roundNumber",
                            round,
                            "actionMode",
                            "TWO_SLOT",
                            "plans",
                            round == 1 && !firstRound.isEmpty() ? firstRound : passes,
                            "cancelledSlots",
                            List.of()));
            publishActionRoundClosed(game, era, round);
        }
    }

    @Test
    void objectiveOpeningPrecedesFrozenSettlementAndSurvivesFreshEnvelopeReplay() {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var player = UUID.randomUUID();
        var eraser = UUID.randomUUID();
        var x = UUID.randomUUID();
        var y = UUID.randomUUID();
        var z = UUID.randomUUID();
        publish(
                game,
                "GameStarted",
                Map.of(
                        "gameId",
                        game,
                        "lobbyId",
                        UUID.randomUUID(),
                        "players",
                        List.of(
                                Map.of("playerId", player, "playerName", "actor"),
                                Map.of("playerId", eraser, "playerName", "eraser")),
                        "totalFactions",
                        2,
                        "deckSize",
                        30,
                        "objectiveMarkRules",
                        Map.of("maxEras", 5, "maxMarksPerEra", 1)));
        publish(game, "RoundActionModeSelected", Map.of("gameId", game, "actionMode", "TWO_SLOT"));
        publishEraStarted(game, 1);
        publishEventsDrawnThreeOutcomes(game, 1, event, x, 50, y, 30, z, 20);
        publishEventsDrawnThreeOutcomes(game, 1, event, x, 20, y, 50, z, 30);
        for (int round = 1; round <= 3; round++) {
            var plan = switch (round) {
                case 1 ->
                    Map.of(
                            "playerId",
                            player,
                            "special",
                            Map.of("specialAction", "THREAD", "targetEventId", event, "targetOutcomeId", y));
                case 2 ->
                    Map.of(
                            "playerId",
                            eraser,
                            "special",
                            Map.of("specialAction", "ANNIHILATE", "targetEventId", event, "targetOutcomeId", x));
                default -> Map.of("playerId", player);
            };
            var input = Map.of(
                    "gameId",
                    game,
                    "eraNumber",
                    1,
                    "roundNumber",
                    round,
                    "actionMode",
                    "TWO_SLOT",
                    "plans",
                    round == 2 ? List.of(Map.of("playerId", player), plan) : List.of(plan, Map.of("playerId", eraser)),
                    "cancelledSlots",
                    List.of());
            publish(game, "RoundResolutionRequested", input);
            publishActionRoundClosed(game, 1, round);
            publish(game, "RoundResolutionRequested", input);
        }
        publishResolutionStarted(game, 1, UUID.randomUUID());
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(eventTypesOf(messagesFor(game)))
                        .containsSubsequence(
                                "EraOpeningPublished",
                                "RoundResolutionSettled",
                                "AnnihilationResolved",
                                "RoundResolutionSettled",
                                "RoundResolutionSettled",
                                OUTCOME_APPLIED,
                                ERA_RESOLUTION_COMPLETED)
                        .containsOnlyOnce(
                                "EraOpeningPublished",
                                "AnnihilationResolved",
                                OUTCOME_APPLIED,
                                ERA_RESOLUTION_COMPLETED));
        var messages = messagesFor(game);
        var snapshots = messages.stream()
                .filter(m -> m.eventType().equals("WeaverConnectionStatePublished"))
                .map(TimelineEventsTestCollector.CollectedMessage::payload)
                .toList();
        assertThat(snapshots).hasSize(2);
        assertThat(snapshots.getFirst()).containsKey("pendingLink");
        assertThat(snapshots.getLast())
                .doesNotContainKey("pendingLink")
                .containsEntry("successorThemes", List.of("SURVIVAL", "CONFLICT"));
        var confirmed = List.of(Map.of("eventId", event.toString(), "outcomeId", y.toString(), "eraNumber", 1));
        assertThat(snapshots.getLast())
                .containsEntry("activeLinks", confirmed)
                .containsEntry("confirmedHistory", confirmed);
        assertThat(messages.get(indexOfEventType(messages, ERA_RESOLUTION_COMPLETED))
                        .payload()
                        .get("objectiveEvaluations"))
                .asList()
                .containsExactlyInAnyOrder(
                        Map.of(
                                "eventId",
                                event.toString(),
                                "playerId",
                                player.toString(),
                                "targetOutcomeId",
                                y.toString(),
                                "qualified",
                                true,
                                "reason",
                                "QUALIFIED"),
                        Map.of(
                                "eventId",
                                event.toString(),
                                "playerId",
                                eraser.toString(),
                                "targetOutcomeId",
                                x.toString(),
                                "qualified",
                                true,
                                "reason",
                                "QUALIFIED"));
        assertThat(messages.get(indexOfEventType(messages, "AnnihilationResolved"))
                        .payload())
                .containsEntry("wasSoleLeading", true);
        assertThat(probabilityOf(
                        messages.get(indexOfEventType(messages, OUTCOME_APPLIED))
                                .payload(),
                        y))
                .isEqualTo(60);
    }

    private void openObjectiveGame(UUID game, UUID player, UUID event, UUID y) {
        publish(
                game,
                "GameStarted",
                Map.of(
                        "gameId",
                        game,
                        "lobbyId",
                        UUID.randomUUID(),
                        "players",
                        List.of(Map.of("playerId", player, "playerName", "actor")),
                        "totalFactions",
                        1,
                        "deckSize",
                        30,
                        "objectiveMarkRules",
                        Map.of("maxEras", 5, "maxMarksPerEra", 1)));
        publish(game, "RoundActionModeSelected", Map.of("gameId", game, "actionMode", "TWO_SLOT"));
        publishEraStarted(game, 1);
        publishEventsDrawnThreeOutcomes(game, 1, event, y, 40, UUID.randomUUID(), 30, UUID.randomUUID(), 30);
    }

    @Test
    void timeoutWaitsForFrozenDeclarationAndAcknowledgesOnlyOnce() {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var y = UUID.randomUUID();
        var player = UUID.randomUUID();
        openObjectiveGame(game, player, event, y);
        var key = new Coordinate(game, 1, 1);
        var timeout = Map.of(
                "gameId", game, "eraNumber", 1, "roundNumber", 1, "closedReason", "TIMER_EXPIRED", "totalActions", 1);
        publish(game, "ActionRoundClosed", timeout);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(handoffs.lock(key)).isEqualTo(RoundHandoffPort.Handoff.EMPTY.close()));
        assertThat(settlementCount(game)).isZero();

        var declaration = Map.of("mode", "MOMENTUM", "targetEventId", event, "targetOutcomeId", y);
        var plan = Map.of(
                "gameId",
                game,
                "eraNumber",
                1,
                "roundNumber",
                1,
                "actionMode",
                "TWO_SLOT",
                "plans",
                List.of(Map.of("playerId", player, "declaration", declaration)),
                "cancelledSlots",
                List.of());
        publish(game, "RoundResolutionRequested", plan);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(settlementCount(game)).isOne());
        var settled = handoffs.lock(key);
        assertThat(settled.settled()).isTrue();
        assertThat(settled.input().actions()).singleElement().satisfies(action -> {
            assertThat(action.specialAction()).isEqualTo("MOMENTUM");
            assertThat(action.playerId()).isEqualTo(player);
            assertThat(action.targetEventId()).isEqualTo(event);
            assertThat(action.targetOutcomeId()).isEqualTo(y);
        });

        var duplicateClose = UUID.randomUUID();
        var duplicatePlan = UUID.randomUUID();
        publish(game, "ActionRoundClosed", timeout, duplicateClose);
        publish(game, "RoundResolutionRequested", plan, duplicatePlan);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT count(DISTINCT event_id) FROM processed_events WHERE event_id IN (?, ?)",
                                Integer.class,
                                duplicateClose,
                                duplicatePlan))
                        .isEqualTo(2));
        assertThat(handoffs.lock(key)).isEqualTo(settled);
        assertThat(settlementCount(game)).isOne();
    }

    private int settlementCount(UUID game) {
        return jdbcTemplate.queryForObject(
                "SELECT count(*) FROM outbox_record WHERE record_key=?"
                        + " AND payload::jsonb->'headers'->>'eventType' = 'RoundResolutionSettled'",
                Integer.class,
                game.toString());
    }

    @Test
    void earlyResolutionWaitsForFinalRound() {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var y = UUID.randomUUID();
        var player = UUID.randomUUID();
        openObjectiveGame(game, player, event, y);
        for (int round = 1; round <= 2; round++) {
            publish(
                    game,
                    "RoundResolutionRequested",
                    Map.of(
                            "gameId",
                            game,
                            "eraNumber",
                            1,
                            "roundNumber",
                            round,
                            "actionMode",
                            "TWO_SLOT",
                            "plans",
                            List.of(Map.of("playerId", player)),
                            "cancelledSlots",
                            List.of()));
            publishActionRoundClosed(game, 1, round);
        }
        publishActionRoundClosed(game, 1, 3);
        var started = UUID.randomUUID();
        publishResolutionStarted(game, 1, started);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT count(*) FROM processed_events WHERE event_id = ?", Integer.class, started))
                        .isOne());
        assertThat(jdbcTemplate.queryForObject(
                        "SELECT count(*) FROM outbox_record "
                                + "WHERE record_key=? AND payload::jsonb->'headers'->>'eventType'="
                                + "'EraResolutionCompleted'",
                        Integer.class,
                        game.toString()))
                .isZero();
        var card = Map.of(
                "cardInstanceId",
                UUID.randomUUID(),
                "cardType",
                "PUSH",
                "grade",
                "I",
                "targetEventId",
                event,
                "targetOutcomeId",
                y);
        var plan = Map.of("playerId", player, "card", card);
        var frozen = Map.of(
                "gameId",
                game,
                "eraNumber",
                1,
                "roundNumber",
                3,
                "actionMode",
                "TWO_SLOT",
                "plans",
                List.of(plan),
                "cancelledSlots",
                List.of());
        publish(game, "RoundResolutionRequested", frozen);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(eventTypesOf(messagesFor(game)))
                        .containsSubsequence(
                                "RoundResolutionSettled",
                                PROBABILITY_STATE_CALCULATED,
                                OUTCOME_APPLIED,
                                ERA_RESOLUTION_COMPLETED));
        var duplicatePlan = UUID.randomUUID();
        var duplicateStart = UUID.randomUUID();
        publish(game, "RoundResolutionRequested", frozen, duplicatePlan);
        publishResolutionStarted(game, 1, started);
        publishResolutionStarted(game, 1, duplicateStart);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT count(DISTINCT event_id) FROM processed_events WHERE event_id IN (?, ?)",
                                Integer.class,
                                duplicatePlan,
                                duplicateStart))
                        .isEqualTo(2));
        var recorded = jdbcTemplate.queryForList(
                "SELECT payload::jsonb->'headers'->>'eventType' FROM outbox_record WHERE record_key=?",
                String.class,
                game.toString());
        assertThat(recorded).containsOnlyOnce(OUTCOME_APPLIED, ERA_RESOLUTION_COMPLETED);
        assertThat(recorded).filteredOn("RoundResolutionSettled"::equals).hasSize(3);
        var messages = messagesFor(game);
        assertThat(eventTypesOf(messages)).containsOnlyOnce(OUTCOME_APPLIED, ERA_RESOLUTION_COMPLETED);
        assertThat(eventTypesOf(messages))
                .filteredOn("RoundResolutionSettled"::equals)
                .hasSize(3);
        assertThat(probabilityOf(
                        messages.get(indexOfEventType(messages, OUTCOME_APPLIED))
                                .payload(),
                        y))
                .isEqualTo(50);
    }

    private void publishResolutionStarted(UUID gameId, int eraNumber, UUID eventId) {
        publish(gameId, "ResolutionStarted", Map.of("gameId", gameId, "eraNumber", eraNumber), eventId);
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

    private void publish(UUID gameId, String eventType, Object payload) {
        publish(gameId, eventType, payload, UUID.randomUUID());
    }

    private void publish(UUID gameId, String eventType, Object payload, UUID eventId) {
        Message<Object> message = MessageBuilder.withPayload(payload)
                .setHeader(
                        KafkaHeaders.TOPIC,
                        "RoundResolutionRequested".equals(eventType) ? "game.round-resolution" : GAME_EVENTS_TOPIC)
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

    /**
     * The collector bean is a Spring-context-scoped singleton shared across every test method; a still-in-flight
     * async consumer from a previous test can append to it after this test's {@code clearCollector()} ran. Filter
     * by this test's own {@code gameId} (every collected payload carries one) instead of trusting the raw list.
     */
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

    private static int indexOfEventType(List<TimelineEventsTestCollector.CollectedMessage> messages, String eventType) {
        return eventTypesOf(messages).indexOf(eventType);
    }

    @SuppressWarnings("unchecked")
    private static int probabilityOf(Map<String, Object> outcomePayload, UUID outcomeId) {
        var finalProbabilities = (List<Map<String, Object>>) outcomePayload.get("finalProbabilities");
        return finalProbabilities.stream()
                .filter(o -> outcomeId.toString().equals(o.get("outcomeId")))
                .findFirst()
                .map(o -> (Number) o.get("probability"))
                .orElseThrow()
                .intValue();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> terminalResolutionFor(List<?> terminalResolutions, UUID eventId) {
        return terminalResolutions.stream()
                .map(entry -> (Map<String, Object>) entry)
                .filter(entry -> eventId.toString().equals(entry.get("eventId")))
                .findFirst()
                .orElseThrow();
    }
}
