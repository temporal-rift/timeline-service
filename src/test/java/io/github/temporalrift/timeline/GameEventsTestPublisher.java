package io.github.temporalrift.timeline;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.boot.test.context.TestComponent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

/**
 * Test-only publisher of inbound {@code game.events} messages, carrying the envelope headers every
 * {@code GameEventIngestion} consumer requires — shared by the integration tests that drive a game through an
 * era so each one only spells out the payloads its scenario actually varies.
 */
@TestComponent
class GameEventsTestPublisher {

    private static final String GAME_EVENTS_TOPIC = "game.events";

    private final KafkaTemplate<Object, Object> kafkaTemplate;

    private record Round(UUID game, int era, int number) {}

    private final Map<Round, Map<UUID, Map<String, Object>>> plans = new java.util.concurrent.ConcurrentHashMap<>();

    private final Map<UUID, List<UUID>> rosters = new java.util.concurrent.ConcurrentHashMap<>();

    void gameStarted(UUID game) {
        gameStarted(game, List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID()));
    }

    void gameStarted(UUID game, List<UUID> seats) {
        rosters.put(game, List.copyOf(seats));
        publish(game, "GameStarted", GameEventRecords.gameStartedPayload(game, seats));
    }

    void startGame(UUID game, List<UUID> seats) {
        gameStarted(game, seats);
        eraStarted(game, 1, seats);
    }

    private UUID available(Round round, String slot) {
        var assigned = plans.getOrDefault(round, Map.of());
        return rosters.get(round.game()).stream()
                .filter(id -> !assigned.containsKey(id))
                .findFirst()
                .orElseGet(() -> rosters.get(round.game()).stream()
                        .filter(id -> !assigned.get(id).containsKey(slot))
                        .findFirst()
                        .orElseThrow());
    }

    private void slot(Round round, UUID player, String kind, Map<String, Object> value) {
        if (!rosters.get(round.game()).contains(player)) {
            throw new IllegalArgumentException("Test actor outside the launch roster");
        }
        var actors = plans.computeIfAbsent(round, ignored -> new java.util.LinkedHashMap<>());
        var plan = actors.computeIfAbsent(player, id -> new HashMap<>(Map.of("playerId", id)));
        if (plan.putIfAbsent(kind, value) != null) {
            throw new IllegalStateException("Duplicate test slot");
        }
    }

    void scan(UUID game, int era, int round, UUID player, List<UUID> events, String grade) {
        slot(
                new Round(game, era, round),
                player,
                "card",
                Map.of(
                        "cardInstanceId",
                        UUID.randomUUID(),
                        "cardType",
                        "SCAN",
                        "grade",
                        grade,
                        "targetEventIds",
                        events));
    }

    GameEventsTestPublisher(KafkaTemplate<Object, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    void eraStarted(UUID gameId, int eraNumber, List<UUID> playerIds) {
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
                        playerIds));
    }

    /** One {@code EventsDrawn} event with three outcomes at the given probabilities, in the given order. */
    void threeOutcomeEventDrawn(
            UUID gameId,
            int eraNumber,
            UUID eventId,
            UUID outcomeIdA,
            int probabilityA,
            UUID outcomeIdB,
            int probabilityB,
            UUID outcomeIdC,
            int probabilityC) {
        threeOutcomeEventDrawn(
                gameId,
                eraNumber,
                eventId,
                "FRESH",
                outcomeIdA,
                probabilityA,
                outcomeIdB,
                probabilityB,
                outcomeIdC,
                probabilityC);
    }

    /**
     * Overload allowing a scenario to exercise a redraw that the receiving side already has indexed for this era
     * (a carried-over event — {@code CASCADED} or {@code STALLED}), rather than always {@code FRESH}.
     */
    void threeOutcomeEventDrawn(
            UUID gameId,
            int eraNumber,
            UUID eventId,
            String carryOverState,
            UUID outcomeIdA,
            int probabilityA,
            UUID outcomeIdB,
            int probabilityB,
            UUID outcomeIdC,
            int probabilityC) {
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
                                eventId,
                                "theme",
                                "POLITICS",
                                "successorThemes",
                                List.of("SURVIVAL", "CONFLICT"),
                                "title",
                                "Test Future Event",
                                "carryOverState",
                                carryOverState,
                                "outcomes",
                                List.of(
                                        outcome(outcomeIdA, "a", probabilityA),
                                        outcome(outcomeIdB, "b", probabilityB),
                                        outcome(outcomeIdC, "c", probabilityC))))));
    }

    void specialActionPlayed(
            UUID gameId, int eraNumber, UUID targetEventId, String specialAction, UUID targetOutcomeId) {
        specialActionPlayed(gameId, eraNumber, 1, targetEventId, specialAction, targetOutcomeId);
    }

    void specialActionPlayed(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            UUID targetEventId,
            String specialAction,
            UUID targetOutcomeId) {
        var round = new Round(gameId, eraNumber, roundNumber);
        special(
                gameId,
                eraNumber,
                roundNumber,
                available(round, "special"),
                specialAction,
                targetEventId,
                targetOutcomeId);
    }

    void special(UUID game, int era, int round, UUID player, String kind, UUID event, UUID outcome) {
        var special = new HashMap<String, Object>();
        special.put("specialAction", kind);
        special.put("targetEventId", event);
        special.put("targetOutcomeId", outcome);
        if ("FORESIGHT".equals(kind)) {
            special.put("foresightMode", "WRITE");
        }
        slot(new Round(game, era, round), player, "special", special);
    }

    void cardPlayed(
            UUID gameId,
            int eraNumber,
            UUID targetEventId,
            String cardType,
            UUID sourceOutcomeId,
            UUID targetOutcomeId) {
        cardPlayed(gameId, eraNumber, targetEventId, cardType, "II", sourceOutcomeId, targetOutcomeId);
    }

    /** Overload allowing a scenario to exercise a non-baseline grade. */
    void cardPlayed(
            UUID gameId,
            int eraNumber,
            UUID targetEventId,
            String cardType,
            String grade,
            UUID sourceOutcomeId,
            UUID targetOutcomeId) {
        cardPlayedInRound(gameId, eraNumber, 1, targetEventId, cardType, grade, sourceOutcomeId, targetOutcomeId);
    }

    void cardPlayedInRound(
            UUID gameId,
            int eraNumber,
            int roundNumber,
            UUID targetEventId,
            String cardType,
            String grade,
            UUID sourceOutcomeId,
            UUID targetOutcomeId) {
        var payload = new HashMap<String, Object>();
        payload.put("cardInstanceId", UUID.randomUUID());
        payload.put("cardType", cardType);
        payload.put("grade", grade);
        payload.put("targetEventId", targetEventId);
        payload.put("sourceOutcomeId", sourceOutcomeId);
        payload.put("targetOutcomeId", targetOutcomeId);
        var round = new Round(gameId, eraNumber, roundNumber);
        slot(round, available(round, "card"), "card", payload);
    }

    UUID paradoxResolutionCardPlayed(
            UUID gameId, int eraNumber, UUID playerId, String cardType, UUID targetEventId, UUID targetOutcomeId) {
        return paradoxResolutionCardPlayed(gameId, eraNumber, playerId, cardType, "II", targetEventId, targetOutcomeId);
    }

    /** Overload allowing a scenario to exercise a non-baseline grade. */
    UUID paradoxResolutionCardPlayed(
            UUID gameId,
            int eraNumber,
            UUID playerId,
            String cardType,
            String grade,
            UUID targetEventId,
            UUID targetOutcomeId) {
        var payload = new HashMap<String, Object>();
        payload.put("gameId", gameId);
        payload.put("eraNumber", eraNumber);
        payload.put("playerId", playerId);
        payload.put("cardInstanceId", UUID.randomUUID());
        payload.put("cardType", cardType);
        payload.put("grade", grade);
        payload.put("targetEventId", targetEventId);
        payload.put("targetOutcomeId", targetOutcomeId);
        var eventId = UUID.randomUUID();
        publish(gameId, "ParadoxResolutionCardPlayed", payload, eventId);
        return eventId;
    }

    UUID actionRoundClosed(UUID gameId, int eraNumber, int roundNumber) {
        return actionRoundClosed(gameId, eraNumber, roundNumber, UUID.randomUUID());
    }

    UUID actionRoundClosed(UUID gameId, int eraNumber, int roundNumber, UUID eventId) {
        publish(gameId, "RoundResolutionRequested", freeze(gameId, eraNumber, roundNumber));
        return closeOnly(gameId, eraNumber, roundNumber, eventId);
    }

    Map<String, Object> freeze(UUID gameId, int eraNumber, int roundNumber) {
        var key = new Round(gameId, eraNumber, roundNumber);
        var actors = plans.getOrDefault(key, Map.of());
        var slots = rosters.get(gameId).stream()
                .map(player -> actors.getOrDefault(player, Map.of("playerId", player)))
                .toList();
        plans.remove(key);
        return Map.of(
                "gameId",
                gameId,
                "eraNumber",
                eraNumber,
                "roundNumber",
                roundNumber,
                "actionMode",
                "TWO_SLOT",
                "plans",
                slots,
                "cancelledSlots",
                List.of());
    }

    UUID closeOnly(UUID gameId, int eraNumber, int roundNumber, UUID eventId) {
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
                        1),
                eventId);
        return eventId;
    }

    void gameEnded(UUID gameId, String endReason) {
        publish(gameId, "GameEnded", Map.of("gameId", gameId, "endReason", endReason, "finalScores", List.of()));
    }

    void resolutionStarted(UUID gameId, int eraNumber, UUID eventId) {
        publish(gameId, "ResolutionStarted", Map.of("gameId", gameId, "eraNumber", eraNumber), eventId);
    }

    void publish(UUID gameId, String eventType, Object payload) {
        publish(gameId, eventType, payload, UUID.randomUUID());
    }

    void publish(UUID gameId, String eventType, Object payload, UUID eventId) {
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

    /** Blocks until every record published so far is in the log, so a later fence capture sees it. */
    void flush() {
        kafkaTemplate.flush();
    }

    private static Map<String, Object> outcome(UUID outcomeId, String description, int initialProbability) {
        return Map.of("outcomeId", outcomeId, "description", description, "initialProbability", initialProbability);
    }
}
