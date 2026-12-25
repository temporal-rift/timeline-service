package io.github.temporalrift.timeline;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import tools.jackson.databind.json.JsonMapper;

/** Builds {@code game.events} records in the messaging boundary's shape, as the simulation host would deliver them. */
public final class GameEventRecords {

    public static final String TOPIC = "game.events";

    private static final JsonMapper JSON =
            JsonMapper.builder().findAndAddModules().build();

    private GameEventRecords() {}

    public static Map<String, Object> gameStarted(UUID game, List<UUID> seats) {
        return envelope(game, "GameStarted", UUID.randomUUID(), gameStartedPayload(game, seats));
    }

    static Map<String, Object> gameStartedPayload(UUID game, List<UUID> seats) {
        return Map.of(
                "gameId",
                game,
                "lobbyId",
                UUID.randomUUID(),
                "players",
                seats.stream()
                        .map(id -> Map.of(
                                "playerId", id, "playerName", id.toString().replace("-", "")))
                        .toList(),
                "totalFactions",
                seats.size(),
                "deckSize",
                30,
                "objectiveMarkRules",
                Map.of("maxEras", 5, "maxMarksPerEra", 1));
    }

    public static Map<String, Object> eraStarted(UUID gameId, UUID eventId, int eraNumber, List<UUID> playerIds) {
        return envelope(
                gameId,
                "EraStarted",
                eventId,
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

    public static Map<String, Object> twoOutcomeEventDrawn(
            UUID gameId,
            UUID eventId,
            int eraNumber,
            UUID futureEventId,
            UUID outcomeA,
            int probabilityA,
            UUID outcomeB,
            int probabilityB) {
        return eventsDrawn(
                gameId,
                eventId,
                eraNumber,
                futureEventId,
                List.of(outcome(outcomeA, "a", probabilityA), outcome(outcomeB, "b", probabilityB)));
    }

    public static Map<String, Object> threeOutcomeEventDrawn(
            UUID gameId,
            UUID eventId,
            int eraNumber,
            UUID futureEventId,
            UUID outcomeA,
            int probabilityA,
            UUID outcomeB,
            int probabilityB,
            UUID outcomeC,
            int probabilityC) {
        return eventsDrawn(
                gameId,
                eventId,
                eraNumber,
                futureEventId,
                List.of(
                        outcome(outcomeA, "a", probabilityA),
                        outcome(outcomeB, "b", probabilityB),
                        outcome(outcomeC, "c", probabilityC)));
    }

    public static Map<String, Object> frozenRound(
            UUID gameId, int era, int round, List<?> plans, List<?> cancellations) {
        var request = envelope(
                gameId,
                "RoundResolutionRequested",
                UUID.randomUUID(),
                Map.of(
                        "gameId",
                        gameId,
                        "eraNumber",
                        era,
                        "roundNumber",
                        round,
                        "actionMode",
                        "TWO_SLOT",
                        "plans",
                        plans,
                        "cancelledSlots",
                        cancellations));
        request.put("topic", "game.round-resolution");
        return request;
    }

    public static Map<String, Object> actionRoundClosed(UUID gameId, UUID eventId, int eraNumber, int roundNumber) {
        return envelope(
                gameId,
                "ActionRoundClosed",
                eventId,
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

    private static Map<String, Object> eventsDrawn(
            UUID gameId, UUID eventId, int eraNumber, UUID futureEventId, List<Map<String, Object>> outcomes) {
        return envelope(
                gameId,
                "EventsDrawn",
                eventId,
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
                                outcomes))));
    }

    public static Map<String, Object> resolutionStarted(UUID gameId, UUID eventId, int eraNumber) {
        return envelope(gameId, "ResolutionStarted", eventId, Map.of("gameId", gameId, "eraNumber", eraNumber));
    }

    public static Map<String, Object> factionAssigned(UUID gameId, UUID eventId, UUID playerId, String faction) {
        return envelope(
                gameId, "FactionAssigned", eventId, Map.of("gameId", gameId, "playerId", playerId, "faction", faction));
    }

    public static Map<String, Object> envelope(UUID gameId, String eventType, UUID eventId, Object payload) {
        var headers = new LinkedHashMap<String, String>();
        headers.put("eventId", eventId.toString());
        headers.put("aggregateId", gameId.toString());
        headers.put("aggregateType", "Game");
        headers.put("gameId", gameId.toString());
        headers.put("occurredAt", Instant.now().toString());
        headers.put("version", "1");
        headers.put("eventType", eventType);
        var event = new LinkedHashMap<String, Object>();
        event.put("topic", TOPIC);
        event.put("key", gameId.toString());
        event.put("headers", headers);
        event.put("payload", JSON.writeValueAsBytes(payload));
        return event;
    }

    private static Map<String, Object> outcome(UUID outcomeId, String description, int initialProbability) {
        return Map.of("outcomeId", outcomeId, "description", description, "initialProbability", initialProbability);
    }
}
