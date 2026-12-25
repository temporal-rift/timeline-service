package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

@TimelineServiceIntegrationTest
class MimicCopyResolvedIT {

    @Autowired
    GameEventsTestPublisher publisher;

    @Autowired
    TimelineEventsTestCollector collector;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Test
    void copiedPushPublishesOnceBeforeEraResolutionEvenWhenRoundCloseHasTwoEnvelopes() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        publisher.gameStarted(gameId);
        publisher.threeOutcomeEventDrawn(
                gameId, 1, eventId, UUID.randomUUID(), 40, outcomeId, 35, UUID.randomUUID(), 25);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT COUNT(*) FROM future_event_era_index WHERE game_id = ? AND era_number = ?",
                                Integer.class,
                                gameId,
                                1))
                        .isEqualTo(1));

        publisher.cardPlayedInRound(gameId, 1, 2, eventId, "PUSH", "II", null, outcomeId);
        publisher.specialActionPlayed(gameId, 1, 2, eventId, "MIMIC", outcomeId);
        publisher.actionRoundClosed(gameId, 1, 2);
        publisher.actionRoundClosed(gameId, 1, 2);
        publisher.actionRoundClosed(gameId, 1, 1);
        publisher.actionRoundClosed(gameId, 1, 3);
        publisher.resolutionStarted(gameId, 1, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(collector.eventTypesFor(gameId)).contains("EraResolutionCompleted"));
        var eventTypes = collector.eventTypesFor(gameId);
        assertThat(eventTypes).containsOnlyOnce("MimicCopyResolved");
        assertThat(eventTypes.indexOf("MimicCopyResolved")).isLessThan(eventTypes.indexOf("EraResolutionCompleted"));
        var result = collector.messagesFor(gameId).stream()
                .filter(message -> "MimicCopyResolved".equals(message.eventType()))
                .findFirst()
                .orElseThrow()
                .payload();
        assertThat(result)
                .containsOnlyKeys(
                        "gameId",
                        "eraNumber",
                        "roundNumber",
                        "mimickingPlayerId",
                        "targetEventId",
                        "targetOutcomeId",
                        "copied",
                        "tookEffect")
                .containsEntry("eraNumber", 1)
                .containsEntry("roundNumber", 2)
                .containsEntry("copied", true)
                .containsEntry("tookEffect", true);
        assertThat(result.get("targetEventId")).hasToString(eventId.toString());
        assertThat(result.get("targetOutcomeId")).hasToString(outcomeId.toString());
    }
}
