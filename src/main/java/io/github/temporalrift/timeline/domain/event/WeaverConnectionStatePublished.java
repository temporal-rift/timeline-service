package io.github.temporalrift.timeline.domain.event;

import java.util.List;
import java.util.UUID;

public record WeaverConnectionStatePublished(
        UUID gameId,
        int eraNumber,
        UUID playerId,
        List<Link> confirmedHistory,
        List<Link> activeLinks,
        List<Theme> successorThemes,
        List<UUID> openingMatchingEventIds,
        Target pendingLink) {
    public enum Theme {
        POLITICS,
        CONFLICT,
        INFRASTRUCTURE,
        KNOWLEDGE,
        ANOMALY,
        SURVIVAL
    }

    public record Link(UUID eventId, UUID outcomeId, int eraNumber) {}

    public record Target(UUID eventId, UUID outcomeId) {}

    public WeaverConnectionStatePublished {
        confirmedHistory = List.copyOf(confirmedHistory);
        activeLinks = List.copyOf(activeLinks);
        successorThemes = List.copyOf(successorThemes);
        openingMatchingEventIds = List.copyOf(openingMatchingEventIds);
    }
}
