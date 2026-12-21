package io.github.temporalrift.timeline.domain.event;

import java.util.UUID;

public record RoundResolutionSettled(UUID gameId, int eraNumber, int roundNumber) {}
