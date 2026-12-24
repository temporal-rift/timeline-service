package io.github.temporalrift.timeline.domain.port.out;

import java.util.UUID;

/** Driven port for publishing a resolved fact onto {@code timeline.events}. */
public interface TimelineEventPublisher {

    void publish(TimelineEventEnvelope<?> event);

    /** Attest that the entire round was observed, including rounds that produced no action results. */
    void roundReplayed(UUID gameId, int eraNumber, int roundNumber);
}
