package io.github.temporalrift.timeline.domain.port.out;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.futureevent.EraContributions;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

/**
 * Write-side lookup so a {@code ResolutionStarted} (which carries only {@code gameId}/{@code eraNumber})
 * can find which {@code FutureEvent} aggregates to resolve.
 */
public interface FutureEventEraIndexPort {

    void pinObjectiveRules(UUID gameId, int maxEras);

    /** Zero for games using legacy rules. */
    int objectiveEras(UUID gameId);

    boolean open(EraOpeningPublished opening);

    void complete(EraResolutionCompleted result);

    Optional<EraResolutionCompleted> settlement(UUID gameId, int eraNumber);

    Optional<EraOpeningPublished> opening(UUID gameId, int eraNumber);

    Optional<WeaverConnections> connections(UUID gameId, int eraNumber);

    void saveConnections(UUID gameId, int eraNumber, WeaverConnections state);

    Optional<EraContributions> contributions(UUID gameId, int eraNumber);

    void saveContributions(UUID gameId, int eraNumber, EraContributions state);

    record Writing(UUID playerId, UUID eventId, UUID outcomeId, Integer highMinimum, boolean voided) {
        public Writing(UUID playerId, UUID eventId, UUID outcomeId, Integer highMinimum) {
            this(playerId, eventId, outcomeId, highMinimum, false);
        }

        public Writing voidWriting() {
            return new Writing(playerId, eventId, outcomeId, null, true);
        }
    }

    Optional<Writing> writing(UUID gameId, int eraNumber);

    void saveWriting(UUID gameId, int eraNumber, Writing writing);

    record Reservation(UUID playerId, UUID catalogEventId, int outcomeIndex) {}

    Optional<Reservation> reservation(UUID gameId, int eraNumber);

    boolean reserve(UUID gameId, int eraNumber, Reservation reservation);

    void add(UUID eventId, UUID gameId, int eraNumber, int revealIndex);

    /** Ordered by {@code revealIndex} ascending — the {@code EventsDrawn.events} reveal order. */
    List<IndexedEventId> findByGameIdAndEraNumber(UUID gameId, int eraNumber);

    record IndexedEventId(UUID eventId, int revealIndex) {}
}
