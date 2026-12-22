package io.github.temporalrift.timeline.domain.event;

import java.util.List;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;

public record EraOpeningPublished(UUID gameId, int eraNumber, List<Event> events) {
    public EraOpeningPublished {
        events = List.copyOf(events);
    }

    public record Event(UUID eventId, List<Branch> outcomes) {
        public Event {
            outcomes = List.copyOf(outcomes);
        }

        public static Event snapshot(FutureEvent event) {
            return new Event(
                    event.id(),
                    event.outcomes().stream()
                            .map(o -> new Branch(o.outcomeId(), o.probability(), !o.annihilated()))
                            .toList());
        }
    }

    public record Branch(UUID outcomeId, int weight, boolean eligible) {}
}
