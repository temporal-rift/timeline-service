package io.github.temporalrift.timeline.application.command;

import java.util.List;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityRulesPort;

/** The same post-shift boundary applies to the last ordinary round and the reactive phase. */
public record FulfillmentGuard(
        FutureEventEraIndexPort index, FutureEventRepository events, ProbabilityRulesPort rules) {
    public void afterShifts(UUID gameId, int era, FutureEvent event, List<Outcome> before) {
        if (event.stalled() || event.resolved()) {
            return;
        }
        index.writing(gameId, era)
                .filter(w ->
                        !w.voided() && w.highMinimum() != null && w.eventId().equals(event.id()))
                .filter(w -> event.isEligible(w.outcomeId()))
                .filter(w -> high(before, w) && !high(event.outcomes(), w))
                .ifPresent(w -> {
                    index.saveWriting(gameId, era, new Writing(w.playerId(), w.eventId(), w.outcomeId(), null));
                    event.fulfill(w.outcomeId(), w.highMinimum(), rules.probabilityFloor(), rules.probabilityCeiling())
                            .ifPresent(change -> events.append(event.id(), change));
                });
    }

    private static boolean high(List<Outcome> outcomes, Writing writing) {
        return outcomes.stream()
                .anyMatch(o -> o.outcomeId().equals(writing.outcomeId())
                        && !o.annihilated()
                        && o.probability() >= writing.highMinimum());
    }
}
