package io.github.temporalrift.timeline.application.command;

import java.time.Clock;
import java.util.ArrayList;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventEnvelope;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

public record ConnectionSettlement(FutureEventEraIndexPort index, TimelineEventPublisher publisher, Clock clock) {

    public void save(UUID game, int era, WeaverConnections before, WeaverConnections after) {
        if (after.equals(before)) {
            return;
        }
        index.saveConnections(game, era, after);
        var snapshot = after.snapshot(game, era);
        if (before == null || !snapshot.equals(before.snapshot(game, era))) {
            snapshot.ifPresent(fact -> publisher.publish(TimelineEventEnvelope.create(
                    game, "Era", game, TimelineEventEnvelope.SCHEMA_VERSION_V1, fact, clock)));
        }
    }

    public EraResolutionCompleted complete(
            EraResolutionCompleted result, FutureEventRepository events, RoundHandoffPort handoffs) {
        var game = result.gameId();
        int era = result.eraNumber();
        var commitments = ObjectiveCommitments.read(handoffs, game, era);
        index.writing(game, era).ifPresent(writing -> commitments.includeWriting(writing.playerId()));
        var state = index.connections(game, era)
                .orElseThrow(() -> new IllegalStateException("Missing Weaver state at settlement"));
        var pending = state.pending();
        boolean clean = pending != null
                && result.terminalResolutions().stream()
                        .anyMatch(terminal -> terminal.eventId().equals(pending.eventId())
                                && terminal.terminalState() == TerminalState.OUTCOME_APPLIED);
        // OutcomeApplied retains the exact eligible weights used by the draw, even across a paradox phase.
        var settled = clean ? state.settleDraw(era, events.findById(pending.eventId())) : state.settleWithoutDraw();
        var evaluations = new ArrayList<>(settled.evaluations());
        new ProphetWriting(index, events, publisher, clock)
                .evaluate(result)
                .or(() -> commitments.deniedWriting(result, events))
                .ifPresent(evaluations::add);
        index.contributions(game, era)
                .ifPresent(history -> evaluations.addAll(history.evaluate(result, events::findById)));
        var completed = new EraResolutionCompleted(
                game, era, result.terminalResolutions(), commitments.verify(result, evaluations));
        save(game, era, state, settled.state());
        index.complete(completed);
        return completed;
    }
}
