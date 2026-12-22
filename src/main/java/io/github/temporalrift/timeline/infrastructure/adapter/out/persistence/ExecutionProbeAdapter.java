package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.ExecutionProbe;
import io.github.temporalrift.timeline.infrastructure.adapter.out.outbox.OutboxEventJpaRepository;

@Component
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
@Profile("!in-memory")
class ExecutionProbeAdapter implements ExecutionProbe {

    // The claim the lifecycle consumer records once its GameEnded cleanup has committed.
    private static final String GAME_ENDED_CONSUMER = "futureevent.game-ended";

    private final SimulationExecutionJpaRepository executions;
    private final ProcessedEventJpaRepository processedEvents;
    private final ParadoxResolutionPhaseJpaRepository phases;
    private final OutboxEventJpaRepository outbox;

    ExecutionProbeAdapter(
            SimulationExecutionJpaRepository executions,
            ProcessedEventJpaRepository processedEvents,
            ParadoxResolutionPhaseJpaRepository phases,
            OutboxEventJpaRepository outbox) {
        this.processedEvents = processedEvents;
        this.phases = phases;
        this.outbox = outbox;
        this.executions = executions;
    }

    @Override
    public Observation observe(Instant now) {
        var gameId = executions
                .findBindingById(SimulationExecutionJpaRepository.ACTIVE_ID)
                .map(SimulationExecutionJpaRepository.Binding::getGameId)
                .orElse(null);
        if (gameId == null) {
            return new Observation(null, false, 0, null);
        }
        var gameEnded = processedEvents.existsByConsumer(GAME_ENDED_CONSUMER);
        var timers = phases.waitingTimers(gameId, now);
        return new Observation(gameId, gameEnded, timers.getDueCount(), timers.getNextDeadline());
    }

    @Override
    public int pendingPublications() {
        return outbox.pendingPublications();
    }
}
