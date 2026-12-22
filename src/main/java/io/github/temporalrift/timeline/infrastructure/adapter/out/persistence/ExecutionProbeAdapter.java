package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.time.Instant;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.ExecutionProbe;

@Component
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
@Profile("!in-memory")
class ExecutionProbeAdapter implements ExecutionProbe {

    // The claim the lifecycle consumer records once its GameEnded cleanup has committed.
    private static final String GAME_ENDED_CONSUMER = "futureevent.game-ended";

    private final SimulationExecutionJpaRepository executions;

    ExecutionProbeAdapter(SimulationExecutionJpaRepository executions) {
        this.executions = executions;
    }

    @Override
    public Observation observe(Instant now) {
        var gameId = executions.gameId().orElse(null);
        if (gameId == null) {
            return new Observation(null, false, 0, null);
        }
        var gameEnded = executions.processed(GAME_ENDED_CONSUMER);
        var dueTimers = executions.dueTimers(gameId, now);
        var nextDeadline = executions.nextDeadline(gameId, now).orElse(null);
        return new Observation(gameId, gameEnded, dueTimers, nextDeadline);
    }

    @Override
    public int pendingPublications() {
        return executions.pendingPublications();
    }
}
