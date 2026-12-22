package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.domain.execution.EntropyVersion;
import io.github.temporalrift.timeline.domain.execution.Execution;
import io.github.temporalrift.timeline.domain.execution.ExecutionContext;
import io.github.temporalrift.timeline.domain.execution.Seed;
import io.github.temporalrift.timeline.domain.execution.SimulationSeat;
import io.github.temporalrift.timeline.domain.membership.MemberFaction;
import io.github.temporalrift.timeline.domain.port.out.ExecutionRepository;

@Component
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
@Profile("!in-memory")
class ExecutionRepositoryAdapter implements ExecutionRepository {

    private final SimulationExecutionJpaRepository executions;

    ExecutionRepositoryAdapter(SimulationExecutionJpaRepository executions) {
        this.executions = executions;
    }

    @Override
    public Optional<Execution> find() {
        return executions.current().map(this::toExecution);
    }

    @Override
    public Optional<Execution> findWithLock() {
        return executions.lockCurrent().map(this::toExecution);
    }

    @Override
    @Transactional
    public boolean insertIfAbsent(Execution execution) {
        if (executions.insert(execution) == 0) {
            return false;
        }
        execution
                .context()
                .seats()
                .forEach(seat -> executions.addSeat(
                        seat.seatIndex(), seat.playerId(), seat.faction().name()));
        return true;
    }

    @Override
    public void update(Execution execution) {
        executions.advance(execution.logicalTime(), execution.revision());
    }

    @Override
    public Optional<Bounds> findBoundsForHandling() {
        return executions.shareBounds().map(ExecutionRepositoryAdapter::bounds);
    }

    @Override
    public Optional<Bounds> findBoundsForBinding() {
        return executions.lockBounds().map(ExecutionRepositoryAdapter::bounds);
    }

    @Override
    public Optional<Bounds> findBounds() {
        return executions.bounds().map(ExecutionRepositoryAdapter::bounds);
    }

    private static Bounds bounds(SimulationExecutionJpaRepository.Binding binding) {
        return new Bounds(binding.getCaseKey(), binding.getGameId());
    }

    @Override
    public boolean bindGame(UUID caseKey, UUID gameId) {
        return executions.bind(caseKey, gameId) == 1;
    }

    @Override
    public boolean isClosedGame(UUID gameId) {
        return executions.isClosedGame(gameId);
    }

    @Override
    public void forgetClosedGames(UUID caseKey) {
        executions.forgetClosedGames(caseKey);
    }

    @Override
    @Transactional
    public void close(UUID caseKey) {
        executions.rememberGame();
        executions.clearSeats();
        executions.clearExecution();
        executions.rememberCase(caseKey);
    }

    @Override
    public Optional<UUID> lastClosedCaseKey() {
        return executions.lastClosedCaseKey();
    }

    private Execution toExecution(SimulationExecutionJpaRepository.Snapshot snapshot) {
        var seats = executions.seats().stream()
                .map(seat -> new SimulationSeat(
                        seat.getSeatIndex(), seat.getPlayerId(), MemberFaction.valueOf(seat.getFaction())))
                .toList();
        var context = new ExecutionContext(
                snapshot.getCaseKey(),
                new Seed(snapshot.getSeed()),
                EntropyVersion.valueOf(snapshot.getEntropyVersion()),
                snapshot.getManifestDigest(),
                RulesJson.parse(snapshot.getRules()),
                snapshot.getRulesDigest(),
                snapshot.getConfiguredLogicalTime(),
                seats);
        return new Execution(context, snapshot.getRevision(), snapshot.getLogicalTime(), snapshot.getGameId());
    }
}
