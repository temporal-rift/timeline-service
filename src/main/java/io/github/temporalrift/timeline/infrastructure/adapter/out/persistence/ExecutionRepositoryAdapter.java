package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static io.github.temporalrift.timeline.infrastructure.adapter.out.persistence.SimulationExecutionJpaRepository.ACTIVE_ID;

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
    private final SimulationSeatJpaRepository seats;
    private final ClosedGameJpaRepository closedGames;
    private final ClosedExecutionJpaRepository closedExecutions;

    ExecutionRepositoryAdapter(
            SimulationExecutionJpaRepository executions,
            SimulationSeatJpaRepository seats,
            ClosedGameJpaRepository closedGames,
            ClosedExecutionJpaRepository closedExecutions) {
        this.executions = executions;
        this.seats = seats;
        this.closedGames = closedGames;
        this.closedExecutions = closedExecutions;
    }

    @Override
    public Optional<Execution> find() {
        return executions.findSnapshotById(ACTIVE_ID).map(this::toExecution);
    }

    @Override
    public Optional<Execution> findWithLock() {
        return executions.findLockedSnapshotById(ACTIVE_ID).map(this::toExecution);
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
                .forEach(seat -> seats.addSeat(
                        seat.seatIndex(), seat.playerId(), seat.faction().name()));
        return true;
    }

    @Override
    public void update(Execution execution) {
        executions.advance(execution.logicalTime(), execution.revision());
    }

    @Override
    public Optional<Bounds> findBoundsForHandling() {
        return executions.findSharedBindingById(ACTIVE_ID).map(ExecutionRepositoryAdapter::bounds);
    }

    @Override
    public Optional<Bounds> findBoundsForBinding() {
        return executions.findLockedBindingById(ACTIVE_ID).map(ExecutionRepositoryAdapter::bounds);
    }

    @Override
    public Optional<Bounds> findBounds() {
        return executions.findBindingById(ACTIVE_ID).map(ExecutionRepositoryAdapter::bounds);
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
        return closedGames.existsById(gameId);
    }

    @Override
    public void forgetClosedGames(UUID caseKey) {
        closedGames.deleteByCaseKey(caseKey);
    }

    @Override
    @Transactional
    public void close(UUID caseKey) {
        closedGames.rememberGame();
        seats.deleteAllInBatch();
        executions.deleteById(ACTIVE_ID);
        closedExecutions.rememberCase(caseKey);
    }

    @Override
    public Optional<UUID> lastClosedCaseKey() {
        return closedExecutions.findFirstBy().map(ClosedExecutionJpaRepository.LastCase::caseKey);
    }

    private Execution toExecution(SimulationExecutionJpaRepository.Snapshot snapshot) {
        var players = seats.findAllByOrderBySeatIndexAsc().stream()
                .map(seat ->
                        new SimulationSeat(seat.seatIndex(), seat.playerId(), MemberFaction.valueOf(seat.faction())))
                .toList();
        var context = new ExecutionContext(
                snapshot.getCaseKey(),
                new Seed(snapshot.getSeed()),
                EntropyVersion.valueOf(snapshot.getEntropyVersion()),
                snapshot.getManifestDigest(),
                RulesJson.parse(snapshot.getRules()),
                snapshot.getRulesDigest(),
                snapshot.getConfiguredLogicalTime(),
                players);
        return new Execution(context, snapshot.getRevision(), snapshot.getLogicalTime(), snapshot.getGameId());
    }
}
