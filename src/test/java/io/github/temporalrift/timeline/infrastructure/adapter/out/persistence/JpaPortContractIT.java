package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.TestcontainersConfiguration;
import io.github.temporalrift.timeline.TimelineServiceApplication;
import io.github.temporalrift.timeline.contract.AggregateSnapshotPortContract;
import io.github.temporalrift.timeline.contract.CascadeCarryForwardPortContract;
import io.github.temporalrift.timeline.contract.EraPlayersPortContract;
import io.github.temporalrift.timeline.contract.EventStorePortContract;
import io.github.temporalrift.timeline.contract.ExecutionProbeContract;
import io.github.temporalrift.timeline.contract.FutureEventEraIndexPortContract;
import io.github.temporalrift.timeline.contract.GameMembershipPortContract;
import io.github.temporalrift.timeline.contract.GameplayDiscardContract;
import io.github.temporalrift.timeline.contract.ParadoxResolutionPhaseRepositoryContract;
import io.github.temporalrift.timeline.contract.ProcessedEventPortContract;
import io.github.temporalrift.timeline.contract.RoundActionBufferPortContract;
import io.github.temporalrift.timeline.contract.ScanEntitlementPortContract;
import io.github.temporalrift.timeline.contract.SimulationRepositoriesContract;
import io.github.temporalrift.timeline.contract.WeaverChainSagaRepositoryContract;
import io.github.temporalrift.timeline.contract.WeaverPublicationContract;
import io.github.temporalrift.timeline.domain.port.out.AggregateSnapshotPort;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.ClockOperationRepository;
import io.github.temporalrift.timeline.domain.port.out.EntropyDecisionRepository;
import io.github.temporalrift.timeline.domain.port.out.EraPlayersPort;
import io.github.temporalrift.timeline.domain.port.out.EventStorePort;
import io.github.temporalrift.timeline.domain.port.out.ExecutionProbe;
import io.github.temporalrift.timeline.domain.port.out.ExecutionRepository;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.GameMembershipPort;
import io.github.temporalrift.timeline.domain.port.out.GameplayDiscard;
import io.github.temporalrift.timeline.domain.port.out.ParadoxResolutionPhaseRepository;
import io.github.temporalrift.timeline.domain.port.out.ProcessedEventPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort;
import io.github.temporalrift.timeline.domain.port.out.ScanEntitlementPort;
import io.github.temporalrift.timeline.domain.port.out.WeaverChainSagaRepository;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;

/** The port contracts against the PostgreSQL-backed adapters: the reference the in-memory adapters must match. */
@DataJpaTest(properties = "game.simulation.enabled=true")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ContextConfiguration(classes = TimelineServiceApplication.class)
@Import({
    TestcontainersConfiguration.class,
    JpaPortContractIT.Beans.class,
    JpaAggregateSnapshotAdapter.class,
    JpaCascadeCarryForwardAdapter.class,
    JpaEraPlayersAdapter.class,
    JpaEventStoreAdapter.class,
    JpaFutureEventEraIndexAdapter.class,
    JpaGameMembershipAdapter.class,
    JpaParadoxResolutionPhaseAdapter.class,
    JpaProcessedEventAdapter.class,
    JpaRoundActionBufferAdapter.class,
    JpaScanEntitlementAdapter.class,
    JpaWeaverPublicationStore.class,
    JpaWeaverChainSagaAdapter.class,
    ClockOperationRepositoryAdapter.class,
    EntropyDecisionRepositoryAdapter.class,
    ExecutionProbeAdapter.class,
    ExecutionRepositoryAdapter.class,
    GameplayDiscardAdapter.class
})
// The contracts commit, roll back and lock across threads, so no test-managed transaction may wrap them.
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class JpaPortContractIT
        implements AggregateSnapshotPortContract,
                CascadeCarryForwardPortContract,
                EraPlayersPortContract,
                EventStorePortContract,
                ExecutionProbeContract,
                FutureEventEraIndexPortContract,
                GameMembershipPortContract,
                GameplayDiscardContract,
                ParadoxResolutionPhaseRepositoryContract,
                ProcessedEventPortContract,
                RoundActionBufferPortContract,
                ScanEntitlementPortContract,
                SimulationRepositoriesContract,
                WeaverChainSagaRepositoryContract,
                WeaverPublicationContract {

    static class Beans {
        @Bean
        ObjectMapper objectMapper() {
            return JsonMapper.builder().findAndAddModules().build();
        }
    }

    @Autowired
    AggregateSnapshotPort snapshots;

    @Autowired
    CascadeCarryForwardPort carryForwards;

    @Autowired
    EraPlayersPort eraPlayers;

    @Autowired
    EventStorePort eventStore;

    @Autowired
    ExecutionProbe probe;

    @Autowired
    FutureEventEraIndexPort eraIndex;

    @Autowired
    GameMembershipPort memberships;

    @Autowired
    ParadoxResolutionPhaseRepository phases;

    @Autowired
    ProcessedEventPort processedEvents;

    @Autowired
    GameplayDiscard gameplayDiscard;

    @Autowired
    RoundActionBufferPort actionBuffer;

    @Autowired
    ScanEntitlementPort scanEntitlements;

    @Autowired
    ExecutionRepository executions;

    @Autowired
    ClockOperationRepository clockOperations;

    @Autowired
    EntropyDecisionRepository entropyDecisions;

    @Autowired
    WeaverChainSagaRepository chainSagas;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Test
    void gameplayCatalogIncludesPublicationsButPreservesClusterOwnership() throws IOException {
        var catalog =
                new ClassPathResource("operations/gameplay-tables.sql").getContentAsString(StandardCharsets.UTF_8);
        var commands = jdbcTemplate.queryForMap(catalog);
        assertThat(commands.values())
                .allSatisfy(command -> assertThat(command.toString())
                        .contains(".game_membership")
                        .doesNotContain(".simulation_", ".databasechangelog"));
        assertThat(commands.get("discard_sql").toString())
                .contains("outbox_record")
                .doesNotContain("outbox_instance", "outbox_partition");
    }

    @Test
    void cutoverRequiresACompleteDrainInBothDirections() throws IOException {
        var guard = new ClassPathResource("operations/relay-drained.sql").getContentAsString(StandardCharsets.UTF_8);
        jdbcTemplate.execute(guard);
        try {
            jdbcTemplate.execute("CREATE TABLE outbox_events(status text)");
            // Both index names must coexist in the same schema during a drained upgrade.
            jdbcTemplate.execute("CREATE INDEX ix_outbox_unfinished ON outbox_events(status)");
            assertThat(jdbcTemplate.queryForObject("""
                    SELECT tablename FROM pg_indexes WHERE schemaname = current_schema()
                    AND indexname = 'ix_outbox_record_unfinished'
                    """, String.class)).isEqualTo("outbox_record");
            jdbcTemplate.execute("CREATE TABLE outbox_delivery_claim(event_id uuid)");
            jdbcTemplate.update("INSERT INTO outbox_events VALUES ('PENDING')");
            assertThatThrownBy(() -> jdbcTemplate.execute(guard))
                    .rootCause()
                    .hasMessageContaining("Legacy publications");
            jdbcTemplate.update("UPDATE outbox_events SET status='SENT'");
            jdbcTemplate.update("INSERT INTO outbox_delivery_claim VALUES (gen_random_uuid())");
            assertThatThrownBy(() -> jdbcTemplate.execute(guard))
                    .rootCause()
                    .hasMessageContaining("Legacy delivery claims");
            jdbcTemplate.update("DELETE FROM outbox_delivery_claim");
            jdbcTemplate.execute(guard);
            jdbcTemplate.update("""
                    INSERT INTO outbox_record(id,status,record_key,record_type,payload,created_at,
                        failure_count,next_retry_at,partition_no,handler_id)
                    VALUES ('sample','FAILED','game','sample','{}',now(),4,now(),0,'sample')
                    """);
            assertThat(probe.pendingPublications()).isOne();
            assertThatThrownBy(() -> jdbcTemplate.execute(guard))
                    .rootCause()
                    .hasMessageContaining("Namastack publications");
            jdbcTemplate.update("UPDATE outbox_record SET status='COMPLETED', completed_at=now()");
            jdbcTemplate.execute(guard);
            assertThat(probe.pendingPublications()).isZero();
        } finally {
            jdbcTemplate.execute("DROP TABLE IF EXISTS outbox_delivery_claim, outbox_events");
        }
    }

    @Test
    void gameplayCleanupHandlesQuotedTableNames() {
        transactions().executeWithoutResult(status -> {
            jdbcTemplate.execute("CREATE TABLE \"gameplay \"\"fixture; --\" (value int)");
            jdbcTemplate.update("INSERT INTO \"gameplay \"\"fixture; --\" VALUES (1)");
            jdbcTemplate.execute("CREATE TABLE simulation_fixture (value int)");
            jdbcTemplate.update("INSERT INTO simulation_fixture VALUES (1)");
            assertThat(gameplayDiscard.isClean()).isFalse();
            gameplayDiscard.discardAll();
            assertThat(gameplayDiscard.isClean()).isTrue();
            assertThat(jdbcTemplate.queryForObject("SELECT value FROM simulation_fixture", Integer.class))
                    .isOne();
            status.setRollbackOnly();
        });
    }

    /** The probe and the single execution row describe the whole lane, so each test starts from an empty one. */
    @BeforeEach
    void emptyLane() {
        jdbcTemplate.execute("TRUNCATE TABLE simulation_seat, simulation_execution, simulation_clock_operation, "
                + "simulation_closed_execution, simulation_closed_game, simulation_event_fence, "
                + "game_membership, processed_events, paradox_resolution_phase, "
                + "weaver_publication, round_handoff, round_game_state, outbox_record");
    }

    @Override
    public TransactionOperations transactions() {
        return new TransactionTemplate(transactionManager);
    }

    @Override
    public AggregateSnapshotPort snapshots() {
        return snapshots;
    }

    @Override
    public CascadeCarryForwardPort carryForwards() {
        return carryForwards;
    }

    @Override
    public EraPlayersPort eraPlayers() {
        return eraPlayers;
    }

    @Override
    public EventStorePort eventStore() {
        return eventStore;
    }

    @Override
    public ExecutionProbe probe() {
        return probe;
    }

    @Override
    public ExecutionRepository probeExecutions() {
        return executions;
    }

    @Override
    public ProcessedEventPort probeProcessedEvents() {
        return processedEvents;
    }

    @Override
    public GameplayDiscard gameplayDiscard() {
        return gameplayDiscard;
    }

    @Override
    public GameMembershipPort gameplayMemberships() {
        return memberships;
    }

    @Override
    public ExecutionRepository gameplayExecutions() {
        return executions;
    }

    @Override
    public ParadoxResolutionPhaseRepository probePhases() {
        return phases;
    }

    @Override
    public FutureEventEraIndexPort eraIndex() {
        return eraIndex;
    }

    @Override
    public GameMembershipPort memberships() {
        return memberships;
    }

    @Override
    public ParadoxResolutionPhaseRepository phases() {
        return phases;
    }

    @Override
    public ProcessedEventPort processedEvents() {
        return processedEvents;
    }

    @Override
    public RoundActionBufferPort actionBuffer() {
        return actionBuffer;
    }

    @Override
    public ScanEntitlementPort scanEntitlements() {
        return scanEntitlements;
    }

    @Override
    public ExecutionRepository executions() {
        return executions;
    }

    @Override
    public ClockOperationRepository clockOperations() {
        return clockOperations;
    }

    @Override
    public EntropyDecisionRepository entropyDecisions() {
        return entropyDecisions;
    }

    @Autowired
    WeaverPublicationStore publicationStore;

    @Override
    public WeaverPublicationStore publications() {
        return publicationStore;
    }

    @Override
    public WeaverChainSagaRepository chainSagas() {
        return chainSagas;
    }
}
