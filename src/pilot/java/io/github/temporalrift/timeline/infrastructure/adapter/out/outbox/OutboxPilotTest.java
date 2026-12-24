package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.namastack.outbox.Outbox;
import io.namastack.outbox.OutboxProcessingScheduler;
import io.namastack.outbox.OutboxRecord;
import io.namastack.outbox.OutboxRecordRepository;
import io.namastack.outbox.processor.OutboxRecordProcessorChainInvoker;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.converter.ByteArrayJacksonJsonMessageConverter;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.modulith.events.EventExternalizationConfiguration;
import org.springframework.modulith.events.Externalized;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.TestcontainersConfiguration;
import io.github.temporalrift.timeline.application.query.ExecutionCheckpointAssembler;
import io.github.temporalrift.timeline.domain.execution.Execution;
import io.github.temporalrift.timeline.domain.execution.ExecutionContextTestData;
import io.github.temporalrift.timeline.domain.port.out.ExecutionProbe;
import io.github.temporalrift.timeline.domain.port.out.SourceWatermarks;

@ActiveProfiles("test")
@SpringBootTest(
        classes = {OutboxPilotTest.Pilot.class, TestcontainersConfiguration.class},
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
            "spring.cloud.config.enabled=false",
            "spring.data.jpa.repositories.enabled=false",
            "management.tracing.export.zipkin.enabled=false",
            "spring.modulith.events.externalization.mode=outbox",
            "namastack.outbox.multicaster.enabled=false",
            "namastack.outbox.processing.stop-on-first-failure=true",
            "namastack.outbox.polling.fixed.interval=1h",
            "namastack.outbox.instance.rebalance-interval=1h",
            "namastack.outbox.retry.max-retries=1",
            "namastack.outbox.retry.policy=fixed",
            "namastack.outbox.retry.fixed.delay=1h",
            "game.simulation.enabled=true"
        })
class OutboxPilotTest {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(
            excludeName = {
                "org.springframework.modulith.events.config.EventPublicationAutoConfiguration",
                "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration",
                "org.springframework.boot.liquibase.autoconfigure.LiquibaseAutoConfiguration"
            })
    @Import(ExecutionCheckpointAssembler.class)
    static class Pilot {
        @Bean
        EventExternalizationConfiguration routing() {
            return EventExternalizationConfiguration.externalizing()
                    .select(EventExternalizationConfiguration.annotatedAsExternalized())
                    .mapping(Fact.class, Fact::wireMessage)
                    .build();
        }

        @Bean
        DefaultKafkaProducerFactory<String, Object> producers(KafkaContainer kafka) {
            return new DefaultKafkaProducerFactory<>(Map.of(
                    "bootstrap.servers", kafka.getBootstrapServers(),
                    "key.serializer", StringSerializer.class,
                    "value.serializer", ByteArraySerializer.class));
        }

        @Bean
        KafkaTemplate<String, Object> kafkaTemplate(
                DefaultKafkaProducerFactory<String, Object> producers, JsonMapper mapper) {
            var template = new KafkaTemplate<>(producers);
            template.setMessageConverter(new ByteArrayJacksonJsonMessageConverter(mapper));
            return template;
        }

        @Bean
        SourceWatermarks watermarks() {
            return List::of;
        }

        @Bean
        ExecutionProbe probe(JdbcTemplate jdbc) {
            return new PublicationProbe(jdbc);
        }
    }

    record PublicationProbe(JdbcTemplate jdbc) implements ExecutionProbe {
        @Override
        public Observation observe(Instant now) {
            return new Observation(null, false, 0, null);
        }

        @Override
        public int pendingPublications() {
            return jdbc.queryForObject("select count(*) from outbox_record where status <> 'COMPLETED'", Integer.class);
        }
    }

    @Externalized("timeline.events::#{gameId()}")
    public record Fact(String gameId, String eventId, int ordinal) {
        // The relay reconstructs a JSON object before conversion. Kafka exposes its Java type in a header.
        Message<?> wireMessage() {
            return MessageBuilder.withPayload(new LinkedHashMap<>(Map.of("ordinal", ordinal)))
                    .copyHeaders(message().getHeaders())
                    .build();
        }

        Message<?> message() {
            return MessageBuilder.withPayload(Map.of("ordinal", ordinal))
                    .setHeader("gameId", gameId)
                    .setHeader("eventId", eventId)
                    .setHeader("eventType", "PilotFact")
                    .setHeader("aggregateType", "Timeline")
                    .setHeader("aggregateId", gameId)
                    .setHeader("version", 1)
                    .setHeader("occurredAt", "2026-01-01T00:00:00Z")
                    .build();
        }
    }

    private final String game = UUID.randomUUID().toString();
    private final Fact first = new Fact(game, UUID.randomUUID().toString(), 1);
    private final Fact second = new Fact(game, UUID.randomUUID().toString(), 2);

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    ApplicationEventPublisher events;

    @Autowired
    Outbox outbox;

    @Autowired
    OutboxRecordRepository records;

    @Autowired
    OutboxProcessingScheduler scheduler;

    @Autowired
    OutboxRecordProcessorChainInvoker processor;

    @Autowired
    ExecutionCheckpointAssembler checkpoints;

    @Autowired
    PostgreSQLContainer postgres;

    @Autowired
    KafkaContainer kafka;

    @Autowired
    JsonMapper mapper;

    @MockitoSpyBean(name = "kafkaTemplate")
    KafkaTemplate<String, Object> template;

    @BeforeEach
    void reset() {
        jdbc.execute("truncate outbox_record");
        jdbc.update(
                "update outbox_partition set instance_id = (select instance_id from outbox_instance) where instance_id = 'replacement'");
    }

    private void publish(boolean direct, Fact fact) {
        if (direct) {
            outbox.schedule(fact, fact.gameId());
        } else {
            events.publishEvent(fact);
        }
    }

    private void pending(int count) {
        var checkpoint = checkpoints.assemble(Execution.configure(ExecutionContextTestData.context("42")));
        assertThat(checkpoint.outboxPending()).isEqualTo(count);
        assertThat(checkpoint.drained()).isEqualTo(count == 0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rollbackDoesNotReachTheBroker(boolean direct) {
        jdbc.execute("create table if not exists pilot_command(id text primary key)");
        tx.executeWithoutResult(status -> {
            jdbc.update("insert into pilot_command values (?)", game);
            publish(direct, first);
            pending(1);
            status.setRollbackOnly();
        });
        scheduler.process();
        pending(0);
        assertThat(jdbc.queryForObject("select count(*) from pilot_command where id = ?", Integer.class, game))
                .isZero();
        assertThat(log().read(game)).isEmpty();
    }

    private PilotLog log() {
        return new PilotLog(kafka.getBootstrapServers());
    }

    @Test
    void checkpointCountsWorkEvenWhenAnotherInstanceOwnsEveryPartition() {
        tx.executeWithoutResult(status -> publish(false, first));
        int partitions = jdbc.update("update outbox_partition set instance_id = 'replacement', version = version + 1");
        assertThat(partitions).isPositive();
        for (int partition = 0; partition < partitions; partition++) {
            assertThat(jdbc.update("update outbox_record set partition_no = ?", partition))
                    .isOne();
            pending(1);
        }
    }

    @Test
    void activeDelayedAndExhaustedAttemptsAllKeepTheCheckpointBusy() {
        tx.executeWithoutResult(status -> publish(false, first));
        pending(1);
        var checked = new AtomicBoolean();
        doAnswer(invocation -> {
                    pending(1);
                    checked.set(true);
                    throw new IllegalStateException("broker unavailable");
                })
                .when(template)
                .send(any(Message.class));
        scheduler.process();
        assertThat(checked).isTrue();
        pending(1);
        assertThat(jdbc.queryForObject("select next_retry_at > now() from outbox_record", Boolean.class))
                .isTrue();
        scheduler.process();
        assertThat(records.findPendingRecords()).hasSize(1);
        makeDue();
        scheduler.process();
        assertThat(records.findFailedRecords()).hasSize(1);
        pending(1);
    }

    private void makeDue() {
        jdbc.update("update outbox_record set next_retry_at = now() - interval '1 second' where failure_count > 0");
    }

    @Test
    void acknowledgedButUnconfirmedDeliveryKeepsItsIdentity() {
        tx.executeWithoutResult(status -> publish(false, first));
        var lost = new AtomicBoolean();
        doAnswer(invocation -> {
                    var result = (CompletableFuture<?>) invocation.callRealMethod();
                    result.get(10, TimeUnit.SECONDS);
                    if (lost.compareAndSet(false, true)) {
                        throw new IllegalStateException("lost completion after acknowledgement");
                    }
                    return result;
                })
                .when(template)
                .send(any(Message.class));
        scheduler.process();
        pending(1);
        makeDue();
        scheduler.process();
        pending(0);
        assertThat(log().read(game))
                .extracting(PilotLog.Entry::eventId)
                .containsExactly(first.eventId(), first.eventId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lateDuplicateAfterTakeoverPreservesFirstOccurrences(boolean direct) {
        tx.executeWithoutResult(status -> publish(direct, first));
        var paused = new AtomicBoolean();
        doAnswer(invocation -> {
                    if (paused.compareAndSet(false, true)) {
                        tx.executeWithoutResult(status -> publish(direct, second));
                        transferPartition();
                        for (var row : records.findIncompleteRecordsByRecordKey(game)) {
                            processor.process(row);
                        }
                        pending(0);
                    }
                    return invocation.callRealMethod();
                })
                .when(template)
                .send(any(Message.class));
        scheduler.process();
        assertThat(paused).isTrue();
        var raw = log().read(game).stream().map(PilotLog.Entry::eventId).toList();
        assertThat(raw).containsExactly(first.eventId(), second.eventId(), first.eventId());
        assertThat(raw.stream().distinct().toList()).containsExactly(first.eventId(), second.eventId());
    }

    private void transferPartition() {
        assertThat(jdbc.update("""
                update outbox_partition set version = version + 1, instance_id = 'replacement'
                where partition_number = (select min(partition_no) from outbox_record)
                and instance_id is not null
                """)).isOne();
    }

    // Independent Spring instances and pools share only the database and broker.
    // The second writer has no polling trigger, so the first instance drives every poll.
    private ConfigurableApplicationContext secondWriter() {
        var settings = OutboxPilotTest.class.getAnnotation(SpringBootTest.class).properties();
        return new SpringApplicationBuilder(Pilot.class)
                .web(WebApplicationType.NONE)
                .profiles("test")
                .properties(settings)
                .initializers(context -> context.getBeanFactory().registerSingleton("kafkaContainer", kafka))
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.autoconfigure.exclude=io.namastack.outbox.config.OutboxCoreSchedulingAutoConfiguration");
    }

    @Test
    void pollingBetweenTwoWriterCommitsSeesOnlyTheCommittedSuccessor() {
        try (var peer = secondWriter()) {
            var peerTx = peer.getBean(TransactionTemplate.class);
            var peerJdbc = peer.getBean(JdbcTemplate.class);
            assertThat(peerJdbc.getDataSource()).isNotSameAs(jdbc.getDataSource());
            tx.executeWithoutResult(outer -> {
                publish(false, first);
                pending(1);
                CompletableFuture.runAsync(() -> {
                            peerTx.executeWithoutResult(inner -> {
                                assertThat(peerJdbc.queryForObject(
                                                "select count(*) from outbox_record where record_key = ?",
                                                Integer.class,
                                                game))
                                        .isZero();
                                peer.publishEvent(second);
                            });
                            scheduler.process();
                            assertThat(log().read(game))
                                    .extracting(PilotLog.Entry::eventId)
                                    .containsExactly(second.eventId());
                        })
                        .orTimeout(30, TimeUnit.SECONDS)
                        .join();
            });
            scheduler.process();
            pending(0);
            assertThat(log().read(game))
                    .extracting(PilotLog.Entry::eventId)
                    .containsExactly(second.eventId(), first.eventId());
        }
    }

    @Test
    void producerEpochFencesTheSameStaleAttempt() {
        tx.executeWithoutResult(status -> publish(false, first));
        var stale = records.findIncompleteRecordsByRecordKey(game).getFirst();
        long version = versionOf(stale);
        Executable takeover = () -> {
            tx.executeWithoutResult(status -> publish(false, second));
            transferPartition();
            for (var row : records.findIncompleteRecordsByRecordKey(game)) {
                fencedSend(row, versionOf(row), () -> {});
                assertThat(jdbc.update(
                                "update outbox_record set status = 'COMPLETED', completed_at = now() where id = ?",
                                row.getId()))
                        .isOne();
            }
        };
        var error = catchThrowable(() -> fencedSend(stale, version, takeover));
        assertThat(error instanceof ExecutionException ? error.getCause() : error)
                .isInstanceOf(ProducerFencedException.class);
        pending(0);
        assertThat(log().read(game))
                .extracting(PilotLog.Entry::eventId)
                .containsExactly(first.eventId(), second.eventId());
    }

    private long versionOf(OutboxRecord<?> row) {
        return jdbc.queryForObject(
                "select version from outbox_partition where partition_number = ?", Long.class, row.getPartition());
    }

    private void fencedSend(OutboxRecord<?> publication, long version, Executable afterCheck) throws Exception {
        var fact = (Fact) publication.getPayload();
        var row = OutboxEventEntity.pending(
                UUID.randomUUID(), OutboxMessages.TIMELINE_EVENTS_TOPIC, fact.gameId(), "{}", "{}", Instant.EPOCH);
        var delivery = new OutboxEventJpaRepository.Delivery(row, UUID.randomUUID());
        var repo = mock(OutboxEventJpaRepository.class);
        when(repo.owns(row.id(), delivery.token())).thenAnswer(invocation -> {
            assertThat(versionOf(publication)).isEqualTo(version);
            afterCheck.execute();
            return true;
        });
        var message = MessageBuilder.fromMessage(fact.wireMessage())
                .setHeader(KafkaHeaders.KEY, game)
                .build();
        assertThat(new FencedOutboxPublisher(template, repo).send(delivery, message))
                .isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retryPreservesEmissionOrderEvenWithEqualCreationTimes(boolean tied) {
        var other = new Fact(UUID.randomUUID().toString(), UUID.randomUUID().toString(), 1);
        tx.executeWithoutResult(status -> {
            publish(false, first);
            jdbc.update("update outbox_record set created_at = timestamp '2026-01-01' where record_key = ?", game);
            publish(false, second);
            publish(false, other);
            if (tied) {
                jdbc.update("update outbox_record set created_at = timestamp '2026-01-01' where record_key = ?", game);
            }
        });
        var queued = records.findIncompleteRecordsByRecordKey(game);
        assertThat(queued)
                .extracting(row -> ((Fact) row.getPayload()).eventId())
                .containsExactly(first.eventId(), second.eventId());
        assertThat(queued)
                .allSatisfy(row ->
                        assertThat(UUID.fromString(row.getId()).version()).isEqualTo(7));
        if (tied) {
            assertThat(queued.getFirst().getCreatedAt())
                    .isEqualTo(queued.getLast().getCreatedAt());
        }
        var failed = new AtomicBoolean();
        doAnswer(invocation -> {
                    Message<?> message = invocation.getArgument(0);
                    if (first.eventId().equals(message.getHeaders().get("eventId"))
                            && failed.compareAndSet(false, true)) {
                        throw new IllegalStateException("first attempt rejected");
                    }
                    return invocation.callRealMethod();
                })
                .when(template)
                .send(any(Message.class));
        scheduler.process();
        assertThat(failed).isTrue();
        pending(2);
        assertThat(log().read(other.gameId()))
                .extracting(PilotLog.Entry::eventId)
                .containsExactly(other.eventId());
        assertThat(log().read(game)).isEmpty();

        scheduler.process();
        assertThat(log().read(game)).isEmpty();
        makeDue();
        // A heap rewrite may put the untouched successor before the retried head.
        jdbc.execute("create index pilot_layout on outbox_record(failure_count)");
        jdbc.execute("cluster outbox_record using pilot_layout");
        jdbc.execute("drop index pilot_layout");
        scheduler.process();
        pending(0);
        assertThat(log().read(game))
                .extracting(PilotLog.Entry::eventId)
                .containsExactly(first.eventId(), second.eventId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void matchesRelayWireRecord(boolean direct) {
        var repo = mock(OutboxEventJpaRepository.class);
        var serialized = OutboxMessages.serialize(mapper, first.message());
        var row = OutboxEventEntity.pending(
                UUID.randomUUID(),
                OutboxMessages.TIMELINE_EVENTS_TOPIC,
                game,
                serialized.headers(),
                serialized.payload(),
                Instant.EPOCH);
        var delivery = new OutboxEventJpaRepository.Delivery(row, UUID.randomUUID());
        when(repo.claimNext()).thenReturn(Optional.of(delivery)).thenReturn(Optional.empty());
        when(repo.owns(row.id(), delivery.token())).thenReturn(true);
        when(repo.confirm(delivery)).thenReturn(true);
        new OutboxRelay(repo, new FencedOutboxPublisher(template, repo), mapper).relay();
        assertThat(log().read(game)).hasSize(1);
        tx.executeWithoutResult(status -> publish(direct, first));
        pending(1);
        assertThat(records.findIncompleteRecordsByRecordKey(game)).hasSize(1);
        scheduler.process();
        pending(0);
        var wire = log().read(game);
        assertThat(wire).hasSize(2);
        assertThat(wire.getLast()).isEqualTo(wire.getFirst());
    }
}
