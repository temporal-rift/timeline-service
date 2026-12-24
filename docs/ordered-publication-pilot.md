# Ordered publication pilot

**Advance Spring Modulith 2.2.0 with Namastack JDBC 2.1.0 to a cutover rehearsal.**
All 13 cases passed with no errors or skips. The stock path preserved
A1 then A2 through a tied timestamp and a retry.
A forced takeover still produced a late copy of A1. Keep the existing relay
in production until the consumer and recovery conditions below are verified.

## Results

A1 and A2 are distinct events for one game. B1 belongs to another game.
The tests compare original envelope IDs in Kafka, including every duplicate.
They separately check first occurrences by event ID. The fenced experiment
is a comparison with the existing transport. No custom sequence, publisher
fence or deduplicator runs in the Namastack path.

| Guarantee | Result | Observation |
| --- | --- | --- |
| Local atomicity | Pass | A command row and its single publication disappear together on rollback. Polling emits nothing through either registration path. |
| Independent progress | Pass | B1 reaches Kafka while A1 is delayed and A2 waits on the first poll. |
| Emission order on retry | Pass | A1 fails. B1 progresses. A2 stays blocked through another poll. After the retry becomes due and PostgreSQL rewrites the heap, Kafka sees A1, A2 for both distinct and identical timestamps. |
| Ownership transfer | Late duplicate | Both paths produce A1, A2, A1. The final A1 has the original envelope ID. First occurrences are A1, A2. The stricter raw sequence required by the existing relay still fails. |
| Concurrent writers | Visibility boundary | Writer 1 schedules A1 and holds its transaction open. Writer 2 commits A2. A poll sends A2 before A1 commits. The next poll sends A1. Both IDs are distinct. |
| Fenced transport experiment | Pass for takeover only | Kafka rejects the old epoch with ProducerFencedException. The reader sees exactly A1, A2. |
| Lost completion | Pass | Losing the result after the broker acknowledges produces two copies with the same event ID on retry. |
| Pending work | Pass with a custom probe | A single queued, sending, delayed or exhausted record keeps the checkpoint busy. The count remains one even on a remotely assigned partition. |
| Timer boundary | Prior baseline | Both persistent and in-memory probes go from one due timer to zero with no publications. The assembler changes from busy to drained. |
| Wire compatibility | Pass with mapping | The immutable fixture map initially changed the Kafka type header. Reconstructing the JSON object as the relay does matched topic, key, payload and every header for both registration paths. |

### What changed from 1.10.1

The [original pilot](https://github.com/temporal-rift/timeline-service/pull/259)
observed A2, A1 under tied timestamps. Version 2.1.0 orders by creation time
and record ID. The retry case schedules A1 and A2 sequentially in one local
transaction through Modulith, checks the stored UUIDv7 IDs and the tied
timestamps, then uses PostgreSQL CLUSTER by failure count to place the
successor ahead of the retried head physically. The delivery order survives
that rewrite. Strict processing is explicit and the routing key is gameId.

The scheduler snapshots partition ownership before dispatch. The test pauses
at the Kafka send, increments the persisted partition version and transfers
the assignment. A replacement processes both records before the old send
continues. The fenced experiment checks the persisted version after producer
initialization, then pauses at the same boundary. It uses explicit completion
updates to isolate broker behavior. The replacement uses the real processor
chain with a forced database assignment. The experiment does not run two autonomous rebalancing workers
or prove that every stale completion or failure write is harmless.

### Deciding which order matters

The concurrent case runs two Spring application contexts in one JVM with
separate connection pools and a shared PostgreSQL database and Kafka broker.
Only the first context polls. The second verifies it cannot see A1 before
publishing A2. Kafka sees A2, A1 in commit order, the reverse of scheduling
order. A record ID cannot order against a row invisible to the poller.
The case exercises overlapping transactions, not clock skew across hosts.

For facts that must be ordered in the business domain, verify that the
writers serialize the game mutation or the consumer waits for all required
facts. Check this especially for Corrupt, Mimic and Annihilation before
finalizing an era. A late copy of an already applied event can be suppressed
by its envelope ID. Two distinct facts require a different safeguard.
The first-occurrence assertion models deduplication without running Game or
Read. The complete existing relay contract still requires a raw A1, A2
sequence after takeover. Relaxing that requirement needs an explicit
decision supported by consumer evidence.

## Reproduction

Run these commands separately with Docker available.

```sh
mvn clean verify -Dtest=OutboxRelayTest,OutboxEventListenerTest,ExecutionCheckpointAssemblerTest,InMemoryPortContractTest -Dit.test=OutboxOrderingIT,JpaPortContractIT
mvn -Poutbox-pilot dependency:tree "-Dincludes=io.namastack:*,org.springframework.modulith:*"
mvn clean verify -Poutbox-pilot -Dit.test=OutboxPilotIT
```

The pilot profile adds test sources and test dependencies only. Use a clean
build when switching profiles. No production producer, schema or topic changes
are required. The original baseline ran 99 tests. Check that the tree resolves
all Namastack modules to 2.1.0 through the imported BOM and all Modulith
modules to 2.2.0. The starter alone selects Namastack 1.10.1.
The wire comparison uses a synthetic timeline fact
with all seven envelope headers and the real relay and producer converter.

The pilot uses Spring Boot and Spring Kafka 4.2.1, Kafka clients 4.4.0,
PostgreSQL JDBC 42.7.15, Testcontainers 2.0.5, Spring Modulith 2.2.0 and
Namastack JDBC 2.1.0. The containers run PostgreSQL 16 Alpine and a single
Apache Kafka 3.7.0 broker over plaintext. Both readers use `read_uncommitted`
and check positions against end offsets on every topic partition. This exposes
even a late uncommitted send. Producers use string keys and byte-array values
in the comparison. The original fencing regression uses string values.

Spring Modulith selects the fact, resolves its game key, schedules it
synchronously and maps it to a Spring message on delivery. The direct variant
calls `Outbox.schedule(fact, gameId)` instead. Both use the same JDBC processor
and Modulith Kafka handler to isolate the effect of registration. There is one
durable path per fact. A separate Modulith journal would introduce a second
recovery boundary.

The JDBC test excludes the registry auto-configuration. Its staleness monitor
requires an EventPublicationRegistry even in outbox mode. JPA repositories and
the application changelog are also outside this test context. Namastack
creates its own PostgreSQL tables.

## Recovery and operational cost

The stock handler can reuse the producer across sends. The fenced experiment
reuses the service's publisher with a partition-version check in place of
the lease check. A stable transactional ID per game requires a fresh epoch
before checking ownership. The takeover scenario opens and closes three
producers, initializes three epochs and commits two transactions. Every retry
adds another initialization, ownership read and transaction attempt. These
are operation counts, not a latency or throughput benchmark. Caching a producer
across owners would defeat the fence.

The current relay polls every second, claims up to 100 records per sweep
and recovers abandoned claims after two minutes. Namastack adds an instance
registry, heartbeats, partition assignment and rebalancing. The pilot forces
the ownership transfer in PostgreSQL and runs the replacement through the
same processor chain. It does not measure cluster failure detection time.

The test drives polls explicitly and brings a retry due by changing its
deadline. The one-hour poll, rebalance and fixed retry intervals keep background
work out of the interleaving. One retry allows two attempts. Exhaustion needs
an alert and operator replay with the same identity. The probe counts every
row except completed rows across all partitions, including failed rows. A
poll of ready keys would miss delayed work. Counting retained history needs
an appropriate index or completed-row cleanup at scale.

A broker acknowledgement can precede a process failure. Consumers must claim
the original event ID per logical consumer in the transaction applying the
effect. Game session and read ingestion already check these claims. Duplicate
suppression cannot repair an inverted pair of different events.

## Cutover and rollback prerequisites

1. Rehearse on an isolated broker. Verify that every consumer claims the
   original event ID atomically with its effects, including after failover.
   Check retry exhaustion, stale worker writes and checkpoint accuracy.
   If a raw duplicate is unacceptable, retain fencing for that requirement.
2. Pause command and event ingress and timer writers. Capture per-game counts,
   ordered event IDs and broker offsets. Let the old relay drain. Resolve
   expired claims and reconcile accepted IDs with broker records, separating
   retries from unique deliveries. Abort on gaps or nonzero pending work.
3. Stop all old publishers, fence paused instances and revoke their ability to
   restart. Switch the writer and relay together while ingress remains paused.
   Check the empty backlog, then resume gradually and reconcile again.
4. To reverse, pause writers again. Drain and fence the candidate before
   restoring the old writer. If draining is impossible, stop both publishers,
   preserve the source rows and transactionally import outstanding intents
   into the old queue in original sequence with unchanged IDs and wire data.
   Reconcile the import by ID before enabling only the old relay. Keep ingress
   paused if order or completeness cannot be proved. Never discard failed rows.
