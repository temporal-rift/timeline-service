# Ordered publication pilot

**Retain the current timeline relay.** Spring Modulith with Namastack JDBC
admitted a stale send after takeover and reversed two events with identical
creation times. Either failure blocks adoption. Direct scheduling reproduced
the same takeover failure.

A publisher needs two independent guarantees. The database must identify the first
unconfirmed intent for a game even when timestamps tie. The broker must reject
a paused publisher after another worker has taken over. Checking a database
lease immediately before a send still leaves a pause between the check and I/O.

## Results

The pilot tests assert observations, including the two unsafe sequences.
A green run means the counterexamples were reproduced.

| Guarantee | Result | Observation |
| --- | --- | --- |
| Local atomicity | Pass | A command row and its single publication disappear together on rollback. Polling emits nothing through either registration path. |
| Independent progress | Pass | B1 reaches Kafka while A1 is delayed and A2 waits on the first poll. |
| Emission order on retry | **Fail** | A heap rewrite puts the updated A1 behind A2. With distinct times Kafka sees A1, A2. With equal times Kafka sees A2, A1. |
| Ownership transfer | **Fail** | The replacement completes A1 and A2. The paused worker resumes and Kafka sees A1, A2, A1 through both registration paths. |
| Fenced transport experiment | Pass for takeover only | Kafka rejects the old epoch with ProducerFencedException. The reader sees exactly A1, A2. |
| Lost completion | Pass | Losing the result after the broker acknowledges produces two copies with the same event ID on retry. |
| Pending work | Pass with a custom probe | A single queued, sending, delayed or exhausted record keeps the checkpoint busy. The count remains one even on a remotely assigned partition. |
| Timer boundary | Pass | Both persistent and in-memory probes go from one due timer to zero with no publications. The assembler changes from busy to drained. |
| Wire compatibility | Pass with mapping | The immutable fixture map initially changed the Kafka type header. Reconstructing the JSON object as the relay does matched topic, key, payload and every header for both registration paths. |

Namastack orders an incomplete key by creation time alone. Its head query
excludes strictly older rows, so equal times do not establish precedence.
The test uses PostgreSQL CLUSTER by failure count to expose one legal tie
order. Physical placement is not an emission sequence. A replacement needs
a durable sequence for both head selection and batch loading.

The scheduler snapshots partition ownership before dispatch. The test pauses
at the Kafka send, increments the persisted partition version and transfers
the assignment. A replacement processes both records before the old send
continues. The fenced experiment checks the persisted version after producer
initialization, then pauses at the same boundary. It uses explicit completion
updates to isolate broker behavior. Production adoption would still require
conditional completion and retry writes that reject obsolete owners, as well
as fencing, sequence-aware selection, message conversion and the pending probe.
Modulith's routing convenience does not supply these guarantees.

## Reproduction

Run these commands separately with Docker available.

```sh
mvn clean test -Dtest=OutboxOrderingTest,OutboxRelayTest,OutboxEventListenerTest,ExecutionCheckpointAssemblerTest,JpaPortContractTest,InMemoryPortContractTest
mvn clean test -Poutbox-pilot -Dtest=OutboxPilotTest
```

The second command adds test sources and test dependencies only. Use a clean
build when switching profiles. No production producer, schema or topic changes
are required. The baseline ran 99 tests and the pilot ran 12 cases, with zero
failures, errors or skips. The wire comparison uses a synthetic timeline fact
with all seven envelope headers and the real relay and producer converter.

The pilot uses Spring Boot and Spring Kafka 4.2.1, Kafka clients 4.4.0,
PostgreSQL JDBC 42.7.15, Testcontainers 2.0.5, Spring Modulith 2.2.0 and
Namastack JDBC 1.10.1. The containers run PostgreSQL 16 Alpine and a single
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

1. Rehearse on an isolated broker. Verify a stable per-game sequence, durable
   ownership checks, fencing and recovery from exhausted attempts first.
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
