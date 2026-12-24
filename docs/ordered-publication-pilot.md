# Ordered publication pilot

**Pilot baseline for Spring Modulith 2.2.0 with Namastack JDBC 2.1.0**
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

The [historical pilot](https://github.com/temporal-rift/timeline-service/pull/261)
compared the two registration paths and the previous fenced transport.
The service suite now exercises the production Spring Modulith path directly.
Run these commands with Docker available.

```sh
mvn dependency:tree "-Dincludes=io.namastack:*,org.springframework.modulith:*"
mvn clean verify -Dtest=ExecutionCheckpointAssemblerTest,InMemoryPortContractTest -Dit.test=OutboxPilotIT,JpaPortContractIT,AnnihilationResolvedIT,InMemoryRuntimeIT
```

The original baseline ran 99 tests. Check that the tree resolves
all Namastack modules to 2.1.0 through the imported BOM and all Modulith
modules to 2.2.0. The starter alone selects Namastack 1.10.1.
The wire comparison uses a synthetic timeline fact
with all seven envelope headers and the producer converter.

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

The previous relay polled every second, claimed up to 100 records per sweep
and recovered abandoned claims after two minutes. Namastack adds an instance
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

## Service integration

The service uses the Modulith recorder in the mutation transaction. Only
the durable Timeline envelope is externalized. A game ID selects the record
key and the Kafka key. The mapper reconstructs the JSON object and preserves
header iteration order because the Kafka converter encodes header types in
that order. The in-memory host retains its own transactional simulation sink.

The integration suite models a second writer one minute behind by moving
the second record's creation time back before polling. Both records have
committed. The broker sees A2 then A1. Strict processing orders visible
records by stored creation time and ID. It cannot infer causal order across
hosts from those fields. This experiment uses independent transactions.
Do not use timestamps alone as evidence that an era is complete.

Single-slot resolution now waits for all three round replays. Game checks the
specific result IDs declared at closure. On the recovery path, the replacement
relay's Annihilation result was parked while the closure reached Game. The
era remained unscored. Replaying the same result twice produced one three-point
credit, matching the previous relay. Block cutover if any other consumer needs
distinct events in a causal order that the writer does not enforce.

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
4. For rollback, follow the [cutover procedure](../ROLLOUT.md). If draining
   fails, keep ingress paused and recover outstanding deliveries on the
   outgoing version before switching. Never discard failed rows.
