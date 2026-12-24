# Timeline publication and recovery

Initialize a fresh PostgreSQL schema with Liquibase. Spring Modulith schedules
each Timeline envelope in the mutation transaction. Namastack JDBC delivers
it using the game ID as the strict processing key. Consumers must deduplicate
by envelope ID because a broker acknowledgement can precede a crash.

## Start a release with a new event contract

Use an isolated fresh schema and empty event topics for a breaking contract
change. Before switching traffic, stop new games, let active games finish
on their original release and verify that no era is still open. Then pause
writers and timers, drain the outbox and check that all affected consumer
groups have caught up. Keep the original data intact. Stop the switch if
any of these checks fails.

Start Game, Read and Workbench with the matching Timeline contract before
enabling publication. Keep the producer, readers, topics and schema together
as one release when restoring service. Never replay incompatible records into
the new topics or point an earlier reader at the new stream.

Each era needs receipts for all three rounds. A retry skips settled rounds.
If a receipt is missing, keep the affected game isolated and recover its
consistent state from the original release. Never synthesize empty receipts.

## Verify personal objective credit

The era opening fixes the Activist's reference weight before Momentum.
At a clean draw the declared branch must remain eligible and gain at least
one grade-I Push over that reference. The Activist must also have moved it
with a personal Push or a Swing into that branch, including a reactive Push.
Measure movement against the phase opening after inversion, redirection,
multipliers and bounds. An ally's Amplify leaves ownership with the card
player. Thread, Mimic, Momentum and indirect redistribution grant no personal
campaign credit. Opposing effects can still erase the required final gain.

An Eraser qualifies only by removing the sole positive eligible leader
immediately before erasure on an event that reaches a clean draw. A tie,
blocked or cancelled play, infeasible removal or automatic repeat earns
no mark. An infeasible attempt restores the spend. The attempt remains
recorded and the round-two window stays closed.

The private phase history and the opening belong to the same era. Restore
them together. Only the resulting evaluations travel on the closure event.

## Drain before simulation cleanup

Pause writers and timers and finish active transactions. Save offsets and
this inventory outside the simulation before closing or resetting a context.

```sql
SELECT record_key, payload::jsonb->'headers'->>'eventId' AS event_id, status
FROM outbox_record ORDER BY record_key, created_at, id;
```

Run `operations/relay-drained.sql` with SQL errors treated as fatal. Pending,
in-flight, retrying and failed records prevent a drain. Recover failures
with the same key and envelope ID. Verify all expected IDs against committed
Kafka records or consumer receipts. Only close after reconciliation. Cleanup
deletes gameplay and publication records but retains partition ownership.

## Round recovery

Recover missing actions before replaying a parked close. Preserve original
envelope IDs. A restricted resolution request and public close may arrive in
either order. Check that the handoff settles once and that the emitted result
IDs match the era closure before advancing. Never synthesize missing evidence.

## Repairing rejected input

The repair preserves a recorded close and any resolution request. If a later round was waiting for
an earlier settlement, repair the failing round first, then retry the earlier delivery that rolled
back. The corrected input can settle against an existing close. A settled row cannot be repaired.

Before enabling objective games, verify that only trusted backend consumers can read
`timeline.events`. Its writing notifications include private coordinates. Restrict projections
to the named player and keep client principals off the broker topic.

If the saved plan itself is invalid, pause delivery for the affected game and have an authorized database operator inspect the pending coordinate and its PostgreSQL row revision (`xmin::text`). Run `abort-pending-plan.sql` with that game, era, round and revision in a transaction. Commit only on one updated row. On zero, recheck state. Replay the corrected restricted request with a fresh event ID and then retry the failed close. Never copy plans into public records or logs.
