# Timeline publication and recovery

Initialize a fresh PostgreSQL schema with Liquibase. Spring Modulith schedules
each Timeline envelope in the mutation transaction. Namastack JDBC delivers
it using the game ID as the strict processing key. Consumers must deduplicate
by envelope ID because a broker acknowledgement can precede a crash.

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
