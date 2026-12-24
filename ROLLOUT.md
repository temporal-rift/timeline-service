# Timeline relay cutover

Use a stop-and-start cutover in both directions. Keep creation limited to
legacy games until every API consumer has upgraded. Keep each simulation
context open through reconciliation. Closing a context deletes its gameplay
and queued publications. An empty queue after close cannot prove delivery.

## Switching publishers

The outgoing relay uses transactional producer IDs. The replacement uses Spring
Modulith 2.2.0 with Namastack JDBC 2.1.0, strict processing per game and Kafka
acknowledgements. A takeover can repeat an acknowledged event. Ensure every
consumer deduplicates by envelope ID in its mutation transaction. Confirm
that Game waits for the declared scoring facts and can recover parked records.
Keep the current publisher if those checks fail.

1. Pause ingress, consumers that initiate writes, automatic context cleanup
   and timer jobs. Let active transactions finish. Before closing anything,
   save broker offsets and an inventory of game keys and envelope IDs outside
   the simulation database. Use the outgoing publisher's query below.
   Leave only that publisher draining. Verify each expected ID against the
   committed Kafka records or durable consumer receipts for that game. Check
   first occurrences separately from duplicates. If the inventory is missing
   or any ID cannot be accounted for, keep the context open and stop here.
2. With the application schema selected, run `operations/relay-drained.sql`
   from the service resources with SQL errors treated as fatal. It checks
   legacy deliveries and claims as well as all unfinished Namastack records.
   Stop if any check fails. Keep the outgoing version available for recovery.
3. Stop every outgoing publisher and prevent restarts. Confirm no sends are
   in flight, recheck the drain and reconcile against the saved inventory.
   Only then close the outgoing contexts and verify none remain open.
   Start the new release with writers still paused. Open fresh contexts and
   verify end offsets on both topics before admitting input.
   Liquibase checks the initial drain before installing the JDBC schema.
   Keep legacy tables for rollback. Verify partition ownership, a zero
   checkpoint backlog and the absence of the old consumer members before
   resuming ingress. Check the game mode before the first close.
4. For rollback, repeat steps 1–3 with Namastack as the outgoing publisher.
   Preserve and reconcile its inventory before any context close or reset.
   Never start an old publisher while new records remain unfinished. If an
   attempt exhausted retries, repair the cause and recover the original record
   on the same release with its original key and event ID. Confirm the result
   at the consumer before resuming. Never discard work to clear a checkpoint.

Use the applicable inventory query before closing the context. Keep the
result with the broker offsets until the switch has been verified.

```sql
-- Legacy publisher
SELECT message_key, headers->>'eventId' AS event_id, status
FROM outbox_events ORDER BY message_key, seq;

-- Namastack publisher
SELECT record_key, payload::jsonb->'headers'->>'eventId' AS event_id, status
FROM outbox_record ORDER BY record_key, created_at, id;
```

Monitor `SELECT status, count(*) FROM outbox_record GROUP BY status`.
All states other than `COMPLETED` keep a checkpoint busy, including failed
records on other partitions. Retain the instance and partition tables during
simulation cleanup. No overlap between publisher generations is safe.

## Replay evidence on era closure

Deploy Game with support for timeline-event 7.13.0 first. Finish active eras
before switching Timeline writers. Keep one writer version active at a time.
Verify that all three round replays are committed before expecting evidence
on the first upgraded closure. A game with a pre-upgrade replay claim can
resume, but its partially observed era retains the legacy closure format.

Both direct and paradox closures carry the original envelope IDs in
`actionFactEventIds` for Annihilation and Corrupt and `mimicCopyEventIds`
for Mimic. Negative results count. Cancelled actions that emitted nothing
have no entry. Empty arrays attest to no results in a fully observed era.
The IDs are persisted with the game publication state in the replay transaction
and survive removal of delivered outbox records. Before reverting writers,
finish active eras, drain pending deliveries and keep the upgraded reader.

## Single-slot round recovery

Timeline records each close and resolution request for its game and era. It
replays closed rounds in ascending order and resolves only after all three
rounds have settled. A committed replay claim from an earlier release counts
as settlement. Frozen input remains exclusive to two-slot play.

If resolution waits on a parked close, recover the original action records
first and replay the missing close with its original identity. The pending
request resumes automatically. Verify settlement and a single era resolution
before retiring the era. Do not synthesize a replacement close or clear claims.

## Weaver state and scoring receipts

These steps apply to every game mode, including single-slot games. Before the first
revisioned publication, stop new games and finish active games on the outgoing writer.
Drain the relay and both consumer groups. Verify the baseline schemas include the
receipt and revision columns before replacing all Game and Read consumers.
Verify partition ownership and stop every old Timeline
writer before the new writer accepts input. A missing receipt list means legacy
scoring. An empty list certifies that the era has no scoring chain facts.

Keep a game on compatible writers and readers from its first revisioned event through
completion. For rollback, stop new games and finish **all** active games on the
compatible release before draining. Retain the publication state, scoring receipts
and projection revisions. Keep compatible readers for stored revisioned data.
Pausing publication alone does not make the older readers safe.

If an incompatible instance handled a live game, pause that game before closing or
scoring another era. Reconstruct the ordered envelope identities from authoritative
publication history for each game and era. Include additions, completions, breaks
and invalidations other than game-end cleanup. Compare every identity with Timeline's
receipt list and Game's fact rows, including additional receipts for repeated clears.
Verify that each scored era used the declared inputs exactly once. Rebuild affected
Read projections in isolation with fresh processing claims. Compare chain identity,
confirmed links, pending targets and connection revisions with authoritative state.
Restore compatible instances and resume only after the records agree. If history is
incomplete or an incorrect closure was already published, keep the game paused for
repair. Restarting or redelivering claimed events cannot recover missing identities.

## Rollback

For rollback, first stop new two-slot creation and let upgraded consumers finish every active two-slot game. Reconcile accepted rounds with settlement acknowledgements by game, era and round. If a mode or close was missed, restore mode first, then reissue the missing public close with a fresh envelope ID for the same coordinates. Redeliver missing frozen input only on its restricted channel. Verify settlement, no pending handoffs and a complete drain before following the same stop-and-start procedure.

## Repairing rejected input

The repair preserves a recorded close and any resolution request. If a later round was waiting for
an earlier settlement, repair the failing round first, then retry the earlier delivery that rolled
back. The corrected input can settle against an existing close. A settled row cannot be repaired.

Before enabling objective games, verify that only trusted backend consumers can read
`timeline.events`. Its writing notifications include private coordinates. Restrict projections
to the named player and keep client principals off the broker topic.

If the saved plan itself is invalid, pause delivery for the affected game and have an authorized database operator inspect the pending coordinate and its PostgreSQL row revision (`xmin::text`). Run `abort-pending-plan.sql` with that game, era, round and revision in a transaction. Commit only on one updated row. On zero, recheck state. Replay the corrected restricted request with a fresh event ID and then retry the failed close. Never copy plans into public records or logs.
