# Timeline relay cutover

Use a stop-and-start cutover in both directions. Keep creation limited to legacy games until every API consumer has upgraded. Pause ingress, finish every open execution and close its context on the current release. Do not resume a context that captured only the public topic. Verify no open contexts remain. After upgrade, open fresh contexts and verify end offsets for both existing topics before admitting input.

Drain publications on the outgoing release. Verify zero unfinished outbox rows, zero active claims where the claim table exists, no in-flight broker sends and no unresolved failed deliveries. Stop every outgoing relay and listener, verify the old consumer members have left and recheck the drain before starting any replacement. Do not overlap relay generations even for legacy games. Kafka must support transactions and permit the relay to use its game-scoped transactional IDs. Only enable two-slot creation after every partition belongs to upgraded consumers. Confirm mode selection before the first close.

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
