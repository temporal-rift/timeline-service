-- Run only after quiescing writers. A missing table is normal on a fresh install.
DO $drain$
BEGIN
    IF to_regclass('outbox_events') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM outbox_events WHERE status <> 'SENT') THEN
            RAISE EXCEPTION 'Legacy publications still outstanding';
        END IF;
    END IF;
    IF to_regclass('outbox_delivery_claim') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM outbox_delivery_claim) THEN
            RAISE EXCEPTION 'Legacy delivery claims still outstanding';
        END IF;
    END IF;
    IF to_regclass('outbox_record') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM outbox_record WHERE status <> 'COMPLETED') THEN
            RAISE EXCEPTION 'Namastack publications still outstanding';
        END IF;
    END IF;
END
$drain$;
