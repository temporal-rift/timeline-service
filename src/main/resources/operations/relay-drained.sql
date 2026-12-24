DO $drain$
BEGIN
    IF EXISTS (SELECT 1 FROM outbox_record WHERE status <> 'COMPLETED') THEN
        RAISE EXCEPTION 'Namastack publications still outstanding';
    END IF;
END
$drain$;
