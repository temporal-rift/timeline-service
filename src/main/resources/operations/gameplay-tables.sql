-- PostgreSQL quotes both identifiers. Lock outbox events before claims, as the relay does.
SELECT format('%I.%I', schemaname, tablename)
FROM pg_tables
WHERE schemaname = current_schema()
  AND tablename NOT LIKE 'simulation!_%' ESCAPE '!'
  AND tablename NOT LIKE 'databasechangelog%'
ORDER BY tablename = 'outbox_delivery_claim', tablename
