-- Identifiers cannot be bind parameters. Quote each component at its source.
WITH gameplay AS (
    SELECT format('%I.%I', schemaname, tablename) AS qualified_name
    FROM pg_catalog.pg_tables
    WHERE schemaname = current_schema()
      AND tablename NOT LIKE 'simulation!_%' ESCAPE '!'
      AND tablename NOT LIKE 'databasechangelog%'
      AND tablename NOT IN ('outbox_instance', 'outbox_partition')
      AND tablename NOT IN ('outbox_events', 'outbox_delivery_claim')
)
SELECT 'SELECT NOT EXISTS (' ||
           string_agg('SELECT 1 FROM ' || qualified_name, ' UNION ALL ' ORDER BY qualified_name) ||
           ')' AS check_sql,
       'TRUNCATE TABLE ' ||
           string_agg(qualified_name, ', ' ORDER BY qualified_name) ||
           ' RESTART IDENTITY CASCADE' AS discard_sql
FROM gameplay
HAVING count(*) > 0
