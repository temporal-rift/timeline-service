-- Identifiers cannot be bind parameters. Quote each component at its source.
WITH gameplay AS (
    SELECT format('%I.%I', schemaname, tablename) AS qualified_name,
           tablename = 'outbox_delivery_claim' AS lock_last
    FROM pg_catalog.pg_tables
    WHERE schemaname = current_schema()
      AND tablename NOT LIKE 'simulation!_%' ESCAPE '!'
      AND tablename NOT LIKE 'databasechangelog%'
)
SELECT 'SELECT NOT EXISTS (' ||
           string_agg('SELECT 1 FROM ' || qualified_name, ' UNION ALL ' ORDER BY qualified_name) ||
           ')' AS check_sql,
       -- Match the relay's lock order by acquiring outbox events before delivery claims.
       'TRUNCATE TABLE ' ||
           string_agg(qualified_name, ', ' ORDER BY lock_last, qualified_name) ||
           ' RESTART IDENTITY CASCADE' AS discard_sql
FROM gameplay
HAVING count(*) > 0
