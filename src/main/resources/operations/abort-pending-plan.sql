-- Operator-only repair. Pause delivery and capture xmin::text for this coordinate without exporting state.
-- Require exactly one updated row. A zero count means the state changed or no pending plan exists.
-- Resume with corrected restricted input under a new envelope ID, then retry the failed close.
UPDATE round_handoff
SET state = CAST(jsonb_set(CAST(state AS jsonb), '{input}', 'null'::jsonb) AS text)
WHERE game_id = :gameId AND era_number = :era AND round_number = :round
  AND CAST(xmin AS text) = :revision
  AND CAST(state AS jsonb) ->> 'settled' = 'false'
  AND CAST(state AS jsonb) ->> 'closed' = 'false'
  AND jsonb_typeof(CAST(state AS jsonb) -> 'input') = 'object'
