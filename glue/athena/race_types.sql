-- Races (every country) whose race_type disagrees with the source's run_type for the same
-- race (from runners' previous_results, in horse_form). race_type takes the source's value
-- when its rows agree (build/races.py), so expected: only races whose form rows disagree
-- (type_count > 1, named by the rule) and the odd unusual value (one "JUMP" seen).
WITH source_types AS (
  SELECT race_id, MIN(run_type) AS run_type, COUNT(DISTINCT run_type) AS type_count
  FROM data_jockey.horse_form
  WHERE run_type IS NOT NULL
  GROUP BY race_id
)
SELECT r.country_code, r.race_date, r.race_time, r.name, r.race_type, s.run_type, s.type_count
FROM data_jockey.races r
JOIN source_types s ON s.race_id = r.race_id
WHERE (r.race_type IS DISTINCT FROM s.run_type OR s.type_count > 1)
ORDER BY r.race_date, r.race_time;
