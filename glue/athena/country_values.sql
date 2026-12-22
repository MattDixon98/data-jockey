-- The raw values each country uses for going, surface, class and handicap: the input to a
-- mapping onto the UK/IRE scales. One row per country_code + value, over complete past races.
SELECT country_code, 'going' AS field, COALESCE(going, '(null)') AS value, COUNT(*) AS races
FROM data_jockey.races
WHERE snapshot = 'past' AND result_status = 'complete'
GROUP BY country_code, going
UNION ALL
SELECT country_code, 'surface', COALESCE(surface, '(null)'), COUNT(*)
FROM data_jockey.races
WHERE snapshot = 'past' AND result_status = 'complete'
GROUP BY country_code, surface
UNION ALL
SELECT country_code, 'race_class', COALESCE(CAST(race_class AS VARCHAR), '(null)'), COUNT(*)
FROM data_jockey.races
WHERE snapshot = 'past' AND result_status = 'complete'
GROUP BY country_code, race_class
UNION ALL
SELECT country_code, 'has_handicap', CAST(has_handicap AS VARCHAR), COUNT(*)
FROM data_jockey.races
WHERE snapshot = 'past' AND result_status = 'complete'
GROUP BY country_code, has_handicap
ORDER BY country_code, field, races DESC;
