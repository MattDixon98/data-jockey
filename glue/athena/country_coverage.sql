-- How usable each country's results are for the model: one row per country_code,
-- over complete past races, most races first. Shares are 0-1.
--   sp_races           every runner has a starting price
--   avg_sp_book        sum of 1/SP per race, averaged (about 1.1-1.4 = a real bookmaker market)
--   fav_win_rate       share of races the SP favourite won (UK is about 0.33)
--   full_position_races  every runner that finished has a position
-- Runner shares are over runners (status RUNNER) in those races.
WITH past_races AS (
  SELECT race_id, country_code, course_id, race_class, race_type, going_shortcode,
    distance_yards, standard_time_seconds, has_handicap
  FROM data_jockey.races
  WHERE snapshot = 'past' AND result_status = 'complete'
),
first_form AS (
  SELECT horse_id, MIN(race_date) AS first_form_date
  FROM data_jockey.horse_form
  GROUP BY horse_id
),
rides AS (
  SELECT r.race_id, r.race_date, r.horse_id, r.odds_decimal, r.favourite, r.finish_position,
    r.non_finisher_reason, r.official_rating, r.weight_lbs, r.draw, r.beaten_lengths,
    r.speed_figure, r.lifetime_runs, r.jockey_id,
    f.first_form_date < r.race_date AS has_prior_form
  FROM data_jockey.runners r
  JOIN past_races p ON p.race_id = r.race_id
  LEFT JOIN first_form f ON f.horse_id = r.horse_id
  WHERE r.status = 'RUNNER'
),
per_race AS (
  SELECT race_id,
    COUNT(*) AS runner_count,
    COUNT(odds_decimal) AS priced,
    SUM(1 / odds_decimal) AS sp_book,
    COUNT(CASE WHEN finish_position IS NOT NULL OR non_finisher_reason IS NOT NULL THEN 1 END) AS accounted,
    MAX(CASE WHEN favourite IN ('f', 'j', 'c') AND finish_position = 1 THEN 1 ELSE 0 END) AS fav_won,
    MAX(CASE WHEN favourite IS NOT NULL THEN 1 ELSE 0 END) AS has_fav
  FROM rides
  GROUP BY race_id
),
race_stats AS (
  SELECT p.country_code,
    COUNT(*) AS races,
    COUNT(DISTINCT p.course_id) AS courses,
    AVG(pr.runner_count) AS avg_field,
    AVG(CASE WHEN pr.priced = pr.runner_count THEN 1.0 ELSE 0 END) AS sp_races,
    AVG(CASE WHEN pr.priced = pr.runner_count THEN pr.sp_book END) AS avg_sp_book,
    SUM(pr.fav_won) * 1.0 / NULLIF(SUM(pr.has_fav), 0) AS fav_win_rate,
    AVG(CASE WHEN pr.accounted = pr.runner_count THEN 1.0 ELSE 0 END) AS full_position_races,
    COUNT(p.race_class) * 1.0 / COUNT(*) AS has_class,
    COUNT(p.race_type) * 1.0 / COUNT(*) AS has_race_type,
    COUNT(p.going_shortcode) * 1.0 / COUNT(*) AS has_going,
    COUNT(p.distance_yards) * 1.0 / COUNT(*) AS has_distance,
    COUNT(p.standard_time_seconds) * 1.0 / COUNT(*) AS has_standard_time,
    AVG(CASE WHEN p.has_handicap THEN 1.0 ELSE 0 END) AS handicaps
  FROM past_races p
  JOIN per_race pr ON pr.race_id = p.race_id
  GROUP BY p.country_code
),
runner_stats AS (
  SELECT p.country_code,
    COUNT(*) AS runners,
    COUNT(r.official_rating) * 1.0 / COUNT(*) AS has_rating,
    COUNT(r.weight_lbs) * 1.0 / COUNT(*) AS has_weight,
    COUNT(r.draw) * 1.0 / COUNT(*) AS has_draw,
    COUNT(r.beaten_lengths) * 1.0 / COUNT(*) AS has_beaten_lengths,
    COUNT(r.speed_figure) * 1.0 / COUNT(*) AS has_speed_figure,
    COUNT(r.lifetime_runs) * 1.0 / COUNT(*) AS has_lifetime_stats,
    COUNT(r.jockey_id) * 1.0 / COUNT(*) AS has_jockey,
    AVG(CASE WHEN r.has_prior_form THEN 1.0 ELSE 0 END) AS has_prior_form
  FROM rides r
  JOIN past_races p ON p.race_id = r.race_id
  GROUP BY p.country_code
)
SELECT rs.country_code, rs.races, rs.courses, nr.runners,
  ROUND(rs.avg_field, 1) AS avg_field,
  ROUND(rs.sp_races, 2) AS sp_races,
  ROUND(rs.avg_sp_book, 2) AS avg_sp_book,
  ROUND(rs.fav_win_rate, 2) AS fav_win_rate,
  ROUND(rs.full_position_races, 2) AS full_position_races,
  ROUND(rs.has_class, 2) AS has_class,
  ROUND(rs.has_race_type, 2) AS has_race_type,
  ROUND(rs.has_going, 2) AS has_going,
  ROUND(rs.has_distance, 2) AS has_distance,
  ROUND(rs.has_standard_time, 2) AS has_standard_time,
  ROUND(rs.handicaps, 2) AS handicaps,
  ROUND(nr.has_rating, 2) AS has_rating,
  ROUND(nr.has_weight, 2) AS has_weight,
  ROUND(nr.has_draw, 2) AS has_draw,
  ROUND(nr.has_beaten_lengths, 2) AS has_beaten_lengths,
  ROUND(nr.has_speed_figure, 2) AS has_speed_figure,
  ROUND(nr.has_lifetime_stats, 2) AS has_lifetime_stats,
  ROUND(nr.has_jockey, 2) AS has_jockey,
  ROUND(nr.has_prior_form, 2) AS has_prior_form
FROM race_stats rs
JOIN runner_stats nr ON nr.country_code = rs.country_code
ORDER BY rs.races DESC;
