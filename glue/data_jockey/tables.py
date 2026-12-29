"""Clean Iceberg table definitions.

One DDL statement per table, with `{db}` standing in for the fully qualified
database (e.g. `glue_catalog.data_jockey`). The job creates these explicitly
rather than letting Spark or a Glue crawler infer them, so column names and
types stay stable from run to run.

Conventions:
- ids are the source's own ids, stored as BIGINT.
- Raw strings that get converted keep their raw column alongside the
  converted one (`distance` + `distance_yards`, `odds` + `odds_decimal`), which
  makes bad conversions easy to spot in Athena.
- Empty strings and the source's "unknown" markers (`0-0` weight, position 0)
  become NULL.
- Fact tables are partitioned by month(race_date): a day is only ~100 races /
  ~1,000 runners, so daily partitions would just make lots of tiny files.
- `country_code` is kept on races so the UK/Ireland filter is one WHERE clause:
  country_code IN ('ENG', 'Scot', 'Wale', 'Nort', 'Eire'). The crawl also
  covers France, the USA, Hong Kong, South Africa, the UAE etc.; those rows are
  kept in the clean tables and filtered out by the model and website.
- Only races with result_status = 'complete' have trustworthy finishing
  positions.
- Races and runners include upcoming races, from the most trusted snapshot
  crawled so far (past > today > t-1 > t-2 > t-3), named in `snapshot`.
  Results (finish_position, non_finisher_reason, winning_time) are only ever
  filled from past.
- New columns go at the end of a table's DDL, so an existing table can be
  brought up to date with ALTER TABLE ... ADD COLUMNS (the job's CREATE TABLE IF
  NOT EXISTS never changes a table that already exists).
"""

import re

TABLES: dict[str, str] = {
  "courses": """
      CREATE TABLE IF NOT EXISTS {db}.courses (
          course_id       BIGINT,
          name            STRING,
          shortcode       STRING  COMMENT 'e.g. PUN; from the racecard',
          country_code    STRING  COMMENT 'Source short_name: ENG, Eire, Wale, FR, USA...',
          country_name    STRING,
          feed_source     STRING  COMMENT 'TV feed: RUK, ATR or NULL'
      ) USING iceberg
  """,
  "meetings": """
      CREATE TABLE IF NOT EXISTS {db}.meetings (
          meeting_id      BIGINT,
          meeting_date    DATE,
          course_id       BIGINT,
          going           STRING,
          surface_summary STRING  COMMENT 'e.g. "Dirt, Turf"',
          weather         STRING
      ) USING iceberg
  """,
  "races": """
      CREATE TABLE IF NOT EXISTS {db}.races (
          race_id                 BIGINT,
          meeting_id              BIGINT,
          course_id               BIGINT,
          country_code            STRING,
          race_date               DATE,
          race_time               STRING  COMMENT 'Scheduled local time, HH:MM',
          off_time                STRING  COMMENT 'Actual off, HH:MM:SS',
          name                    STRING,
          race_class              INT     COMMENT 'NULL when unclassified (most non-UK races)',
          age_band                STRING,
          surface                 STRING  COMMENT 'TURF, DIRT, SAND, FIBRESAND, POLYTRACK',
          distance                STRING  COMMENT 'Raw, e.g. 1m 4f 148y',
          distance_yards          INT,
          going                   STRING,
          going_shortcode         STRING,
          has_handicap            BOOLEAN,
          race_stage              STRING  COMMENT 'Raw: WEIGHEDIN, RESULT, ABANDONED, RACEVOID, DORMANT...',
          result_status           STRING  COMMENT 'complete, abandoned, or incomplete (crawled before the result)',
          ride_count              INT     COMMENT 'Declared runners, including non-runners',
          placed_count            INT     COMMENT 'Places paid',
          winning_time            STRING  COMMENT 'Raw, e.g. 1m 45.20s',
          winning_time_seconds    DOUBLE,
          book_percentage         DOUBLE  COMMENT 'On-course overround',
          betting_forecast        STRING  COMMENT 'Race-morning forecast line, from the latest pre-race crawl; NULL if never crawled before the race',
          verdict                 STRING  COMMENT 'Racecard verdict, HTML stripped',
          snapshot                STRING  COMMENT 'Crawl the row is from: past, today, t-1, t-2 or t-3',
          race_type               STRING  COMMENT 'FLAT, HURDLE, CHASE, N_H_FLAT or TROT (French trotting), from the race name',
          standard_time_seconds   DOUBLE  COMMENT 'Median winning time over this course, surface, race type and distance in earlier months; NULL with under 10 races',
          going_allowance         DOUBLE  COMMENT 'Seconds per furlong the meeting ran slower than standard (< 0 = faster), median of its races; NULL with under 3 or a time 20%+ off standard'
      ) USING iceberg
      PARTITIONED BY (months(race_date))
  """,
  "runners": """
      CREATE TABLE IF NOT EXISTS {db}.runners (
          ride_id                 BIGINT,
          race_id                 BIGINT,
          race_date               DATE,
          horse_id                BIGINT,
          jockey_id               BIGINT,
          trainer_id              BIGINT,
          owner_name              STRING  COMMENT 'Owners have no id in the source',
          cloth_number            INT,
          draw                    INT,
          status                  STRING  COMMENT 'RUNNER, NONRUNNER or WITHDRAWN',
          finish_position         INT     COMMENT 'Official (amended) placing; NULL if not recorded or did not finish',
          non_finisher_reason     STRING  COMMENT 'PulledUp, Fell, UnseatedRider, RanOut, BroughtDown...',
          horse_age               INT,
          weight                  STRING  COMMENT 'Raw st-lb, e.g. 8-12',
          weight_lbs              INT     COMMENT 'NULL when the source gives 0-0',
          official_rating         INT,
          odds                    STRING  COMMENT 'As given, e.g. 9/2: starting price from past, latest forecast price before that',
          odds_decimal            DOUBLE,
          favourite               STRING  COMMENT 'f = favourite, j = joint, c = co-favourite',
          headgear                STRING  COMMENT 'Symbols, e.g. "b,t"; first-time-ness is in insights',
          days_since_last_run     INT,
          lifetime_runs           INT,
          lifetime_wins           INT,
          lifetime_places         INT,
          insights                ARRAY<STRING>  COMMENT 'e.g. HOT_JOCKEY, FIRST_TIME_HOOD',
          snapshot                STRING  COMMENT 'Crawl the row is from: past, today, t-1, t-2 or t-3',
          finish_distance         STRING  COMMENT 'Raw distance to the finisher in front, e.g. nk, 1 ¾; NULL for the winner',
          beaten_lengths          DOUBLE  COMMENT 'Lengths behind the first past the post (sum of the gaps above, line order); NULL if a gap is missing',
          ride_description        STRING  COMMENT 'In-running comment, e.g. Slowly away, hampered 2f out, kept on',
          speed_figure            DOUBLE  COMMENT 'Weight carried minus lb slower than standard (after the going allowance) minus lb beaten; higher = better, flat and jumps on different scales'
      ) USING iceberg
      PARTITIONED BY (months(race_date))
  """,
  "horses": """
      CREATE TABLE IF NOT EXISTS {db}.horses (
          horse_id        BIGINT,
          name            STRING,
          slug            STRING,
          sex             STRING  COMMENT 'g, f, m, c, h',
          foaled          DATE    COMMENT 'Often just 1 Jan of the birth year'
      ) USING iceberg
  """,
  "jockeys": """
      CREATE TABLE IF NOT EXISTS {db}.jockeys (
          jockey_id       BIGINT,
          name            STRING
      ) USING iceberg
  """,
  "trainers": """
      CREATE TABLE IF NOT EXISTS {db}.trainers (
          trainer_id      BIGINT,
          name            STRING,
          slug            STRING
      ) USING iceberg
  """,
  "prizes": """
      CREATE TABLE IF NOT EXISTS {db}.prizes (
          race_id         BIGINT,
          position        INT,
          amount          DECIMAL(12, 2),
          currency        STRING  COMMENT 'GBP, EUR, USD...'
      ) USING iceberg
  """,
  # Each runner's last few runs, from horse.previous_results. Reaches back
  # before the crawl started and covers races that were never crawled, so
  # it is the main source of form for the model. One row per horse per race;
  # the same run appears in many files, so the job keeps the latest copy.
  "horse_form": """
      CREATE TABLE IF NOT EXISTS {db}.horse_form (
          horse_id            BIGINT,
          race_id             BIGINT  COMMENT 'Joins to races when that race was crawled',
          race_date           DATE,
          race_time           STRING,
          course_name         STRING,
          course_shortcode    STRING,
          race_name           STRING,
          race_class          INT,
          run_type            STRING  COMMENT 'FLAT, HURDLE, CHASE, N_H_FLAT; often NULL abroad',
          distance            STRING,
          distance_yards      INT,
          going               STRING,
          going_shortcode     STRING,
          runner_count        INT,
          finish_position     INT,
          non_finisher_reason STRING,
          weight              STRING,
          weight_lbs          INT,
          official_rating     INT     COMMENT 'BHA rating at the time (source field bha)',
          odds                STRING,
          odds_decimal        DOUBLE,
          ride_description    STRING  COMMENT 'In-running comment'
      ) USING iceberg
      PARTITIONED BY (years(race_date))
  """,
  # Each runner's price at every crawl that had one, to show how the odds
  # moved up to the off: the forecast price at t-1 and today (occasionally
  # t-2), then the starting price from past. t-2/t-3 crawls rarely have prices.
  "odds_snapshots": """
      CREATE TABLE IF NOT EXISTS {db}.odds_snapshots (
          ride_id         BIGINT,
          race_id         BIGINT,
          race_date       DATE,
          horse_id        BIGINT,
          snapshot        STRING  COMMENT 't-N, today or past (past = starting price)',
          snapshot_rank   INT     COMMENT 'past 0, today 1, t-1 2...; sort descending for time order',
          status          STRING  COMMENT 'RUNNER, NONRUNNER or WITHDRAWN at that crawl',
          odds            STRING,
          odds_decimal    DOUBLE,
          favourite       STRING  COMMENT 'f = favourite, j = joint, c = co-favourite'
      ) USING iceberg
      PARTITIONED BY (months(race_date))
  """,
  # The on-course market from the past file (betting.historical_odds): every
  # price shown for a runner before the off, opening show first. The starting
  # price itself is runners.odds.
  "odds_history": """
      CREATE TABLE IF NOT EXISTS {db}.odds_history (
          ride_id         BIGINT,
          race_id         BIGINT,
          race_date       DATE,
          horse_id        BIGINT,
          seq             INT     COMMENT '1 = opening show, counting up to the last show before the off',
          odds            STRING,
          odds_decimal    DOUBLE
      ) USING iceberg
      PARTITIONED BY (months(race_date))
  """,
  # Model inputs for every UK/IRE runner at every snapshot, built only from
  # races before the race day (see build/runner_features/). Feature
  # columns are never NULL: gaps get a neutral value and a flag.
  "runner_features": """
      CREATE TABLE IF NOT EXISTS {db}.runner_features (
          ride_id             BIGINT,
          snapshot            STRING  COMMENT 't-N, today or past; past rows are the training data',
          snapshot_rank       INT,
          race_id             BIGINT,
          race_date           DATE,
          horse_id            BIGINT,
          jockey_id           BIGINT  COMMENT 'NULL until booked (t-3/t-2)',
          trainer_id          BIGINT,
          race_type           STRING,
          has_handicap        BOOLEAN COMMENT 'Weights set to even out ratings; FALSE if unknown',
          distance_band       STRING  COMMENT 'e.g. 9-11f',
          going_group         STRING  COMMENT 'FIRM, GOOD, GOOD_TO_SOFT, SOFT, HEAVY, STANDARD, DIRT_FAST, DIRT_WET; NULL if unknown',
          field_size          INT     COMMENT 'Runners at this snapshot',
          official_rating     INT,
          rating_diff         DOUBLE  COMMENT 'Rating minus the field average; 0 if unrated',
          is_unrated          BOOLEAN,
          rating_change       INT     COMMENT 'Rating minus the rating at the last known run of the same race type; 0 if unknown',
          weight_lbs          INT,
          weight_diff         DOUBLE  COMMENT 'Weight minus the field average; 0 if unknown',
          horse_runs          INT     COMMENT 'Known runs before the race (horse_form)',
          horse_wins          INT,
          horse_places        INT     COMMENT 'Top-3 finishes',
          horse_win_rate      DOUBLE  COMMENT 'Shrunk towards 10%',
          is_debut            BOOLEAN COMMENT 'No known runs',
          days_since_run      INT     COMMENT '0 on debut',
          last_form           DOUBLE  COMMENT 'Last run: 0 = won, 1 = last or did not finish; 0.5 if none',
          recent_form         DOUBLE  COMMENT 'Average form score over the last 3 runs; 0.5 if none',
          type_runs           INT     COMMENT 'Known runs of the same race type (flat, hurdle, chase, NH flat)',
          type_wins           INT,
          course_runs         INT,
          course_wins         INT,
          distance_runs       INT     COMMENT 'In the same distance band',
          distance_wins       INT,
          going_runs          INT     COMMENT 'In the same going group',
          going_wins          INT,
          has_jockey          BOOLEAN,
          jockey_rides        INT     COMMENT 'Rides in complete UK/IRE races before the race day',
          jockey_win_rate     DOUBLE  COMMENT 'Shrunk towards 10%; 10% when no jockey yet',
          trainer_runs        INT,
          trainer_win_rate    DOUBLE  COMMENT 'Shrunk towards 10%',
          finish_position     INT     COMMENT 'The label: past snapshot only, NULL before',
          field_rated         INT     COMMENT 'Rated runners at this snapshot (rating_diff is against their average)',
          code_runs           INT     COMMENT 'Known runs in the same code: flat, or jumps (hurdle, chase, NH flat)',
          code_last_form      DOUBLE  COMMENT 'last_form over runs in the same code only; 0.5 if none',
          code_recent_form    DOUBLE  COMMENT 'recent_form over the last 3 runs in the same code; 0.5 if none',
          switched_code       BOOLEAN COMMENT 'Last known run was in the other code (flat vs jumps); FALSE on debut',
          jockey_rides_14d    INT     COMMENT 'Rides in complete UK/IRE races in the 14 days before the race day',
          jockey_win_rate_14d DOUBLE  COMMENT 'Win rate over those rides, shrunk towards jockey_win_rate (10 rides)',
          jockey_rides_30d    INT,
          jockey_win_rate_30d DOUBLE,
          trainer_rides_14d   INT,
          trainer_win_rate_14d DOUBLE COMMENT 'Shrunk towards trainer_win_rate (10 runs)',
          trainer_rides_30d   INT,
          trainer_win_rate_30d DOUBLE,
          has_draw            BOOLEAN COMMENT 'Flat race and a stall is known at this snapshot (mostly race morning on)',
          draw_position       DOUBLE  COMMENT '-0.5 lowest stall to +0.5 highest in this field; 0 if no draw',
          draw_races          INT     COMMENT 'Earlier complete flat races at this course, surface and distance band',
          draw_bias           DOUBLE  COMMENT 'Change in form score from lowest to highest stall there, shrunk (20 races); 0 if none',
          first_time_headgear BOOLEAN COMMENT 'Source insight FIRST_TIME_* (race-morning file on; FALSE before)',
          wind_surgery        BOOLEAN COMMENT 'Source insight WIND_SURGERY_SINCE_LAST_RUN',
          ahead_of_handicapper BOOLEAN COMMENT 'Source insight AHEAD_OF_THE_HANDICAPPER',
          hot_jockey          BOOLEAN COMMENT 'Source insight HOT_JOCKEY',
          hot_trainer         BOOLEAN COMMENT 'Source insight HOT_TRAINER',
          travellers_check    BOOLEAN COMMENT 'Source insight TRAVELLERS_CHECK',
          has_lifetime_stats  BOOLEAN COMMENT 'The source sent career counts for this ride',
          lifetime_runs       INT     COMMENT 'Career runs before the race (source counts; past rows minus the race); horse_runs if none',
          lifetime_wins       INT,
          lifetime_win_rate   DOUBLE  COMMENT 'Shrunk towards 10% (3 runs of prior)',
          has_beaten_lengths  BOOLEAN COMMENT 'A known run has a beaten distance (our own crawled results only)',
          last_beaten_lengths DOUBLE  COMMENT 'Lengths behind the winner on the last run with one, capped at 30 (non-finisher = 30); 8 if none',
          recent_beaten_lengths DOUBLE COMMENT 'Average of that over the last 3 runs (those with one); 8 if none',
          last_trouble        BOOLEAN COMMENT 'The comment on its last run with one reports bad luck (hampered, short of room, slowly away...)',
          recent_trouble_runs INT     COMMENT 'How many of its last 3 runs had trouble in running',
          has_sp_history      BOOLEAN COMMENT 'A known run has an SP',
          last_sp_prob        DOUBLE  COMMENT '1 / SP at its last run with one (margin left in); 0.1 if none',
          recent_sp_prob      DOUBLE  COMMENT 'Average of that over its last 3 runs; 0.1 if none',
          has_class_change    BOOLEAN COMMENT 'Both this race and its last classified run have a class',
          class_drop          INT     COMMENT 'This race class minus its last run class (class 1 = top): > 0 = down in class; 0 if unknown',
          has_winning_mark    BOOLEAN COMMENT 'It has won in this race type with a rating, and is rated now',
          winning_mark_gap    INT     COMMENT 'Rating at its last win in this race type minus its rating now (lb): > 0 = below a winning mark; 0 if unknown',
          has_speed_figure    BOOLEAN COMMENT 'A known run in this code (flat/jumps) has a speed figure',
          best_speed_figure   DOUBLE  COMMENT 'Best speed figure of its last 3 runs in this code; NULL if none',
          speed_diff          DOUBLE  COMMENT 'best_speed_figure minus the field average of those with one (lb); 0 if none',
          last_speed_diff     DOUBLE  COMMENT 'Its last speed figure in this code minus the field average of those (lb); 0 if none',
          has_run_style       BOOLEAN COMMENT 'A comment on one of its last 3 runs says where it raced early',
          recent_run_style    DOUBLE  COMMENT 'Average early position over its last 3 runs with one: 1 led, 2 prominent, 3 mid-division, 4 rear; 2.5 if none',
          led_share           DOUBLE  COMMENT 'Share of those runs it led from the start; 0.11 if none',
          other_leaders       DOUBLE  COMMENT 'Sum of led_share over the rest of the field: about how many others will want to lead',
          has_last_own_run    BOOLEAN COMMENT 'Its last run is one of our own results (trainer, jockey and headgear known)',
          trainer_changed     BOOLEAN COMMENT 'A different trainer from its last run (a new stable)',
          jockey_changed      BOOLEAN COMMENT 'A different jockey from its last run',
          headgear_on         BOOLEAN COMMENT 'Headgear now, none at its last run',
          headgear_off        BOOLEAN COMMENT 'No headgear now, some at its last run',
          headgear_changed    BOOLEAN COMMENT 'Headgear different from its last run (incl. on and off)',
          jockey_upgrade      DOUBLE  COMMENT 'Jockey win rate minus the last run jockey rate as of today; 0 if the same jockey',
          trainer_upgrade     DOUBLE  COMMENT 'Trainer win rate minus the last run trainer rate as of today; 0 if the same trainer',
          prize_level         DOUBLE  COMMENT 'ln(winner prize / median winner prize for its area and year): class from prize money; NULL if none',
          has_prize_change    BOOLEAN COMMENT 'This race and its last run with one both have a prize_level',
          prize_drop          DOUBLE  COMMENT 'Last run prize_level minus this race: > 0 = down in grade; 0 if unknown',
          region              STRING  COMMENT 'UK_IRE or USA: each region has its own model'
      ) USING iceberg
      PARTITIONED BY (months(race_date))
  """,
  # Our own fair win odds for every runner_features row, from the model
  # JSON the training job publishes (see build/model_odds.py). Each race is
  # priced by the newest model trained only on earlier races.
  "model_odds": """
      CREATE TABLE IF NOT EXISTS {db}.model_odds (
          ride_id             BIGINT,
          snapshot            STRING  COMMENT 't-N, today or past',
          snapshot_rank       INT,
          race_id             BIGINT,
          race_date           DATE,
          horse_id            BIGINT,
          model_version       STRING  COMMENT 'Which weights priced this row, e.g. 2026-11-13',
          in_sample           BOOLEAN COMMENT 'The model was trained on this race; leave out of the scorecard',
          score               DOUBLE  COMMENT 'Weighted sum of the standardised inputs, before the softmax',
          model_prob          DOUBLE  COMMENT 'Win probability; sums to 1 per race and snapshot',
          model_odds_decimal  DOUBLE  COMMENT '1 / model_prob (stake included)',
          model_odds          STRING  COMMENT 'Nearest standard bookmaker price, e.g. 10/3, Evens',
          model_rank          INT     COMMENT '1 = our favourite in the race at this snapshot',
          field_size          INT     COMMENT 'Runners the probability is shared across',
          region              STRING  COMMENT 'UK_IRE or USA: the region whose model priced it',
          places              INT     COMMENT 'Places paid under standard each-way terms: 2 for 5-7 runners, 3 for 8+, 4 in a 16+ runner handicap; NULL under 5',
          place_prob          DOUBLE  COMMENT 'Chance of finishing in the first `places` (Harville, from model_prob); sums to places per race and snapshot'
      ) USING iceberg
      PARTITIONED BY (months(race_date))
  """,
  # Our probability next to the market's (SP for past rows, the forecast price
  # for t-1/today), margin removed with Shin's method, and the undervalued flag
  # (see build/model_value.py). Only races fully priced at that snapshot.
  "model_value": """
      CREATE TABLE IF NOT EXISTS {db}.model_value (
          ride_id             BIGINT,
          snapshot            STRING  COMMENT 't-N, today or past',
          snapshot_rank       INT,
          race_id             BIGINT,
          race_date           DATE,
          horse_id            BIGINT,
          model_version       STRING,
          in_sample           BOOLEAN COMMENT 'The model was trained on this race; leave out of the scorecard',
          model_prob          DOUBLE,
          model_odds          STRING,
          market              STRING  COMMENT 'SP (past) or forecast (t-1, today)',
          market_odds         STRING  COMMENT 'As quoted, e.g. 9/2',
          market_odds_decimal DOUBLE,
          market_prob         DOUBLE  COMMENT 'Margin removed (Shin); sums to 1 per race and snapshot',
          book_percentage     DOUBLE  COMMENT 'Sum of 1/odds x 100 before the margin came off, e.g. 118',
          edge                DOUBLE  COMMENT 'model_prob / market_prob - 1',
          expected_value      DOUBLE  COMMENT 'Average return of a 1 unit bet at market_odds if model_prob is right',
          undervalued         BOOLEAN COMMENT 'EV >= 0, prob >= 20% and 5/1 or shorter, on blended_prob when set, else model_prob',
          won                 BOOLEAN COMMENT 'Once the race is run; NULL before, and for runners that did not run',
          finish_position     INT,
          blend_version       STRING  COMMENT 'Which blend (model/blend.json) gave blended_prob; NULL without one',
          blended_prob        DOUBLE  COMMENT 'Our probability and the market probability combined, sums to 1 per race and snapshot; the flag uses it when set',
          blended_expected_value DOUBLE COMMENT 'blended_prob x market decimal odds - 1',
          region              STRING  COMMENT 'UK_IRE or USA; the blend is UK_IRE only'
      ) USING iceberg
      PARTITIONED BY (months(race_date))
  """,
  # How good our odds and undervalued picks have been, out of sample (see
  # build/model_scorecard.py). One row per view (after_race = vs SP on the
  # final field, site_pick = the race-morning flag), period, race group and region.
  "model_scorecard": """
      CREATE TABLE IF NOT EXISTS {db}.model_scorecard (
          view                  STRING  COMMENT 'after_race (vs SP) or site_pick (race-morning row, else t-1)',
          period_type           STRING  COMMENT 'all, month, day or model_version',
          period                STRING  COMMENT 'all, 2026-11, 2026-11-12, or a model version',
          race_group            STRING  COMMENT 'all, flat or jumps',
          first_race            DATE,
          last_race             DATE,
          races                 BIGINT,
          runners               BIGINT,
          log_loss_model        DOUBLE  COMMENT 'Average -ln(our probability for the winner); lower is better',
          log_loss_market       DOUBLE  COMMENT 'The same for the market (SP, or the forecast for site_pick)',
          top_pick_won_model    DOUBLE  COMMENT 'Share of races our favourite won',
          top_pick_won_market   DOUBLE  COMMENT 'Share of races the market favourite won',
          bets                  BIGINT  COMMENT 'Undervalued runners that ran (non-runners are void)',
          bets_won              BIGINT,
          expected_wins_market  DOUBLE  COMMENT 'Wins SP expected from those bets (sum of SP probabilities)',
          expected_wins_model   DOUBLE  COMMENT 'Wins we expected (sum of our probabilities)',
          wins_z                DOUBLE  COMMENT '(bets_won - expected_wins_market) / its standard deviation; above ~2 is unlikely to be luck',
          profit_units          DOUBLE  COMMENT '1 unit on every bet, settled at SP',
          roi                   DOUBLE  COMMENT 'profit_units / bets',
          roi_low               DOUBLE  COMMENT '95% range on roi (normal approximation)',
          roi_high              DOUBLE,
          top_pick_profit_model   DOUBLE  COMMENT '1 unit per race on our favourite at SP (joint favourites split it)',
          top_pick_roi_model      DOUBLE  COMMENT 'top_pick_profit_model per unit staked',
          top_pick_profit_market  DOUBLE  COMMENT 'The same on the market favourite (SP, or the forecast for site_pick)',
          top_pick_roi_market     DOUBLE  COMMENT 'top_pick_profit_market per unit staked',
          clv                     DOUBLE  COMMENT 'site_pick: average ln(SP prob / forecast prob) of the flags, margin-free; > 0 = the market came our way',
          clv_low                 DOUBLE  COMMENT '95% range on clv',
          clv_high                DOUBLE,
          clv_shortened           DOUBLE  COMMENT 'site_pick: share of flags whose SP probability beat the forecast probability',
          moved_runners           BIGINT  COMMENT 'site_pick: runners we disagreed with the forecast about whose price moved by SP',
          moved_our_way           DOUBLE  COMMENT 'Share of moved_runners that moved our way (shortened if we rated them higher); 0.5 = no edge',
          moved_our_way_z         DOUBLE  COMMENT '(moved_our_way - 0.5) / its standard error; above ~2 is unlikely to be luck',
          open_moved_runners      BIGINT  COMMENT 'site_pick: runners we disagreed with the on-course opening show about whose price moved by SP',
          open_moved_our_way      DOUBLE  COMMENT 'Share of open_moved_runners that moved our way; 0.5 = nothing the on-course market lacks',
          open_moved_our_way_z    DOUBLE  COMMENT '(open_moved_our_way - 0.5) / its standard error',
          region                  STRING  COMMENT 'all, UK_IRE or USA (each graded by its own models)',
          place_races             BIGINT  COMMENT 'Races with places (5+ runners ran): the place bets below stake 1 unit on each',
          place_profit_model      DOUBLE  COMMENT '1 unit per race with places (5+ runners) on our favourite to place: each-way terms at SP',
          place_roi_model         DOUBLE  COMMENT 'place_profit_model per unit staked',
          place_profit_market     DOUBLE  COMMENT 'The same on the market favourite',
          place_roi_market        DOUBLE  COMMENT 'place_profit_market per unit staked'
      ) USING iceberg
  """,
  # Calibration, all time: runners grouped by the probability we (or the
  # market) gave them, and how often they actually won.
  "model_calibration": """
      CREATE TABLE IF NOT EXISTS {db}.model_calibration (
          view          STRING  COMMENT 'after_race or site_pick',
          source        STRING  COMMENT 'model (ours) or market (SP, or the forecast for site_pick)',
          band          INT     COMMENT '1 = 0%-5%, 2 = 5%-10%... (sort order)',
          band_label    STRING,
          runners       BIGINT,
          predicted     DOUBLE  COMMENT 'Average probability given',
          actual        DOUBLE  COMMENT 'Share that won',
          region        STRING  COMMENT 'all, UK_IRE or USA'
      ) USING iceberg
  """,
}


# Each table's key: unique and never NULL. build.py de-duplicates on these.
TABLE_KEYS: dict[str, list[str]] = {
  "courses": ["course_id"],
  "meetings": ["meeting_id"],
  "races": ["race_id"],
  "runners": ["ride_id"],
  "horses": ["horse_id"],
  "jockeys": ["jockey_id"],
  "trainers": ["trainer_id"],
  "prizes": ["race_id", "position"],
  "horse_form": ["horse_id", "race_id"],
  "odds_snapshots": ["ride_id", "snapshot"],
  "odds_history": ["ride_id", "seq"],
  "runner_features": ["ride_id", "snapshot"],
  "model_odds": ["ride_id", "snapshot"],
  "model_value": ["ride_id", "snapshot"],
  "model_scorecard": ["view", "period_type", "period", "race_group", "region"],
  "model_calibration": ["view", "source", "band", "region"],
}


def ddl_columns(name: str) -> list[str]:
  """A table's column names, in order, read from its DDL."""
  ddl = TABLES[name]
  column_list = ddl[ddl.index("(") + 1:ddl.index(") USING")]
  return re.findall(r"^\s*(\w+)\s+[A-Z]", column_list, flags=re.M)


def local_ddl(name: str, db: str) -> str:
  """A table's DDL as a plain Parquet table, for running without Iceberg (tests,
  run_local.py). Same columns, types and comments; no partitioning."""
  ddl = TABLES[name].format(db=db)
  return re.sub(r"USING iceberg.*", "USING parquet", ddl, flags=re.S)
