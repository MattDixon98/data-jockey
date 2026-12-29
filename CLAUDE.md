# CLAUDE.md

Data Jockey is a UK/Irish (and US) horse racing data platform: TypeScript crawlers save raw
JSON to S3, AWS Glue (PySpark) turns it into Iceberg tables, and a Django site will
serve it. See README.md for the product overview and status.

Five independent subprojects, each with its own tooling. Run commands from inside
the subproject directory.

| Dir         | What                                    | Stack                          | Status        |
|-------------|-----------------------------------------|--------------------------------|---------------|
| `crawlers/` | Daily scraper Lambda → raw S3 bucket     | TypeScript, Node 22, AWS SAM   | Deployed      |
| `glue/`     | Raw JSON → clean Iceberg tables          | PySpark 3.5.4 (Glue 5.0), SAM  | In progress   |
| `model/`    | Monthly training of the win-odds weights | Python 3.9 (Glue Python shell), numpy/scipy, CatBoost, SAM | In progress |
| `backend/`  | Website + API                            | Django 5.2, DRF, Strawberry GraphQL; Docker on EC2, ECR, SAM | REST (main) + GraphQL APIs, server stack in progress |
| `dashboard/` | Streamlit charts over the REST API       | Streamlit, pandas, requests    | Local only    |

## Commands

CI (`.github/workflows/`, GitHub Actions, on pushes to main and PRs, each only when its directory changes):
`backend.yml` builds both images from compose.yaml (amd64) and runs `test api` + `spectacular --validate --fail-on-warn`
in the web image; `glue.yml` pytest (Python 3.11, Java 17, ~10 min); `model.yml` pytest in `python:3.9-slim`;
`crawlers.yml` typecheck. CI has no AWS access: deploys stay local.

From the repo root, `./deploy crawlers|glue|model|web|all` runs a subproject's own deploy (`all` in that
order: each stack uses a bucket the one before it creates).
`./deploy web-kill` deletes the web stack (`backend/scripts/server.sh`: server down, no cost); `./deploy web-start`
(= `./deploy web`) builds it again from scratch, on a new IP.

### crawlers/
```bash
npm run dev [YYYY-MM-DD]   # crawl one date locally (default: yesterday); needs S3_BUCKET + AWS creds, writes to real S3
npm run typecheck          # tsc --noEmit (no test suite)
npm run deploy             # typecheck + sam build + sam deploy (profile data-jockey, eu-west-2)
```

### glue/
```bash
pip install -r requirements-dev.txt     # pyspark==3.5.4 + pytest; needs Java for Spark
pytest                                  # all tests (pytest.ini sets testpaths=tests, pythonpath=.)
pytest tests/test_runner_features.py -k lifetime   # single test / subset
python scripts/run_local.py <raw dir containing past/ today/ future/> [out dir]   # full build on real data → Parquet + SQLite snapshot
./scripts/deploy.sh                     # sam deploy + upload data_jockey.zip (don't run sam deploy alone)
aws glue start-job-run --job-name data-jockey-rebuild-clean-tables --profile data-jockey --region eu-west-2
./scripts/athena_checks.sh [file.sql]   # run glue/athena/*.sql checks against the clean tables
```
To get real data for `run_local.py`:
`aws s3 sync s3://data-jockey-raw-2026-11-11/ ./raw/ --profile data-jockey`

### model/
```bash
pip install -r requirements-dev.txt     # numpy, scipy, pandas, boto3, pytest (no Spark, no Java)
pytest                                  # synthetic-race tests (pytest.ini sets testpaths=tests, pythonpath=.)
python scripts/train_local.py [out dir] # dry run on real data from Athena; writes JSON + report locally, publishes nothing
python scripts/train_local.py --add "name=SQL" --drop name   # try an input change: baseline vs variant on the same weeks, ± SE
python scripts/train_local.py --trial-region USA [--interact name]   # a region's own model vs pooled with UK/IRE, per region
python scripts/train_local.py --trial-catboost [--test-end YYYY-MM-DD] [--extended-only] [--depth N] [--learning-rate X]   # CatBoost vs linear, + today/t-1 rows
python scripts/train_local.py --backfill USA --from 2026-11-07 [--publish]   # a region's earlier weekly models (own promoted/), for an out-of-sample history
./scripts/deploy.sh                     # sam deploy + build/upload the data_jockey_model wheel (needs the glue stack)
aws glue start-job-run --job-name data-jockey-train-model --profile data-jockey --region eu-west-2
aws s3 cp s3://data-jockey-clean-<account>/model/current.json -   # the weights in use
```

### backend/
```bash
pip install -r requirements.txt   # Django 5.2, strawberry-graphql-django, DRF, django-filter, drf-spectacular, python-dotenv, boto3
cp .env.example .env              # DJANGO_DEBUG=true locally; DJANGO_SECRET_KEY required otherwise
python manage.py fetch_snapshot   # download the serving snapshot from S3 if changed (needs DATA_JOCKEY_SNAPSHOT_S3_URI + AWS creds)
python manage.py snapshot_status  # which snapshot is served + row count per racing model
python manage.py runserver        # GraphiQL at /graphql/, REST at /api/v1/ (Swagger UI at /api/v1/docs/)
python manage.py test api         # both APIs' tests (in-memory snapshot, no real file needed)
python manage.py export_schema api.graphql.schema   # print the GraphQL SDL
python manage.py spectacular --validate --file openapi.yaml   # write + check the REST OpenAPI schema
docker compose up --build         # the whole site in Docker, as on the server: https://localhost/ (Caddy's local CA)
docker compose run --rm --no-deps web python manage.py test api   # the tests inside the web image
./scripts/push_images.sh          # build the linux/arm64 images, push to ECR tagged with the commit (deploy.sh runs it)
./scripts/deploy.sh               # push images, sam deploy, run deploy/setup.sh on the box via SSM (Docker, compose up)
aws ssm start-session --target <InstanceId> --profile data-jockey --region eu-west-2   # shell on the server (no SSH)
# On the box: sudo docker compose -f /opt/data-jockey/compose.yaml ps | logs -f web | exec web python manage.py ...
# Django admin (not public: Caddy 404s /admin): tunnel to gunicorn, then http://localhost:8000/admin/ (unstyled:
# Caddy serves /static/). Users live in the django-db volume (`... exec web python manage.py createsuperuser` on
# the box; gone after web-kill)
aws ssm start-session --target <InstanceId> --document-name AWS-StartPortForwardingSession \
  --parameters portNumber=8000,localPortNumber=8000 --profile data-jockey --region eu-west-2
```

### dashboard/
```bash
pip install -r requirements.txt   # streamlit, pandas, requests
streamlit run app.py              # top-pick ROI by day; DATA_JOCKEY_API_URL (default https://mattdixon.uk/api/v1)
```

## Architecture

### Data flow
1. **Crawl** ([crawlers/src/crawl-day.ts](crawlers/src/crawl-day.ts)): for one date, fetch the
   racecard from the Sporting Life JSON API, then each race (500 ms delay between requests).
   EventBridge runs the Lambda daily at 06:00–06:20 Europe/London with offsets -1..+3.
   Lambda event: `{"offset": n}` or `{"date": "YYYY-MM-DD"}` (backfill). **Files crawled long after the race hold
   some data as of the crawl** (`previous_results` = latest 6 runs, `horse_lifetime_stats` = current counts).
2. **Raw S3 layout** (`generateS3FileName` in [s3-storage.ts](crawlers/src/utilities/s3-storage.ts)):
   `{past|today|future}/{racecards|races}/date=YYYY-MM-DD/{name}[-t-N].json`.
   Phase is derived from the date relative to today (UK time). Future files get a
   `-t-N` suffix so odds snapshots on successive days don't overwrite each other.
3. **Glue job** ([glue/jobs/rebuild_clean_tables.py](glue/jobs/rebuild_clean_tables.py)): first stages the raw
   bucket into the Iceberg table `raw_files` (one row per file, JSON as text; only new/changed files are fetched,
   by ETag, see [staging.py](glue/data_jockey/staging.py); `--restage_raw true` re-stages everything), then reads
   **every file in `past/`, `today/` and `future/`** from it every run (full rebuild, not incremental; only the
   S3 reading is incremental), builds every table and replaces each with
   `writeTo(...).overwrite(lit(True))` — one Iceberg commit per table. Catalog is
   `glue_catalog`, database `data_jockey`, warehouse bucket `data-jockey-clean-<account>`.
   EventBridge Scheduler starts it daily at 07:00 Europe/London (`data-jockey-rebuild-clean-tables-daily`), as a Flex run (cheaper, may start late; one retry).
4. **Serving snapshot** ([glue/data_jockey/serving.py](glue/data_jockey/serving.py)): the job's last step reads the
   committed tables back, keeps the modelled regions' rows (UK/IRE only, `site_tables()`; no runner_features) and writes one SQLite file
   (`write_sqlite()`: PK = `TABLE_KEYS`, dates as ISO text, booleans 0/1, arrays JSON, `snapshot_info.built_at`,
   `PRAGMA user_version` = `FORMAT_VERSION`) to `s3://data-jockey-clean-<account>/serving/data_jockey.sqlite3`.
   `run_local.py` writes the same file locally.
5. **Website** ([backend/](backend/)): the `racing` app's models are unmanaged and routed
   (`racing/routers.py`) to a second database, `snapshot`, opened `mode=ro` with `CONN_MAX_AGE=0`.
   `manage.py fetch_snapshot` (the `snapshot` container, every 15 min, `backend/compose.yaml`) checks the S3 ETag,
   downloads to a temp file, checks it and `os.replace`s it in: no restart, each request opens the current file.
   Both APIs live in `api/` and sit on those models: GraphQL (`api/graphql/`, Strawberry, `/graphql/`) and REST
   (`api/rest/`, DRF, `/api/v1/`), both through `api/queries.py`; see "APIs" below.
   **Server** (`backend/template.yaml`, stack `data-jockey-web`): one EC2 t4g.micro (Ubuntu 24.04, AMI pinned in
   samconfig) with an Elastic IP, ports 80/443 only, no SSH, `CPUCredits: standard` (load can't add cost); the stack also
   holds the account-wide $30/month budget (`data-jockey-monthly`, email from SSM `/data-jockey/alert-email`), whose
   action stops the instance at 100% actual spend.
   **Docker:** the site is three containers ([backend/compose.yaml](backend/compose.yaml)): `web` (Django under gunicorn,
   [backend/Dockerfile](backend/Dockerfile); also published on the host's 127.0.0.1:8000 for the admin tunnel),
   `snapshot` (same image, the fetch loop) and `caddy` ([deploy/caddy/](backend/deploy/caddy/): multi-stage, builds the
   React app and copies Django's collectstatic output from the web image, so both are baked in). Volumes: `snapshot`,
   `django-db` (admin users, sessions; `DJANGO_DB_PATH`), `caddy-data` (certificates: keep it). `compose.override.yaml`
   is local only (`.env`, `./data` bind-mounted, `~/.aws` read-only). Images are built for linux/arm64 and pushed to
   ECR (`data-jockey-web`, `data-jockey-caddy`, in the **glue** stack so web-kill keeps them; last 5 kept, scanned on
   push) by `scripts/push_images.sh`, tagged with the git commit (`-dirty` with uncommitted changes in backend/ or
   frontend/), without attestations (`BUILDX_NO_DEFAULT_ATTESTATIONS`: one image per push). No user data: `scripts/deploy.sh` pushes the images, uploads
   `compose.yaml` + `setup.sh` and runs the idempotent [deploy/setup.sh](backend/deploy/setup.sh) through SSM Run
   Command, which sets up a fresh box or updates a running one: Docker from Docker's apt repo (logs capped), settings in
   `/etc/data-jockey/env` (rewritten every deploy except the generated secret key), `/opt/data-jockey/compose.yaml` +
   its `.env` (registry, tag, domain), pull, fetch the snapshot, `compose up`. Containers get AWS credentials from the
   instance role via IMDSv2, which needs hop limit 2 (the AMI's default).
   Domain **mattdixon.uk** (Porkbun DNS, A records for it and `www` → the Elastic IP; update them after web-kill +
   web-start): Caddy serves only the domain, gets the Let's Encrypt certificate itself and redirects www and HTTP.
   The domain is set once, `SITE_DOMAIN` in `scripts/deploy.sh` (Caddy's site via compose, and Django's `ALLOWED_HOSTS`).
   A new snapshot column = DDL + a model field (+ a type field to expose it); a layout change the site must know about = bump
   `serving.FORMAT_VERSION` and `SNAPSHOT_FORMAT_VERSION` in settings together (fetch refuses a mismatch).

### glue/data_jockey package — keep the layers separate
- [raw_schemas.py](glue/data_jockey/raw_schemas.py): explicit Spark read schemas for the raw JSON, and
  `read_raw()`, which reads raw files directly (run_local and tests use it). It adds
  `source_file`; the snapshot (past/today/t-N) is only in the path. The job reads the staged copy instead,
  via `staging.parse_staged()`, which gives the same rows (`tests/test_staging.py` checks it on every fixture).
  Only fields the tables use. Types follow the **real files**, not the TS models in
  `crawlers/src/models` (they disagree, e.g. `official_rating`/`bha` are numbers).
- [conversions/](glue/data_jockey/conversions/): pure Spark `Column → Column` functions, one module per subject
  (parsing, odds, comments, measures, races), all re-exported as `conv.<name>`
  (odds → decimal, distance → yards, st-lb → lbs, time → seconds, HTML stripping…).
  Native Spark functions only, **no Python UDFs**. Unparseable/empty/"unknown" values become NULL, never an error.
  The one agreed exception (24 Dec 2026) is `build/catboost_scoring.py`: CatBoost models are scored by CatBoost in a
  `mapInPandas` step (one per region, the models broadcast as .cbm bytes); keep Python scoring there only.
- [build/](glue/data_jockey/build/): the transform step, pure DataFrame transformations, **no I/O**.
  One module per table (`races.py`, `runners.py`…, each with `select_<table>_columns()` and the
  table function; `runner_features/` is a package: targets, horse_history, riders, draw); shared helpers (`latest`, `conform`, snapshot picking, `from_past`, flattening
  via `meetings_flat`/`card_races`/`rides`) live in `utilities.py`; `speed_figures.py` adds columns to two tables
  (races' standard times + going allowance, runners' `speed_figure`; earlier-month standards). A new table = a new module plus
  an entry in `build_all()` in `__init__.py`. `build_all()` first keeps only each race's most trusted file
  (`race_files()`; **past > today > t-1 > t-2 > t-3**, `conversions.snapshot_rank`) and each date's
  most trusted racecard, so entries dropped between snapshots don't linger. `build_all(keep=build.checkpoint)`
  (job, run_local, test fixtures) localCheckpoints every table others are built from, so the model tables plan from
  there, not from the raw JSON (their plans grow with each promoted model; without it two models ran the driver out
  of memory). The default `keep=cache` stays lazy. A new shared intermediate goes through `keep`. Results
  (finish_position, non_finisher_reason, winning_time) only ever come from past (`from_past()`).
  Then each table is de-duplicated on its key with `latest()` (most recent race wins; for names,
  most recent non-null). `races` and `runners` carry a `snapshot` column.
  `conform()` selects/casts to the target table schema and fails on missing columns.
- [tables.py](glue/data_jockey/tables.py): `TABLES` dict of Iceberg DDL with a `{db}` placeholder,
  `TABLE_KEYS`, and `local_ddl()` (the same DDL as plain Parquet, for tests and run_local).
  This is the source of truth for table columns — the job creates tables explicitly, no inference.
  `CREATE TABLE IF NOT EXISTS` never alters a live table: add new columns at the **end** of the DDL
  and run `ALTER TABLE data_jockey.<t> ADD COLUMNS (...)` in Athena before the next job run (the job
  fails, via `ddl_columns()`, if a DDL column is missing from the live table).
  The module docstring lists the conventions (BIGINT source ids, keep raw column next to the
  converted one e.g. `odds` + `odds_decimal`, month partitioning on fact tables, `country_code`
  for the UK/IE filter, only `result_status='complete'` has trustworthy positions).

**USA and FR are switched off (24 Dec 2026): UK/IRE only.** The multi-region code below stays; a region is
turned back on by uncommenting it in `conversions.MODEL_REGIONS`, `models.MODEL_FOLDERS`, model `run.REGIONS` and
the frontend's Scorecard `REGIONS` (plus the site's wording). The tests run with every region on (`conftest.all_regions_on`,
model `test_run.MULTI_REGIONS`), and `test_only_uk_ire_is_live` pins the live setting.

`model_odds` is priced from the promoted model JSONs (`data_jockey/models.py`, `build/model_odds.py`): one model
per region (`runner_features.region`: UK_IRE, USA; a JSON's `region`, none = UK_IRE), each region's runners by
its own models only, each race by the newest one trained only on earlier races; the job reads each region's
folder under `--model_location` (`models.MODEL_FOLDERS`: UK_IRE at the top, `usa/`), and if that fails it still
writes every other table and fails at the end. Each row also has a place chance: `places` by standard each-way terms
(`each_way_places`), `place_prob` by Harville from `model_prob` (Spark array functions, `harville_place_prob`). The blend is UK_IRE only; every region gets undervalued flags, and the
scorecard/calibration grade each region on its own (`region` all, UK_IRE, USA).
`model_value` puts our probability next to the market's (SP for past rows, the forecast for t-1/today; margin
removed with Shin's method, `conversions.shin_z`) with the undervalued flag, decided on `blended_prob` when
`model/blend.json` exists (softmax of a x ln(ours) + b x ln(market) per market; fitted and published or removed
by the training job, `model/data_jockey_model/blend.py`, only with 1,000+ out-of-sample races that beat the market); `model_scorecard` and
`model_calibration` grade it out of sample (`after_race` vs SP, `site_pick` = race-morning row, else t-1;
profit always at SP).

Tables and their keys: courses(course_id), meetings(meeting_id), races(race_id),
runners(ride_id), horses(horse_id), jockeys(jockey_id), trainers(trainer_id),
prizes(race_id, position), horse_form(horse_id, race_id), odds_snapshots(ride_id, snapshot),
odds_history(ride_id, seq), runner_features(ride_id, snapshot), model_odds(ride_id, snapshot), model_value(ride_id, snapshot),
model_scorecard(view, period_type, period, race_group, region), model_calibration(view, source, band, region). `horse_form` comes from each runner's `previous_results` (reaches back before the crawl began);
runner_features' horse history (`known_runs`) prefers our own result for each crawled UK/IRE race, then that. `odds_snapshots` is the only table built
from **every** race file (one row per priced crawl: t-N/today forecast prices, past = SP);
`odds_history` is past's `betting.historical_odds`, the on-course prices, seq 1 = opening show.
The key map is `TABLE_KEYS` in tables.py (used by the tests and run_local).

Adding/changing a column usually touches all four: raw_schemas → conversions (if parsing
needed) → build → tables DDL, plus tests.

### model/ (training)
Two kinds of model compete each run (`contest.py`): a conditional logit (each runner's score a weighted sum of its
inputs) and CatBoost (`boosted.py`: the score from boosted trees, `QuerySoftMax` grouped by race, on `boosted.EXTENDED`:
the inputs plus race context, left-out columns and jockey/trainer ids as categories); either way a race's win
probabilities are the softmax of its runners' scores. The lower test log-loss is the candidate; a CatBoost model's
JSON has `type: catboost`, `features` (name, SQL, kind number|category) and `model_file` (`models/<version>.cbm` in the
region's folder, written before the JSON; the rebuild loads it). Linear JSONs have `type: linear` or none. `data_jockey_model/`: `inputs.py` (inputs as SQL expressions over
`runner_features`, plain SQL that both Athena and Spark run), `data.py` (Athena query, races), `fit.py`
(log-softmax per race, loss + gradient, L-BFGS), `evaluate.py` (log-loss vs SP/random, calibration),
`pipeline.py` (warm-up, train/validate/test split by date, L2 choice, input comparisons), `contest.py` (linear vs
CatBoost vs the current model, promotion, report), `aws/` (the
only AWS code), `run.py` (wires a run). Glue Python shell job `data-jockey-train-model`, monthly on the 1st
at 05:30, plus weekly on Sundays at 05:00 until 1 Apr 2027 (a second schedule with an `EndDate`: it stops by
itself, leaving monthly); both before the 07:00 rebuild, which loads the models, so a new one is live that morning. One model
per region (`run.REGIONS`; a separate US model beat one pooled with UK/IRE, `train_local.py --trial-region`), each
in its own folder (UK_IRE `model/`, USA `model/usa/`): writes `versions/<date>.json|.md` and copies to `current.json` unless the current model's
kind and inputs, refitted on the same split (not its stored weights, which may have seen the test weeks), score better on
the test weeks (12 for UK_IRE, 6 for the USA until it has the history) (`contest.train`; same kind and inputs = promote;
`train_local.py --add/--drop` compares linear inputs, `--trial-catboost` CatBoost feature sets against linear, also scored from the today/t-1 files; `--test-end` for an earlier window).
catboost is pinned to the same version in both jobs (`--additional-python-modules` in both templates, both requirements-dev). Keep it **Python 3.9-compatible** (`from __future__ import annotations`).
Features update daily in the rebuild; training only refreshes the weights.

### APIs (backend/api)
**REST is the main API** (the frontend uses it); GraphQL is kept, live and tested, as a secondary showcase. New
features go into REST first; add them to GraphQL only when it's cheap (shared query + a type field), no strict parity.
One Django app, `api`: `queries.py` (shared), `graphql/`, `rest/`, `tests/` (`snapshot.py`, the in-memory test
snapshot and `add_runners()`, plus `test_graphql.py`, `test_rest.py`). What both APIs need lives once and is imported:
- [api/queries.py](backend/api/queries.py): querysets and rules (orderings, the undervalued rule, name search,
  picking a runner's model row at a snapshot, the `Snapshot` enum that GraphQL wraps with `strawberry.enum`, `ApiError`),
  so the APIs can't disagree; a new question goes there first.
- Column descriptions are `help_text` on the racing models: DRF serializers pick it up by default, Strawberry via
  `FIELD_DESCRIPTION_FROM_HELP_TEXT`. Describe a column there, not in a type or serializer.
- Page size 50, max 200 in both (`API_PAGE_SIZE`/`API_MAX_PAGE_SIZE` in settings).

GraphQL: `types.py` (one Strawberry type per racing model; default orderings in each type's `get_queryset`),
`filters.py`, `schema.py` (Query root, limits, `MaskErrors`). Read-only, public, so: unbounded lists are
paginated top-level queries (`STRAWBERRY_DJANGO` page cap in settings), depth/alias/token limits, and
`ApiError` for messages the client should see (anything else is masked outside DEBUG).
`DjangoOptimizerExtension` turns nested fields into `select_related`/`prefetch_related`; a custom resolver that
reads a model field the query didn't ask for must declare it (`only=[...]`, `prefetch_related=[...]`), or
it costs one query per row. `test_query_count_does_not_grow_with_runners` guards the homepage query.

REST (DRF): generic read-only views in `views.py` (GET/HEAD only, no authentication, no cookies), each taking its
queryset from `queries` and adding the prefetches its serializer needs; query strings validated by the `*Params`
serializers (`params_class`) or django-filter (`filters.py`); limit/offset pagination; OpenAPI by drf-spectacular
(`/api/v1/schema/`, `/api/v1/docs/`). `caching.py`: ETag = snapshot `built_at` + format, `Cache-Control: public,
max-age=API_CACHE_MAX_AGE`, 304 before any racing query. Rate limit: DRF `AnonRateThrottle` per IP
(`API_RATE_LIMIT`, counters in the per-process memory cache; `DJANGO_NUM_PROXIES=1` behind Caddy, 0 locally); tests
clear the cache in `setUp`. Snapshots are the raw values (`t-1`, `today`...), not the
GraphQL enum names. Method fields reuse one nested serializer per parent (building one per row tripled a card's time).

### Tests (glue/tests)
- Fixtures are real crawler output in the raw bucket layout (`tests/fixtures/{past,today,future}/...`):
  the 2026-11-10 past racecard plus races 947829 (UK jumps, non-runners/fallers), 948441 (France,
  unplaced positions missing), 948466 (USA); and every snapshot of 948004 (2026-11-12: t-1, today,
  past) and 946551 (2026-11-14: t-3, t-2, t-1, four entries dropped by t-1), with their racecards.
- `conftest.py` provides session-scoped fixtures: a local `spark` (UTC timezone), `target_schemas`, and every
  table built from the fixtures once (`tables`, `snapshot_tables`, via `build_tables()`), plus the race ids and
  `table_rows()`/`snapshot_json()` helpers, shared by every test file.
- `test_schemas.py` guards against misspelt schema fields by comparing non-null counts
  in Spark vs the raw JSON (a wrong name silently reads as all-NULL).
- `test_build.py` checks every table's keys/values against the DDL and the core tables' values;
  `test_runner_features.py` the model inputs; `test_model_tables.py` model_odds/value/scorecard/calibration.
- `test_build_utilities.py`: `latest`, `as_of`, `conform` and build_all's wiring on hand-made frames (no fixture
  tables built).

## Conventions and gotchas
- Import Spark functions by name (`from pyspark.sql.functions import col, when`), not
  `functions as F`. Ones that shadow Python built-ins get a `spark_` alias
  (`max as spark_max`, `filter as spark_filter`, `round as spark_round`).
- Write Spark expressions as named steps, not nested one-liners: give conditions and
  derived values their own variables (`is_evens = ...`, `decimal = ...`), then combine
  them. Every `when` chain goes on its own lines inside parentheses and ends with an
  explicit `.otherwise(...)` (`.otherwise(lit(None))` for NULL), e.g.
  ```python
  return (
    when(is_evens, lit(2.0))
    .when(is_fraction, decimal)
    .otherwise(lit(None))
  )
  ```
  In `select_<table>_columns()`, build anything non-trivial above the `return [...]`
  and keep the list itself to `expr.alias("name")` lines.
- Spark session timezone is always UTC (job, tests, run_local) so race dates don't shift.
- Raw JSON reads use `multiLine` + `mode=FAILFAST`: a malformed file should fail the run.
- The Glue job imports `data_jockey`, shipped as `s3://data-jockey-clean-<account>/code/data_jockey.zip`
  via `--extra-py-files`. [glue/scripts/deploy.sh](glue/scripts/deploy.sh) zips and uploads it after
  `sam deploy`; a bare `sam deploy` leaves the job running stale package code.
- The clean tables keep every country (FR, USA, HK…); UK/IE filtering is done downstream with
  `country_code IN ('ENG','Scot','Wale','Nort','Eire')`.
- Both SAM stacks pin AWS profile `data-jockey`, region `eu-west-2`. The raw bucket name
  `data-jockey-raw-2026-11-11` is hardcoded in the crawler template and passed to the Glue
  stack as a parameter. Both buckets are `DeletionPolicy: Retain`.
- `crawlers/iam/deployer-policy.json` scopes the deployer to `data-jockey-*` resources; new
  roles/resources must follow that naming.
- Indent with 2 spaces (no tabs) in all files, including Python. Continuation lines
  inside brackets get +2 relative to the line that opened the bracket.
- Line endings are LF. `TODO.md` is personal and git-ignored.
- Don't commit or push — the user commits their own changes.
