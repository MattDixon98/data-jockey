"""Dry run of the training job from your machine: same code, real data from
Athena, but the model JSON and report are only written locally. Nothing is
published and current.json is never changed.

  python scripts/train_local.py [out dir]      (from model/; default local-runs/)

Try a change to the inputs before putting it in inputs.py: the inputs as they
are (the baseline) and the changed set are both fitted and tested on the same
weeks, and the report says whether the change helps or is within noise.

  python scripts/train_local.py --drop has_jockey
  python scripts/train_local.py --add "rating_sq=rating_diff * rating_diff"
  python scripts/train_local.py --add "a=..." --add "b=..." --drop c [out dir]

--add NAME=SQL also replaces an existing input of that name. The SQL runs
against runner_features in Athena, so a new column must be in the live table.

Another region (runner_features.region): its own model, or pooled with UK/IRE?
Fits a model per region and one pooled model with region interactions (by
default for the rating inputs; --interact replaces that list, --interact none
for none), on one split, and scores each region's test races with both.

  python scripts/train_local.py --trial-region USA [--test-days 42] [--interact NAME ...]

The US data starts in Aug 2026, so the trial's test window is shorter than the
training job's twelve weeks (default 42 days), leaving the US some weeks to learn from.

Gradient-boosted trees (CatBoost, data_jockey_model/boosted.py) against the
linear model, on the training job's split (twelve test weeks): CatBoost on the
linear model's inputs, then on an extended set (race context, the features left
out of the linear model, jockey/trainer ids as categories), each also mixed
50/50 with the linear model. Then the same fitted models scored from the
race-morning (today) and t-1 files, which the site prices from. --test-end
moves the test weeks earlier; --extended-only skips the linear-inputs set
(half the time, for a sweep). Needs catboost (requirements-dev.txt).

  python scripts/train_local.py --trial-catboost [--depth 6] [--learning-rate 0.05] [--test-days 84]
    [--test-end YYYY-MM-DD] [--extended-only]

A region's earlier models, for a track record from before its first model:
one per cutoff (every --every days from FROM, up to before the current model's
training ended), each trained only on races up to its cutoff. Written to
[out dir]/<region>/; --publish also uploads them to the region's versions/ and
promoted/ (never current.json), so the next rebuild prices those weeks out of sample.

  python scripts/train_local.py --backfill USA --from 2026-11-07 [--every 7] [--publish]

Needs AWS credentials for the data-jockey profile.
"""

import argparse
import sys
from datetime import date, timedelta
from pathlib import Path

MODEL_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(MODEL_ROOT))

import boto3  # noqa: E402

from data_jockey_model.inputs import RATING_INPUTS  # noqa: E402
from data_jockey_model.pipeline import TEST_DAYS  # noqa: E402
from data_jockey_model.run import backfill_region, catboost_trial, compare_inputs, region_trial, run  # noqa: E402

PROFILE = "data-jockey"
REGION = "eu-west-2"


def parse_add(value: str) -> tuple[str, str]:
  name, separator, sql = value.partition("=")
  if not separator or not name.strip() or not sql.strip():
    raise argparse.ArgumentTypeError(f"expected NAME=SQL, got {value!r}")
  return name.strip(), sql.strip()


def main() -> None:
  parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
  parser.add_argument("out_dir", nargs="?", default="local-runs")
  parser.add_argument("--add", action="append", type=parse_add, default=[], metavar="NAME=SQL")
  parser.add_argument("--drop", action="append", default=[], metavar="NAME")
  parser.add_argument("--trial-region", metavar="REGION")
  parser.add_argument("--test-days", type=int, help="test window: 42 for --trial-region, 84 for --trial-catboost")
  parser.add_argument("--interact", action="append", metavar="NAME")
  parser.add_argument("--backfill", metavar="REGION")
  parser.add_argument("--from", dest="first_cutoff", type=date.fromisoformat, metavar="YYYY-MM-DD")
  parser.add_argument("--to", dest="last_cutoff", type=date.fromisoformat, metavar="YYYY-MM-DD")
  parser.add_argument("--every", type=int, default=7, metavar="DAYS")
  parser.add_argument("--publish", action="store_true")
  parser.add_argument("--trial-catboost", action="store_true")
  parser.add_argument("--depth", type=int, default=6)
  parser.add_argument("--learning-rate", type=float, default=0.05)
  parser.add_argument("--test-end", type=date.fromisoformat, metavar="YYYY-MM-DD")
  parser.add_argument("--extended-only", action="store_true")
  args = parser.parse_args()
  if args.backfill and not args.first_cutoff:
    parser.error("--backfill needs --from")

  session = boto3.Session(profile_name=PROFILE, region_name=REGION)
  account_id = session.client("sts").get_caller_identity()["Account"]
  bucket = f"data-jockey-clean-{account_id}"
  athena_output = f"s3://{bucket}/tmp/athena/"

  if args.trial_region:
    interactions = RATING_INPUTS if args.interact is None else [n for n in args.interact if n != "none"]
    region_trial(
      athena=session.client("athena"),
      s3=session.client("s3"),
      database="data_jockey",
      athena_output=athena_output,
      region=args.trial_region,
      interactions=interactions,
      test_days=args.test_days or 42,
      local_dir=args.out_dir,
    )
    return

  if args.trial_catboost:
    from data_jockey_model.boosted import Settings  # noqa: E402

    catboost_trial(
      athena=session.client("athena"),
      s3=session.client("s3"),
      database="data_jockey",
      athena_output=athena_output,
      settings=Settings(depth=args.depth, learning_rate=args.learning_rate),
      test_days=args.test_days or TEST_DAYS,
      local_dir=args.out_dir,
      test_end=args.test_end,
      extended_only=args.extended_only,
    )
    return

  if args.backfill:
    s3 = session.client("s3")
    from data_jockey_model.aws.s3 import read_json  # noqa: E402
    from data_jockey_model.run import CURRENT, REGIONS  # noqa: E402

    folder = "model/" + next(r.folder for r in REGIONS if r.region == args.backfill)
    current = read_json(s3, bucket, folder + CURRENT)
    # Up to the day before the current model's training ended (backfill_region refuses later ones).
    last = args.last_cutoff or date.fromisoformat(current["trained_on"]["to"]) - timedelta(days=1)
    cutoffs = []
    day = args.first_cutoff
    while day <= last:
      cutoffs.append(day)
      day += timedelta(days=args.every)
    print(f"Backfilling {args.backfill}: cutoffs {[f'{d}' for d in cutoffs]}" + (" (publishing)" if args.publish else ""))
    backfill_region(
      athena=session.client("athena"),
      s3=s3,
      bucket=bucket,
      database="data_jockey",
      athena_output=athena_output,
      region=args.backfill,
      cutoffs=cutoffs,
      local_dir=args.out_dir,
      publish=args.publish,
    )
    return

  if args.add or args.drop:
    compare_inputs(
      athena=session.client("athena"),
      s3=session.client("s3"),
      database="data_jockey",
      athena_output=athena_output,
      add=dict(args.add),
      drop=args.drop,
      local_dir=args.out_dir,
    )
    return

  run(
    athena=session.client("athena"),
    s3=session.client("s3"),
    bucket=bucket,
    database="data_jockey",
    athena_output=athena_output,
    local_dir=args.out_dir,
  )


if __name__ == "__main__":
  main()
