# How the Data Jockey model works

Data Jockey works out its own odds for every UK, Irish and US runner, using only each horse's past performance,
then compares them with the betting market's odds. Where we think a horse has a better chance of winning than
the market does, the horse is flagged as **undervalued**. This page explains each step: what it does, how it
works, and why that method was chosen.

## Key terms

- **Odds and probability.** Two ways of saying the same thing. 
  
  Odds come in two forms:
  - *Fractional* (3/1): the profit per £1 bet. A winning £1 bet at 3/1 makes £3 profit.
  - *Decimal* (4.0): the total returned per £1 bet, stake included: £3 profit + your £1 back = £4.
    Decimal = fractional + 1.

  Probability = 1 / decimal odds, so 3/1 (4.0) is a 25% chance: one bet in four wins, and its £4 return
  covers the £4 staked across all four.
- **The market.** The odds the bookmakers offer: the combined opinion of everyone betting on the race.
- **Forecast price.** The odds printed on the racecard before a race (from the day before): a prediction of
  the price each horse will start at.
- **SP (starting price).** The official odds when the race starts: the price bets are settled at.
- **Snapshot.** We collect each race several times: 3, 2 and 1 days before (t-3, t-2, t-1), on the morning
  of the race (today), and the day after with the result (past). Each collection is a snapshot.

## Overview

```
race data (collected daily) → clean tables → runner features ──► training (weekly) ───► weights
                                                   │                                       │
                                                   └──────► our odds, every runner (daily) ◄┘
                                                                     │
                                       compared with the market's odds (forecast before, SP after)
                                                                     │
                                                      scorecard: how good have we been?
```

## 1. Features

Each runner is described by 35 **features** (the model's inputs, `data_jockey_model/inputs.py`), built from
the `runner_features` table:

| Group | Feature | What it is |
|---|---|---|
| Ability | `rating_diff` | Official rating minus the average of the rated runners in the race (lb); 0 if unrated |
| | `is_unrated` | 1 if the horse has no official rating |
| | `rating_change` | Rating now minus its rating at its last run of the same race type (lb) |
| | `weight_diff` | Weight carried minus the race average (lb) |
| | `weight_diff_sq` | `weight_diff` squared: a big gap either way counts for more than its size |
| Form | `recent_form` | Average form score over its last 3 runs (0 = won, 1 = last or didn't finish) |
| | `last_form` | Form score of its last run |
| | `is_debut` | 1 if it has no known previous run |
| | `log_days_since_run` | ln(1 + days since its last run) |
| | `log_days_since_run_sq` | The same, squared, so short and long breaks can differ |
| | `switched_code` | 1 if its last run was in the other code (flat vs jumps) |
| | `log_recent_beaten` | ln(1 + lengths behind the winner), averaged over its last 3 runs (capped at 30 lengths; a non-finisher counts as 30) |
| | `no_beaten_lengths` | 1 if none of its known runs has a beaten distance (only races we've collected have them) |
| | `log_recent_sp_prob` | ln(1 / SP), averaged over its last 3 runs: how highly the market rated it recently |
| | `no_sp_history` | 1 if none of its known runs has an SP |
| Class | `prize_drop` | Its last run's prize level minus this race's, so above 0 = down in grade (a race's prize level is ln of its winner's prize against the median for its country, currency and year: it covers Irish and overseas races, which mostly have no class); 0 if either is unknown |
| Record | `horse_win_rate` | Its win rate over the runs we've seen, shrunk (prior of 3 runs) |
| | `log_horse_runs` | ln(1 + runs we've seen) |
| | `lifetime_win_rate` | Its career win rate from the source's own counts, shrunk the same way |
| | `log_lifetime_runs` | ln(1 + career runs) |
| Suitability | `won_race_type` | 1 if it has won a race of this type (flat, hurdle, chase) |
| | `won_course` | 1 if it has won at this course |
| | `won_distance` | 1 if it has won over this distance band |
| | `won_going` | 1 if it has won on this ground |
| Connections | `jockey_win_rate` | The jockey's win rate in our collected races, shrunk (prior of 20 rides) |
| | `trainer_win_rate` | The trainer's win rate, shrunk the same way |
| | `has_jockey` | 1 if a jockey is booked (often not yet at t-3) |
| Interactions | `rating_diff_x_jumps` | `rating_diff` in jumps races only |
| | `recent_form_x_jumps` | `recent_form` in jumps races only |
| | `is_debut_x_jumps` | `is_debut` in jumps races only |
| | `rating_diff_x_handicap` | `rating_diff` in handicaps only |
| | `rating_diff_x_rated_share` | `rating_diff` × the share of the field that is rated |
| | `sp_x_beaten` | `log_recent_sp_prob` × ln(1 + recent beaten lengths): a well-backed horse beaten far is forgiven more than an outsider |
| | `sp_x_handicap` | `log_recent_sp_prob` in handicaps only: the weights already price in ability |
| | `trainer_x_handicap` | `trainer_win_rate` in handicaps only, for the same reason |

The form score of a run is the share of the field it beat, reversed: 0 for the winner, 1 for last (or a
non-finisher), and in between by position and field size. Days and run counts go through ln(1 + x), because
the first few matter more than later ones: 7 days against 14 is a bigger difference than 207 against 214.

**Only historical data.** Every feature uses only data from before the race, so the model learns from the
same information it will have when predicting, and its test results reflect real performance.

**Shrinkage for small samples.** A win rate from a handful of rides is mostly noise: 2 wins from 3 doesn't
make a 67% jockey. Win rates are shrunk towards the overall average (10%) by adding some average rides to
every record: 20 for jockeys and trainers, 3 for horses (a horse runs far less often).

    rate = (wins + 0.10 × 20) / (rides + 20)

2 from 3 becomes about 17%, no rides at all gives exactly 10%, and as real rides accumulate the observed
rate dominates. (A Bayesian estimate: a prior, the average, updated by the evidence.)

**Relative features.** The official rating (the racing authorities' ability score, in pounds) and the weight
carried only mean something against the other runners, hence the differences from the race average. Horses
hold separate flat, hurdle and chase ratings, so changes are only measured within a type.

**Missing values: imputation plus an indicator.** Some values don't exist yet (no form for a first-time
runner, no jockey booked three days out). Gaps are filled with a neutral value (e.g. form 0.5, midway between
winning and last) and paired with a 0/1 indicator such as `is_debut`, so the model can distinguish a real
average from an imputed one.

## 2. The model

1. **A linear score.** Each feature is multiplied by a learnt **weight** (section 3) and summed. A higher
   score means a better chance.
2. **Softmax within each race.** A race's scores become win probabilities that sum to exactly 100%:

       probability of a runner = e^(its score) / the sum of e^(score) for every runner in the race

   Only differences between scores matter: +1 point makes a runner e ≈ 2.7 times as likely to win.
3. **Probabilities into odds.** Decimal odds = 1 / probability: 25% becomes 4.0, shown as 3/1.

**Why this model.** This is a *conditional logit*: logistic regression adapted to a one-winner-per-group
outcome, and the standard model in racing research. Treating each runner as an independent binary
classification gives probabilities that don't sum to 100% per race (a field might total 130%) and need
rescaling afterwards. It also has few parameters (35 weights), suiting a short history, and each weight
is directly interpretable, e.g. "+0.045 to the score per pound of rating advantage".

**Interaction terms.** A feature that's constant within a race (the ground, the race type) shifts every
score equally and cancels out of the softmax, so it can only enter through an interaction with a runner-level
feature. For example, rating advantage × handicap: in a handicap the weights carried are set to cancel out
the rating gap, so the gap should count for less.

**The challenger: boosted trees (CatBoost).** Since 24 Dec 2026 a second kind of model competes with the
linear one in every training run (section 4), and the better on the test weeks is published. It keeps steps 2
and 3: each runner still gets a score and a race's scores still go through the softmax (CatBoost's
`QuerySoftMax` loss, grouped by race, minimises the same log-loss). Only the score changes: instead of a
weighted sum it is the sum of a few hundred small decision trees (depth 6), each correcting the ones before.
That lets it learn what the linear model needs hand-made terms for (curves such as the squared weight gap, and
interactions such as rating × handicap) and interactions no one wrote down. Race-level facts (field size, going,
race type) now count, through their interactions with runner features. It also takes more features (87, against
35): the ones tried and left out of the linear model, and the jockey and trainer themselves as categories, each
learnt from that jockey's or trainer's earlier rows only. In the first trial (24 Dec, 12 test weeks, 2,976 races)
it beat the linear model by 0.043 log-loss per race (± 0.006), about a quarter of the gap to SP, and the trees
on the linear model's own 35 features beat it by 0.024. What it gives up: no single weight to read off (the
report lists how much each feature moves the scores instead), and the daily rebuild needs CatBoost itself to
price runners.

## 3. Learning the weights

**Objective: log-loss.** The weights are fitted by maximum likelihood: they minimise the **log-loss**, the
average of −ln(probability given to the actual winner) across thousands of past races. Lower is better.
It penalises confident mistakes far more than near misses:

| Probability we gave the winner | −ln(probability) |
|---|---|
| 50% | 0.69 |
| 20% | 1.61 |
| 2% | 3.91 |

For a pricing model, confidently ruling out an eventual winner is the costliest error.

**Regularisation.** With a short history, some features match past results purely by chance, and the fit
would give them large weights (overfitting). An L2 penalty adds the sum of the squared weights to the
log-loss being minimised, so a weight only grows if the data strongly supports it; its strength is tuned on
the validation weeks (section 4).

**Standardisation.** Features have very different ranges (a rating gap ±20 lb, a win rate 0–0.3), so each
is rescaled to mean 0 and standard deviation 1 before fitting: (value − mean) / standard deviation. Examples
from the first model:

| Feature | Mean | Std dev | Example | Standardised |
|---|---|---|---|---|
| Rating vs field (lb) | 0.0 | 5.2 | +8 lb | +1.54 |
| Jockey win rate | 0.109 | 0.045 | 20% | +2.02 |
| Recent form (0 = won, 1 = last) | 0.483 | 0.224 | 0.10 | −1.71 |
| ln(1 + days since run) | 3.18 | 1.29 | 200 days (5.30) | +1.65 |
| First run (0/1) | 0.075 | 0.263 | 1 | +3.52 |

In raw units, +8 lb and a 20% jockey can't be compared; standardised, the 20% jockey is the more unusual of
the two. The penalty then treats all features alike, and their weights are comparable.

## 4. Training and evaluation

Training runs automatically on AWS every Sunday while the history is short (until April 2027), and on the 1st of
every month, early in the morning so the daily rebuild uses the new weights straight away. It uses a time-based
split:

| Races | Used for |
|---|---|
| The first 3 weeks of data | Nothing (see below) |
| Everything in between (train; most of the history, about three years for UK/Irish races) | Fitting the weights |
| The 2 weeks after that (validation) | Tuning the penalty strength |
| The latest 12 weeks (test) | Measuring performance on races it never trained on |

**Why split by time, not at random.** In use, the model always predicts forward from what it has seen. A
random split would let it train on later races and be tested on earlier ones, which flatters it.

**Warm-up period.** Horse history arrives with the race data, going back years, but jockey and trainer win
rates are built from our own collected races, which start in August 2023 for UK/Irish races and August 2026 for
US ones. In a region's first weeks almost every jockey sits at the 10% prior, so those weeks would teach the
model that jockeys don't matter; each region's are left out.

**Refit and promotion.** Each run fits both kinds of model (section 2): the linear one, its penalty tuned on
the validation weeks, and CatBoost, its number of trees chosen on the same weeks (training stops when 200 more
trees haven't improved the validation log-loss). The one with the lower test log-loss is the candidate. It is
compared with the one in use on the same test weeks, and the better is kept. The one in use isn't scored with its saved weights, which may have seen those weeks: its
inputs are refitted on the same train and validation weeks, so the two sets of inputs compete on equal terms.
The report gives the difference race by race with its standard error, saying whether it's beyond noise; the
same comparison tests a new feature locally before it goes in. The winner is then refitted on every race after
the warm-up, and the run saves its weights and a short report (both candidates' test log-loss, against the market and
random picks, calibration, and every feature's weight, or for CatBoost each feature's share of the score; its
trees are saved next to the report as a CatBoost model file).

**One model per region.** UK/Irish and US races each have their own model, with the same features but their own
weights, trained, tested and promoted separately. A trial (21 Dec 2026) compared that with one model for both
that let the US weigh some features differently: the separate US model was clearly better on US races (by 0.023
log-loss per race with only the ratings allowed to differ, 0.009 with sixteen features), and pooling didn't help
UK races. US racing reads differently (time off bends the other way, ratings are on another scale, form and
market history count for less). The US data only starts in August 2026, so its test window is six weeks, not
twelve. Both regions get undervalued flags and their own scorecard; the blend is UK/Irish only for now.

**No look-ahead in the history.** Upcoming races use the latest model. Past races are recalculated daily but
keep the model that was live when they were run, so no model ever scores races from its own training data.
Races before the first model are excluded from evaluation.

## 5. Comparing with the market

**Removing the bookmakers' margin.** The market's odds, turned into probabilities, add up to more than 100%
(typically 115–125% at SP). The extra is the bookmakers' margin, and it has to come off before comparing.
Scaling every horse down evenly isn't right, because bookmakers put more of their margin on the long-odds
horses (the *favourite–longshot bias*). **Shin's method** estimates how unevenly the margin is spread in each
race and takes more of it off the outsiders:

| SP | 1 / odds | Even scale-down | Shin's method |
|---|---|---|---|
| 6/4 (favourite) | 40.0% | 32.1% | 34.6% |
| 5/2 | 28.6% | 23.0% | 24.2% |
| 4/1 | 20.0% | 16.1% | 16.4% |
| 6/1 | 14.3% | 11.5% | 11.2% |
| 10/1 | 9.1% | 7.3% | 6.5% |
| 14/1 | 6.7% | 5.4% | 4.4% |
| 25/1 | 3.8% | 3.1% | 2.0% |
| 50/1 | 2.0% | 1.6% | 0.7% |
| **Total** | **124.4%** | **100%** | **100%** |

(There's no direct formula for it, so the calculation repeats a correction step until the answer stops
changing, about 30 times.)

**Undervalued.** Take a horse we give a 25% chance, at odds of 5/1 (decimal 6.0). If we're right, a £1 bet
returns £6 one time in four: £1.50 on average, a 50% profit. That's its **expected value**. A horse is flagged
when three things hold: its expected value is positive (we rate it more likely than the price says), we give it
at least a 20% chance, and it's priced 5/1 or shorter. Before the race the odds used are the forecast price;
after it, SP.

For the race above, the chance we'd need to give each horse for it to be flagged:

| SP | Decimal | Market's chance (Shin) | Our chance needed to flag it | Set by |
|---|---|---|---|---|
| 6/4 (favourite) | 2.5 | 34.6% | 40.0% | positive expected value |
| 5/2 | 3.5 | 24.2% | 28.6% | positive expected value |
| … | … | … | … | … |
| 50/1 | 51.0 | 0.7% | can't be flagged | longer than 5/1 |

e.g. the favourite: 0.40 × 2.5 − 1 = 0. A 5/1 shot needs 20%: positive value alone would need 16.7%.

**Why this rule (27 Nov).** The first rule (expected value at least +10%, at least a 5% chance, any price) lost
32% on the race-morning flags over the first 449 out-of-sample races (13–26 Nov), and 49% after the race. The
flagged horses won about as often as SP said they would (100 race-morning winners against 98 expected): the losses were the bookmakers' margin, heaviest on longshots, which is
also where our odds are least reliable and most of the flags were. Of 96 rules tried on one week and checked on
the next, the ones that held up in both were strong chances at short prices; this one broke even (−3% over 126
race-morning bets). That's the end of the losses, not an edge: a proper fix compares our probability with the
market's more carefully.

**The blend (built, switches on with more data).** When we disagree with the market, the big disagreements are
mostly our mistakes. The blend weighs the two: score = a × ln(our chance) + b × ln(the market's), turned into
probabilities per race like the model's own scores, with a and b fitted on races our models priced out of sample.
If a comes out near 0, we add nothing the market doesn't know; above 0, the blend leans our way in proportion.
The flag is then decided from the blended chance. On the first 448 races, against the morning forecast,
a = 0.48 and b = 0.61, and the blend beat the forecast on the later days; against SP, a ≈ 0 (SP already knows
what we know). The training job publishes it once it has 1,000 races and still beats the market on the
later ones, and withdraws it if it stops doing so.

## 6. The scorecard: out-of-sample evaluation

The scorecard only uses races outside the model's training data. Each race is evaluated twice:

- **After the race:** our odds against SP, the price right at the start of the race.
- **The site's pick:** our odds as published on the morning of the race (against the forecast
  price), i.e. what a visitor would have seen.

Winnings are always worked out at SP: the forecast is only a prediction, SP is what a bet is paid at. It
reports:

- **Log-loss**, ours and the market's (section 3). Lower is better.
- **Top pick**: how often our most likely horse won, against the market favourite.
- **Calibration**: horses grouped by the chance we gave them, against how often they won. Horses we give
  10–20% should win 10–20% of the time.
- **Flagged horses' winners**: how many won, against how many SP expected (the sum of their SP
  probabilities). If the flags find value, more should win than expected. A z-score says whether the
  difference is bigger than luck would explain (above about 2).
- **Flagged horses' profit**: the return from £1 on every flag, with a 95% range. While the range includes 0%,
  the flags haven't shown they make or lose money.

  For example, 8 flagged horses backed with £1 each at SP:

  | Horse | A | B | C | D | E | F | G | H |
  |---|---|---|---|---|---|---|---|---|
  | SP | 12/1 | 9/2 | 7/1 | 20/1 | 5/1 | 10/1 | 6/1 | 14/1 |
  | Result | Lost | **Won** | Lost | Lost | Lost | Lost | Lost | Lost |
  | Profit | −£1 | +£4.50 | −£1 | −£1 | −£1 | −£1 | −£1 | −£1 |

  That's −£2.50 on £8 staked, a return of −31%, with a 95% range of −166% to +104% (average profit per bet
  ± 1.96 × the spread of the profits / √8). With so few bets one winner more or less changes everything, so
  the range is huge and includes 0%. It narrows as bets accumulate.
- **Did the market come our way?** (closing line value, race-morning view only). Between the morning forecast and
  SP, late information (stable whispers, the going, money from people who know) moves the prices. If our odds
  see some of that coming, the horses we rate above the forecast should tend to shorten and the ones we rate
  below it to drift. The scorecard gives the share of runners that moved our way, against 50% for knowing nothing
  the market doesn't, with a z-score; and for the flags, how often they shortened and their average move. Prices
  are compared as margin-free probabilities, so a change in the overall margin isn't counted as a move. This
  settles much faster than profit: every runner counts, not only winners, and a move says nothing about luck in
  the race itself. The forecast, though, is a printed tipster's prediction, not a price anyone could bet at, and a
  much weaker guide than SP: beating it mostly means being nearer SP than the forecast was. The real test starts
  from the **on-course opening show** (`odds_history` seq 1, a betting market minutes before the off; a runner
  with no show counts at its SP): of the runners we disagree with the show about, the share that moved our way by
  SP. These are in `model_scorecard` and the API, not on the site's pages. First numbers (575 races, 13-30 Nov): 54.3% our way from the forecast (z
  +6.5), but only 46.7% from the opening show (z −4.9). Where we disagree with the on-course market, the late
  money backs the market: so far our disagreements with it are mostly our errors (part may be structural, if we
  rate outsiders higher and outsiders drift).

## 7. Where it stands (27 Nov 2026)

**The model** is scored on four test weeks (30 Oct–26 Nov, 920 races): log-loss 1.97, against 1.73 for SP and
2.17 for picking at random, about 46% of the way from guessing to the market (43% before 27 Nov). Against the
race-morning forecast price, which is a weaker guide than SP, the 13 Nov model was already close (2.08 vs 2.03
over 449 races) and ahead on the flat (2.21 vs 2.24). The 27 Nov model adds six inputs (section 1): the career
win rate and runs, `switched_code`, `rating_diff_x_rated_share` and the two squared terms (a slight help). What
helped most was the **career record** from the source's own counts (16 runs on average, against the 3.4 we'd
seen ourselves), with the race itself taken off in the results file: its win rate alone improved the test
log-loss by 0.011 per race, ten times anything else tried. The first scorecard is in section 5 ("Why this rule").

**Tried and not used yet (27 Nov):** jockey and trainer form over the last 14 and 30 days, the starting stall
(a bias learnt per course, surface and distance), first-time headgear and the source's other race-morning
flags (hot jockey or trainer, wind surgery). None improved the test scores beyond noise with three and a half
months of data, and adding them all made the model slightly worse; they're kept in `runner_features` to try
again with more history.

**Known gaps:** about three and a half months of data; form (finishing positions, course and distance record)
still only covers runs we've seen (up to 6 before our data begins); only career wins and runs come from the
source.
