import { useState } from "react";

import { useDailyScorecard, useScorecard } from "../api";
import { Status } from "../components";
import { percent, signedPercent } from "../format";
import { RoiChart, lastYear, roiByDay } from "../roi";
import type { ScorecardRow } from "../types";

export default function Scorecard() {
  const query = useScorecard();
  const rows = (query.data ?? []).filter(
    (row) => row.period_type === "all" && row.view === "after_race" && row.race_group === "all",
  );
  const row = rows[0];

  return (
    <>
      <h1>Track record</h1>
      <p className="muted">
        How our win odds have done on races they weren't trained on, judged against the starting price. Lower
        log-loss is better; the market is the bar to beat.
      </p>
      <Status query={query}>
        {row ? (
          <section className="panel">
            <p>
              {row.races} races, {row.first_race} to {row.last_race}
            </p>
            <table>
              <thead>
                <tr>
                  <th />
                  <th className="num">Our model</th>
                  <th className="num">Market (SP)</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td>Log-loss (lower is better)</td>
                  <td className="num">{row.log_loss_model?.toFixed(3)}</td>
                  <td className="num">{row.log_loss_market?.toFixed(3)}</td>
                </tr>
                <tr>
                  <td>Favourite / top pick won</td>
                  <td className="num">{percent(row.top_pick_won_model)}</td>
                  <td className="num">{percent(row.top_pick_won_market)}</td>
                </tr>
                <tr>
                  <td>Return backing the favourite / top pick at SP</td>
                  <td className="num">{signedPercent(row.top_pick_roi_model)}</td>
                  <td className="num">{signedPercent(row.top_pick_roi_market)}</td>
                </tr>
              </tbody>
            </table>
            <p>
              Betting every undervalued runner at SP: {row.bets_won} winners from {row.bets} bets, return on
              investment {signedPercent(row.roi)}.
            </p>
          </section>
        ) : (
          <p>No results yet.</p>
        )}
      </Status>
      <MarketMoves rows={query.data ?? []} />
      <TopPickRoi />
    </>
  );
}

/** What a share of runners moving our way says, from its z-score (about 2 = unlikely to be luck). */
function verdict(z: number | null): string {
  if (z === null) {
    return "";
  }
  if (z >= 2) {
    return "More than chance: the late money tends to come round to our view.";
  }
  if (z <= -2) {
    return "Less than chance: the late money tends to back the market, so where we disagree with it we are more often wrong than right.";
  }
  return "Too close to 50% to say either way yet.";
}

/** Closing line value: did prices move our way by the starting price? The on-course opening show is the
 * real test; the printed race-morning forecast is a weaker market, so beating it is not an edge. */
function MarketMoves({ rows }: { rows: ScorecardRow[] }) {
  const row = rows.find(
    (r) => r.period_type === "all" && r.view === "site_pick" && r.race_group === "all",
  );
  if (!row?.moved_runners || row.moved_our_way === null) {
    return null;
  }
  // clv is an average log move; as a change in the chance the market gives: e^clv - 1.
  const chanceChange = (logMove: number | null) => (logMove === null ? null : Math.exp(logMove) - 1);
  const z = (value: number | null) => (value === null ? "" : `; z = ${value.toFixed(1)}`);
  const hasOpen = !!row.open_moved_runners && row.open_moved_our_way !== null;

  return (
    <section className="panel">
      <h2>Did the market come our way?</h2>
      <p>
        If our odds know something the market doesn't, prices should drift towards them before the off. Where
        we disagree with the market, we check which way the price moved by the starting price: 50% our way
        would mean we add nothing, and a z-score beyond about 2 either way is unlikely to be luck.
      </p>
      {hasOpen && (
        <p>
          <strong>From the on-course opening show</strong>, a real betting market minutes before the off,{" "}
          {percent(row.open_moved_our_way)} of the runners we disagreed with moved our way (
          {row.open_moved_runners} runners{z(row.open_moved_our_way_z)}). {verdict(row.open_moved_our_way_z)}
        </p>
      )}
      <p>
        From the printed race-morning forecast, {percent(row.moved_our_way)} moved our way ({row.moved_runners}{" "}
        runners{z(row.moved_our_way_z)}).{" "}
        {hasOpen
          ? "This is the weaker test: the forecast is a tipster's prediction, not a price anyone could bet at, and it is a much poorer guide than the on-course market. Beating it mostly means being nearer the starting price than the forecast was, not an edge over the market."
          : "The forecast is a tipster's prediction, not a price anyone could bet at, so beating it is not yet an edge over the market."}
      </p>
      {row.bets > 0 && row.clv !== null && (
        <p>
          Against the same forecast, our undervalued picks shortened {percent(row.clv_shortened)} of the time,
          and the market's chance for them changed by {signedPercent(chanceChange(row.clv))} on average (95%
          range {signedPercent(chanceChange(row.clv_low))} to {signedPercent(chanceChange(row.clv_high))}).
        </p>
      )}
      <p className="muted">
        This settles much faster than profit, because every runner counts, not only winners.
      </p>
    </section>
  );
}

const VIEWS = [
  { key: "after_race", label: "After the race", hint: "market = SP" },
  { key: "site_pick", label: "Race morning", hint: "market = forecast" },
];

function Choice<T extends string>({ options, value, onChange }: {
  options: { key: T; label: string; title?: string }[];
  value: T;
  onChange: (value: T) => void;
}) {
  return (
    <div className="choice">
      {options.map((option) => (
        <button
          key={option.key}
          className={option.key === value ? "active" : undefined}
          aria-pressed={option.key === value}
          title={option.title}
          onClick={() => onChange(option.key)}
        >
          {option.label}
        </button>
      ))}
    </div>
  );
}

/** Top-pick ROI by race day, ours vs the market's favourite. */
function TopPickRoi() {
  const [view, setView] = useState("after_race");
  const [group, setGroup] = useState("all");
  const [cumulative, setCumulative] = useState(false);
  const query = useDailyScorecard(view);
  const rows = query.data ?? [];
  const groups = [...new Set(rows.map((row) => row.race_group))].sort(
    (a, b) => Number(a !== "all") - Number(b !== "all") || a.localeCompare(b),
  );
  const dayRows = rows.filter((row) => row.race_group === group);
  const allPoints = roiByDay(dayRows, cumulative);
  const points = lastYear(allPoints);
  const races = points.reduce((total, point) => total + point.races, 0);

  return (
    <section className="panel">
      <h2>Backing the favourite, day by day</h2>
      <p className="muted small">
        1 unit per race at SP on our favourite vs the market's favourite, out-of-sample races only. Joint
        favourites split the unit.
      </p>
      <div className="controls">
        <Choice
          options={VIEWS.map((v) => ({ key: v.key, label: v.label, title: v.hint }))}
          value={view}
          onChange={setView}
        />
        {groups.length > 1 && (
          <Choice
            options={groups.map((g) => ({ key: g, label: g.charAt(0).toUpperCase() + g.slice(1) }))}
            value={group}
            onChange={setGroup}
          />
        )}
        <Choice
          options={[
            { key: "total", label: "All time", title: "Everything up to each day: profit so far / races so far" },
            { key: "daily", label: "Daily", title: "Each day on its own: a few races, so noisy" },
          ]}
          value={cumulative ? "total" : "daily"}
          onChange={(choice) => setCumulative(choice === "total")}
        />
      </div>
      <Status query={query}>
        <RoiChart points={points} cumulative={cumulative} />
        {points.length > 0 && (
          <p className="muted small">
            {races} races over {points.length} race days
            {points.length < allPoints.length ? ", the last 12 months" : ""}.
          </p>
        )}
      </Status>
    </section>
  );
}
