import { useState } from "react";

import { useDailyScorecard, useScorecardTotals } from "../api";
import { Choice } from "../choice";
import { Status } from "../components";
import { percent, signedPercent } from "../format";
import { usePageMeta } from "../meta";
import { type Bet, RoiChart, lastYear, roiByDay } from "../roi";

// The modelled regions (glue conversions.MODEL_REGIONS). USA and FR were switched off on
// 24 Dec 2026; the picker comes back by itself when a second region is listed again.
const REGIONS = [
  { key: "all", label: "All" },
  { key: "UK_IRE", label: "UK & Ireland" },
  // { key: "USA", label: "USA" },
  // { key: "FR", label: "France" },
];

export default function Scorecard() {
  const [region, setRegion] = useState("all");
  const query = useScorecardTotals("after_race");
  usePageMeta("How Data Jockey's win odds have done against the starting price on UK and Irish races the model wasn't trained on.");
  const row = (query.data ?? []).find((total) => total.race_group === "all" && total.region === region);

  return (
    <>
      <h1>Track record</h1>
      <p className="muted">
        How our win odds have done on races they weren't trained on, judged against the starting price. Lower
        log-loss is better; the market is the bar to beat.
      </p>
      {REGIONS.length > 2 && (
        <div className="controls">
          <Choice options={REGIONS} value={region} onChange={setRegion} />
        </div>
      )}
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
                <tr>
                  <td>Return backing them to place (each-way terms at SP)</td>
                  <td className="num">{signedPercent(row.place_roi_model)}</td>
                  <td className="num">{signedPercent(row.place_roi_market)}</td>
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
      <TopPickRoi region={region} />
    </>
  );
}

const VIEWS = [
  { key: "after_race", label: "After the race", hint: "market = SP" },
  { key: "site_pick", label: "Race morning", hint: "market = forecast" },
];

const BETS: { key: Bet; label: string; title: string }[] = [
  { key: "win", label: "Win", title: "Backed to win at SP" },
  { key: "place", label: "Place", title: "Backed to place: the place half of an each-way bet at SP" },
];

/** Top-pick ROI by race day, ours vs the market's favourite, to win or to place, in one region (or all). */
function TopPickRoi({ region }: { region: string }) {
  const [bet, setBet] = useState<Bet>("win");
  const [view, setView] = useState("after_race");
  const [group, setGroup] = useState("all");
  const [cumulative, setCumulative] = useState(false);
  const query = useDailyScorecard(view, region);
  const rows = query.data ?? [];
  const groups = [...new Set(rows.map((row) => row.race_group))].sort(
    (a, b) => Number(a !== "all") - Number(b !== "all") || a.localeCompare(b),
  );
  // A group the region doesn't have (e.g. no jumps in a flat-only region) shows them all.
  const shownGroup = groups.includes(group) ? group : "all";
  const dayRows = rows.filter((row) => row.race_group === shownGroup);
  const allPoints = roiByDay(dayRows, cumulative, bet);
  const points = lastYear(allPoints);
  const races = points.reduce((total, point) => total + point.races, 0);

  return (
    <section className="panel">
      <h2>Backing the favourite {bet === "place" ? "to place" : "to win"}, day by day</h2>
      <p className="muted small">
        {bet === "place"
          ? "1 unit per race to place at SP on our favourite vs the market's favourite: it pays 1/4 or 1/5 of the odds (standard each-way terms) if the horse finishes in the places. Races with 5+ runners, out-of-sample only. Joint favourites split the unit."
          : "1 unit per race at SP on our favourite vs the market's favourite, out-of-sample races only. Joint favourites split the unit."}
      </p>
      <div className="controls">
        <Choice options={BETS} value={bet} onChange={setBet} />
        <Choice
          options={VIEWS.map((v) => ({ key: v.key, label: v.label, title: v.hint }))}
          value={view}
          onChange={setView}
        />
        {groups.length > 1 && (
          <Choice
            options={groups.map((g) => ({ key: g, label: g.charAt(0).toUpperCase() + g.slice(1) }))}
            value={shownGroup}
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
