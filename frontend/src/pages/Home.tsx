import { useState } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { useMeetings, useScorecardTotals, useUndervalued } from "../api";
import { ChanceBadge, isOurFavourite, OurOdds, PlaceBadge, RaceLink, STRONG_CHANCE, Status, ValueBadge } from "../components";
import { addDays, courseLabel, longDate, ordinal, raceTypeLabel, signedPercent, todayUk } from "../format";
import { usePageMeta } from "../meta";
import { Odds } from "../odds";
import { type SortKeys, useSortable } from "../sort";
import type { Meeting, Pick, Race, Runner } from "../types";

const PAGE_SIZE = 10;

/** How far our chance is above the market's, in percentage points. Ranking by
 * the API's `edge` (relative: ours / market's - 1) puts 100/1 outsiders first. */
const gap = (pick: Pick): number => (pick.model_value?.model_prob ?? 0) - (pick.model_value?.market_prob ?? 0);

const PICK_SORT: SortKeys<Pick> = {
  race: (pick) => pick.race.race_time,
  horse: (pick) => pick.horse.name,
  undervalued: (pick) => pick.model_value?.edge,
  market: (pick) => pick.model_value?.market_odds_decimal,
  ours: (pick) => pick.model_odds?.model_odds_decimal,
};

/** Undervalued and our favourite: the horse we rate most likely to win its race. */
const isOurPick = (pick: Pick): boolean => isOurFavourite(pick);

/** How our model has done against the market so far: the return from backing our
 * top pick in every race at SP, minus the market favourite's, as the site showed
 * them on race morning (site_pick), all races. Nothing until the track record loads. */
function VersusMarket() {
  const query = useScorecardTotals("site_pick");
  const row = query.data?.find((total) => total.race_group === "all" && total.region === "all");
  if (row?.top_pick_roi_model == null || row.top_pick_roi_market == null) return null;
  const difference = row.top_pick_roi_model - row.top_pick_roi_market;
  const title = `Backing our top pick in every race at SP: ${signedPercent(row.top_pick_roi_model)}; the market favourite: ${signedPercent(row.top_pick_roi_market)} (${row.races} races).`;
  return (
    <>
      So far, our model performs <strong>{signedPercent(difference)}</strong>{" "}
      <Link to="/scorecard" title={title}>
        against the market
      </Link>
      .
    </>
  );
}

interface PicksTableProps {
  date: string;
  title: string;
  description: React.ReactNode;
  empty: string;
  include?: (pick: Pick) => boolean;
}

/** A day's undervalued runners (all of them, or those `include` keeps), a page
 * at a time: biggest gap between our chance and the market's first, unless a
 * column header says otherwise (a sort covers the whole day, not just the page).
 * Both tables share one /undervalued/ request (same query key). */
function PicksTable({ date, title, description, empty, include }: PicksTableProps) {
  const query = useUndervalued(date);
  const [page, setPage] = useState(0);
  const kept = include ? (query.data ?? []).filter(include) : (query.data ?? []);
  const ranked = [...kept].sort((a, b) => gap(b) - gap(a));
  const { rows: all, header } = useSortable(ranked, PICK_SORT, () => setPage(0));
  const first = page * PAGE_SIZE;
  const picks = all.slice(first, first + PAGE_SIZE);
  const pages = Math.ceil(all.length / PAGE_SIZE);

  return (
    <section className="panel">
      <h2>
        {title} <span className="tag">experimental</span>
      </h2>
      <p className="muted small">
        {description} <VersusMarket />
      </p>
      <Status query={query}>
        {picks.length ? (
          <table>
            <thead>
              <tr>
                {header("race", "Race")}
                {header("horse", "Horse")}
                {header("undervalued", "Undervalued")}
                {header("market", "Market", "num")}
                {header("ours", "Ours", "num")}
              </tr>
            </thead>
            <tbody>
              {picks.map((pick: Pick) => (
                <tr key={pick.ride_id}>
                  <td>
                    <RaceLink id={pick.race.race_id}>
                      {pick.race.race_time} {courseLabel(pick.race.course)}
                    </RaceLink>
                  </td>
                  <td>
                    {pick.horse.name}
                    {pick.finish_position && <div className="muted small">Finished {ordinal(pick.finish_position)}</div>}
                  </td>
                  <td>
                    <ValueBadge runner={pick} /> <ChanceBadge runner={pick} /> <PlaceBadge runner={pick} />
                  </td>
                  <td className="num">
                    <Odds fractional={pick.model_value?.market_odds} decimal={pick.model_value?.market_odds_decimal} />
                  </td>
                  <td className="num">
                    <OurOdds runner={pick} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : (
          <p>{empty}</p>
        )}
        {pages > 1 && (
          <div className="pager">
            <button type="button" onClick={() => setPage(page - 1)} disabled={page === 0}>
              ← Previous
            </button>
            <span className="muted small">
              {first + 1}–{first + picks.length} of {all.length}
            </span>
            <button type="button" onClick={() => setPage(page + 1)} disabled={page >= pages - 1}>
              Next →
            </button>
          </div>
        )}
      </Status>
    </section>
  );
}

/** Crawls made before the market prices a race. */
const EARLY_SNAPSHOTS = ["t-2", "t-3"];

/** A runner with its race, built from the day's meetings. */
interface Contender {
  runner: Runner;
  race: Race;
  course: string;
}

const CONTENDER_SORT: SortKeys<Contender> = {
  race: (row) => row.race.race_time,
  horse: (row) => row.runner.horse.name,
  chance: (row) => row.runner.model_odds?.model_prob,
};

/** Days 2 and 3 ahead have no market prices yet, so nothing can be undervalued:
 * the top picks there are the runners we rate STRONG_CHANCE or more to win,
 * most likely first. Built from the day's meetings (already loaded). */
function StrongChanceTable({ meetings }: { meetings: Meeting[] }) {
  const contenders = meetings
    .flatMap((meeting) =>
      meeting.races.flatMap((race) =>
        race.runners.map((runner) => ({ runner, race, course: courseLabel(meeting.course) })),
      ),
    )
    .filter(({ runner }) => runner.status === "RUNNER" && (runner.model_odds?.model_prob ?? 0) >= STRONG_CHANCE)
    .sort((a, b) => (b.runner.model_odds?.model_prob ?? 0) - (a.runner.model_odds?.model_prob ?? 0));
  const { rows, header } = useSortable(contenders, CONTENDER_SORT);

  return (
    <section className="panel">
      <h2>
        Our Top Picks <span className="tag">experimental</span>
      </h2>
      <p className="muted small">
        Horses we rate {STRONG_CHANCE * 100}% or more to win. The market hasn't priced these races yet, so they aren't value picks. Odds are normally realsed the day before jump.
      </p>
      {rows.length ? (
        <table>
          <thead>
            <tr>
              {header("race", "Race")}
              {header("horse", "Horse")}
              {header("chance", "Chance")}
              <th className="num">Ours</th>
            </tr>
          </thead>
          <tbody>
            {rows.map(({ runner, race, course }) => (
              <tr key={runner.ride_id}>
                <td>
                  <RaceLink id={race.race_id}>
                    {race.race_time} {course}
                  </RaceLink>
                </td>
                <td>{runner.horse.name}</td>
                <td>
                  <ChanceBadge runner={runner} /> <PlaceBadge runner={runner} />
                </td>
                <td className="num">
                  <OurOdds runner={runner} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      ) : (
        <p>No horse we rate {STRONG_CHANCE * 100}% or more to win on this day.</p>
      )}
    </section>
  );
}

function MeetingCard({ meeting }: { meeting: Meeting }) {
  return (
    <section className="panel">
      <h2>{courseLabel(meeting.course)}</h2>
      <p className="muted">
        {[meeting.going, meeting.surface_summary].filter(Boolean).join(" · ")}
      </p>
      <table>
        <thead>
          <tr>
            <th>Time</th>
            <th>Race</th>
            <th>Our pick</th>
            <th className="num">Runners</th>
          </tr>
        </thead>
        <tbody>
          {meeting.races.map((race) => {
            const top = race.runners.find((runner) => runner.model_odds?.model_rank === 1);
            const winner = race.runners.find((runner) => runner.finish_position === 1);
            return (
              <tr key={race.race_id}>
                <td>{race.race_time}</td>
                <td>
                  <RaceLink id={race.race_id}>{race.name}</RaceLink>
                  <div className="muted small">
                    {[raceTypeLabel(race.race_type), race.distance].filter(Boolean).join(" · ")}
                  </div>
                </td>
                <td>
                  {top ? (
                    <>
                      {top.horse.name} (<OurOdds runner={top} />)
                    </>
                  ) : (
                    <span className="muted">–</span>
                  )}
                  {winner && <div className="muted small">Won: {winner.horse.name}</div>}
                </td>
                <td className="num">{race.runners.length}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </section>
  );
}

export default function Home() {
  const [params, setParams] = useSearchParams();
  const today = todayUk();
  const date = params.get("date") ?? today;
  const meetings = useMeetings(date);
  usePageMeta();
  // Changing day drops the course filter: that course may not race on the new day.
  const go = (to: string) => setParams(to === today ? {} : { date: to });
  // Races crawled 2 or 3 days ahead (t-2, t-3) have no market prices yet, so
  // nothing can be undervalued: their top picks are our strongest chances instead.
  const races = (meetings.data ?? []).flatMap((meeting) => meeting.races);
  const beforeMarket = races.length > 0 && races.every((race) => EARLY_SNAPSHOTS.includes(race.snapshot));

  // One course at a time. The choice lives in the URL (?course=Ascot) so it
  // survives a refresh and the back button; with none chosen, or one not racing
  // that day, it's the first course in the list.
  const labels = new Map((meetings.data ?? []).map((meeting) => [meeting.course?.name ?? "", courseLabel(meeting.course)]));
  const courses = [...labels.keys()].filter(Boolean);
  const wanted = params.get("course");
  const course = wanted && courses.includes(wanted) ? wanted : courses[0];
  const shown = (meetings.data ?? []).filter((meeting) => meeting.course?.name === course);
  const pickCourse = (name: string) =>
    setParams((current) => {
      const next = new URLSearchParams(current);
      next.set("course", name);
      return next;
    });

  return (
    <>
      <div className="daybar">
        <button onClick={() => go(addDays(date, -1))} aria-label="Previous day">
          ←
        </button>
        <h1>{longDate(date)}</h1>
        <div className="daybar-end">
          {date !== today && <button onClick={() => go(today)}>Today</button>}
          <button onClick={() => go(addDays(date, 1))} aria-label="Next day">
            →
          </button>
        </div>
      </div>
      {beforeMarket ? (
        <StrongChanceTable key={`chance-${date}`} meetings={meetings.data ?? []} />
      ) : (
        // Keyed by date so a new day starts back on page 1.
        <PicksTable
          key={`picks-${date}`}
          date={date}
          title="Our Top Picks"
          description="Undervalued horses we also rate most likely to win their race."
          empty="No picks on this day."
          include={isOurPick}
        />
      )}
      <Status query={meetings}>
        {meetings.data?.length ? (
          <>
            <label className="course-filter">
              Course{" "}
              <select value={course} onChange={(event) => pickCourse(event.target.value)}>
                {courses.map((name) => (
                  <option key={name} value={name}>
                    {labels.get(name)}
                  </option>
                ))}
              </select>
            </label>
            {shown.map((meeting) => (
              <MeetingCard key={meeting.meeting_id} meeting={meeting} />
            ))}
          </>
        ) : (
          <p>No UK or Irish racing on this day.</p>
        )}
      </Status>
    </>
  );
}
