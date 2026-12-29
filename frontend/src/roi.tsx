// Top-pick ROI over time: 1 unit per race at SP on our favourite vs the market's, to win
// or to place, from the daily scorecard rows (period_type=day). A plain SVG chart, no chart library.

import { useCallback, useState } from "react";

import { signedPercent } from "./format";
import type { ScorecardRow } from "./types";

export interface RoiPoint {
  day: string;
  races: number;
  model: number | null;
  market: number | null;
}

type Line = "model" | "market";

/** To win (top_pick_*), or to place on each-way terms (place_*, races with 5+ runners only). */
export type Bet = "win" | "place";

/** A day's ROI, profit and races staked on, for one bet and line. */
function dayResult(row: ScorecardRow, bet: Bet, line: Line) {
  if (bet === "place") {
    return {
      roi: line === "model" ? row.place_roi_model : row.place_roi_market,
      profit: line === "model" ? row.place_profit_model : row.place_profit_market,
      races: row.place_races ?? 0,
    };
  }
  return {
    roi: line === "model" ? row.top_pick_roi_model : row.top_pick_roi_market,
    profit: line === "model" ? row.top_pick_profit_model : row.top_pick_profit_market,
    races: row.races,
  };
}

// Ours in the site's accent green, the market as the muted, dashed benchmark.
export const LINES: { key: Line; label: string; className: string }[] = [
  { key: "model", label: "Our favourite", className: "ours" },
  { key: "market", label: "Market favourite", className: "market" },
];

/**
 * One point per race day, ROI per unit staked. Cumulative = total profit so far /
 * races so far (each strategy stakes 1 unit per race); a day without a profit for
 * a line doesn't count towards that line.
 */
export function roiByDay(rows: ScorecardRow[], cumulative: boolean, bet: Bet = "win"): RoiPoint[] {
  const days = [...rows].sort((a, b) => a.period.localeCompare(b.period));
  if (!cumulative) {
    return days.map((row) => ({
      day: row.period,
      races: dayResult(row, bet, "model").races,
      model: dayResult(row, bet, "model").roi,
      market: dayResult(row, bet, "market").roi,
    }));
  }
  const totals = { model: { profit: 0, races: 0 }, market: { profit: 0, races: 0 } };
  const running = (row: ScorecardRow, line: Line): number | null => {
    const total = totals[line];
    const { profit, races } = dayResult(row, bet, line);
    if (profit !== null) {
      total.profit += profit;
      total.races += races;
    }
    return total.races ? total.profit / total.races : null;
  };
  return days.map((row) => ({
    day: row.period,
    races: dayResult(row, bet, "model").races,
    model: running(row, "model"),
    market: running(row, "market"),
  }));
}

/**
 * The last 12 months of points (days after the same date a year before the last day):
 * the chart is a rolling year once there's more than that. Cumulative values keep
 * counting from the first day, only the display is cut.
 */
export function lastYear(points: RoiPoint[]): RoiPoint[] {
  if (!points.length) return points;
  const start = new Date(`${points[points.length - 1].day}T12:00:00Z`);
  start.setUTCFullYear(start.getUTCFullYear() - 1);
  const from = start.toISOString().slice(0, 10);
  return points.filter((point) => point.day > from);
}

/**
 * Round tick values (1, 2, 2.5 or 5 × 10^n apart) from a tick at or below min to one at
 * or above max, so every value sits inside the axis: the finest step that needs at most
 * `intervals` gaps, so the axis hugs the data instead of jumping to the next power of ten.
 */
function ticks(min: number, max: number, intervals = 5): number[] {
  const span = max - min || 0.01;
  const magnitude = 10 ** Math.floor(Math.log10(span / intervals));
  const steps = [1, 2, 2.5, 5, 10, 20].map((m) => m * magnitude);
  const bounds = (step: number) => [
    Math.floor(Number((min / step).toFixed(10))),
    Math.ceil(Number((max / step).toFixed(10))),
  ];
  const step = steps.find((s) => bounds(s)[1] - bounds(s)[0] <= intervals) ?? steps[steps.length - 1];
  const [first, last] = bounds(step);
  const values = [];
  for (let i = first; i <= last; i++) values.push(Number((i * step).toFixed(10)));
  return values;
}

const shortDate = (day: string): string =>
  new Date(`${day}T12:00:00Z`).toLocaleDateString("en-GB", { day: "numeric", month: "short", timeZone: "UTC" });

const DAY = 86_400_000;
// Before the chart has been measured, and the room each x-axis label needs (13px text:
// "24 Nov" or "Sept 2027", plus a gap). The chart draws at its real width, so text stays
// 13px on any screen and narrow screens just get fewer labels.
const FALLBACK_WIDTH = 640;
const MIN_LABEL_GAP = 64;
const MAX_LABELS = 12;
const MARGIN = { top: 12, right: 36, bottom: 28, left: 52 };

/** The width an element is drawn at, kept up to date as it resizes. */
function useWidth(): [(node: HTMLElement | null) => (() => void) | undefined, number] {
  const [width, setWidth] = useState(0);
  const ref = useCallback((node: HTMLElement | null) => {
    if (!node) return undefined;
    const observer = new ResizeObserver(([entry]) => setWidth(Math.round(entry.contentRect.width)));
    observer.observe(node);
    return () => observer.disconnect();
  }, []);
  return [ref, width];
}

interface Tick {
  time: number;
  label: string;
}

// Calendar steps for the x-axis, finest first: every n days, then the 1st of every
// n months (Jan-aligned, so 3 months = quarters).
const DAY_STEPS = [1, 2, 3, 4, 5, 7];
const MONTH_STEPS = [1, 2, 3, 6, 12];

// "Dec", with the year on January and on the ends ("Nov 2026"), so every year is named.
const monthLabel = (time: number, withYear = false): string =>
  new Date(time).toLocaleDateString("en-GB", {
    month: "short",
    year: withYear || new Date(time).getUTCMonth() === 0 ? "numeric" : undefined,
    timeZone: "UTC",
  });

const monthOf = (time: number): number => new Date(time).getUTCFullYear() * 12 + new Date(time).getUTCMonth();

/** The 1st of every `months` months (Jan-aligned) strictly between tMin and tMax (both at 12:00 UTC). */
function monthTicks(tMin: number, tMax: number, months: number): Tick[] {
  const ticks: Tick[] = [];
  const start = new Date(tMin);
  for (let month = start.getUTCFullYear() * 12 + start.getUTCMonth() + 1; ; month++) {
    const time = Date.UTC(Math.floor(month / 12), month % 12, 1, 12);
    if (time >= tMax) break;
    if (month % months === 0) ticks.push({ time, label: monthLabel(time) });
  }
  return ticks;
}

const dayTick = (time: number): Tick => ({ time, label: shortDate(new Date(time).toISOString().slice(0, 10)) });

/**
 * Evenly spaced day labels, `step` days apart, counted back from the last day; the
 * first day gets a label only if it falls on the step.
 */
function dayTicksFromEnd(tMin: number, tMax: number, step: number): Tick[] {
  const ticks: Tick[] = [];
  for (let time = tMax; time >= tMin; time -= step * DAY) ticks.unshift(dayTick(time));
  return ticks;
}

/**
 * The x-axis labels, always evenly spaced. Up to a week apart: the finest of
 * `DAY_STEPS` whose labels have room and that keeps the total within `maxLabels`, counted
 * back from the last day, so the axis only shifts along by a day each morning (the first
 * day is labelled only when it falls on the step). Beyond that, calendar months: always
 * the first and last day, plus the 1st of every n months; a month tick too close to an
 * end to fit a label, or in the same month as an end, is dropped.
 */
function xTicks(tMin: number, tMax: number, maxLabels: number, x: (time: number) => number): Tick[] {
  const first = dayTick(tMin);
  if (tMax === tMin) return [first];
  const spanDays = Math.round((tMax - tMin) / DAY);
  const fits = (days: number) =>
    x(tMin + days * DAY) - x(tMin) >= MIN_LABEL_GAP && Math.floor(spanDays / days) + 1 <= maxLabels;
  const dayStep = DAY_STEPS.find((days) => days <= spanDays && fits(days));
  if (dayStep) return dayTicksFromEnd(tMin, tMax, dayStep);
  const last = dayTick(tMax);
  for (const step of MONTH_STEPS.map((months) => ({ months }))) {
    // Months are 28-31 days: 30 is close enough to tell whether their labels fit.
    if (x(tMin + step.months * 30 * DAY) - x(tMin) < MIN_LABEL_GAP) continue;
    const roomy = (tick: Tick) => x(tick.time) - x(tMin) >= MIN_LABEL_GAP && x(tMax) - x(tick.time) >= MIN_LABEL_GAP;
    const ownMonth = (tick: Tick) => monthOf(tick.time) !== monthOf(tMin) && monthOf(tick.time) !== monthOf(tMax);
    const inner = monthTicks(tMin, tMax, step.months).filter((tick) => roomy(tick) && ownMonth(tick));
    if (inner.length + 2 > maxLabels) continue;
    return [{ time: tMin, label: monthLabel(tMin, true) }, ...inner, { time: tMax, label: monthLabel(tMax, true) }];
  }
  return [first, last];
}

export function RoiChart({ points, cumulative }: { points: RoiPoint[]; cumulative: boolean }) {
  // The hovered day stays set after the pointer leaves, so the cursor and tooltip
  // fade out where they were instead of vanishing.
  const [hovered, setHovered] = useState(Number.MAX_SAFE_INTEGER);
  const [active, setActive] = useState(false);
  const [pointer, setPointer] = useState(0);
  const [wrapRef, measured] = useWidth();
  const values = points.flatMap((point) => [point.model, point.market]).filter((v): v is number => v !== null);
  if (!points.length || !values.length) return <p className="muted">No daily results yet.</p>;

  const times = points.map((point) => Date.parse(`${point.day}T12:00:00Z`));
  const tMin = times[0];
  const tMax = times[times.length - 1];
  const tSpan = tMax - tMin || 1;
  const WIDTH = measured || FALLBACK_WIDTH;
  const plotWidth = WIDTH - MARGIN.left - MARGIN.right;
  // Shorter on phones, so the lines don't flatten out on a wide screen or tower on a narrow one.
  const plotHeight = Math.round(Math.min(280, Math.max(180, WIDTH * 0.32)));
  // Fitted to the data, always including 0 (break-even), so the zero line is on the chart.
  const yTicks = ticks(Math.min(0, ...values), Math.max(0, ...values));
  const yMin = yTicks[0];
  const yMax = yTicks[yTicks.length - 1];
  const HEIGHT = MARGIN.top + plotHeight + MARGIN.bottom;
  const axisY = MARGIN.top + plotHeight;
  const xAt = (time: number) => MARGIN.left + (tMax > tMin ? ((time - tMin) / tSpan) * plotWidth : plotWidth / 2);
  const x = (i: number) => xAt(times[i]);
  const maxLabels = Math.min(MAX_LABELS, Math.floor(plotWidth / MIN_LABEL_GAP) + 1);
  const labels = xTicks(tMin, tMax, maxLabels, xAt);
  const y = (value: number) => MARGIN.top + ((yMax - value) / (yMax - yMin || 1)) * plotHeight;

  const path = (line: Line) =>
    points
      .map((point, i) => (point[line] === null ? null : `${x(i).toFixed(1)},${y(point[line]!).toFixed(1)}`))
      .filter(Boolean)
      .join(" ");

  // The nearest day to the pointer, in the SVG's own coordinates; the tooltip
  // follows the pointer itself.
  const onPointerMove = (event: React.PointerEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const fraction = Math.min(1, Math.max(0, (event.clientX - box.left) / box.width));
    const pointerX = fraction * WIDTH;
    let nearest = 0;
    points.forEach((_, i) => {
      if (Math.abs(x(i) - pointerX) < Math.abs(x(nearest) - pointerX)) nearest = i;
    });
    setHovered(nearest);
    setPointer(fraction);
    setActive(true);
  };

  const latest = points[points.length - 1];
  const index = Math.min(hovered, points.length - 1);
  const shown = points[index];
  const showDots = active || points.length === 1;
  // The tooltip sits beside the pointer, on whichever side has more room.
  const flip = pointer > 0.6;
  // Changes when the data does (another view, race group or mode), so the lines fade in again.
  const dataKey = points.map((point) => `${point.day}:${point.model}:${point.market}`).join("|");
  const on = (className: string, visible: boolean) => (visible ? `${className} on` : className);

  return (
    <>
      <div className="legend">
        <span className="muted">{cumulative ? "To date" : `Last day, ${shortDate(latest.day)}`}</span>
        {LINES.map((line) => (
          <span key={line.key}>
            <span className={`swatch ${line.className}`} />
            {line.label} <strong>{signedPercent(latest[line.key], 1)}</strong>
          </span>
        ))}
      </div>
      <div className="chart-wrap" ref={wrapRef}>
        <svg
          className="chart"
          viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
          role="img"
          aria-label="Return on investment by race day, our favourite vs the market favourite"
          onPointerMove={onPointerMove}
          onPointerLeave={() => setActive(false)}
        >
          {yTicks.map((tick) => (
            <g key={tick}>
              <line
                x1={MARGIN.left}
                x2={WIDTH - MARGIN.right}
                y1={y(tick)}
                y2={y(tick)}
                className={tick === 0 ? "axis zero" : "axis"}
              />
              <text x={MARGIN.left - 8} y={y(tick)} dy="0.32em" textAnchor="end">
                {signedPercent(tick)}
              </text>
            </g>
          ))}
          {labels.map((tick) => (
            <g key={tick.time}>
              <line x1={xAt(tick.time)} x2={xAt(tick.time)} y1={axisY} y2={axisY + 4} className="axis" />
              <text x={xAt(tick.time)} y={axisY + 18} textAnchor="middle">
                {tick.label}
              </text>
            </g>
          ))}
          <line
            y1={MARGIN.top}
            y2={MARGIN.top + plotHeight}
            className={on("cursor", active)}
            style={{ transform: `translateX(${x(index)}px)` }}
          />
          <g key={dataKey} className="lines">
            {LINES.map((line) => (
              <g key={line.key} className={`series ${line.className}`}>
                <polyline points={path(line.key)} />
              </g>
            ))}
          </g>
          {LINES.map((line) => {
            const value = shown[line.key];
            if (value === null) return null;
            return (
              <g key={line.key} className={`series ${line.className}`}>
                <circle
                  r={4.5}
                  className={on("dot", showDots)}
                  style={{ transform: `translate(${x(index)}px, ${y(value)}px)` }}
                />
              </g>
            );
          })}
        </svg>
        <div
          className={on("tooltip", active)}
          aria-hidden={!active}
          style={{
            left: `${pointer * 100}%`,
            transform: flip ? "translateX(calc(-100% - 16px))" : "translateX(16px)",
          }}
        >
          <div className="tooltip-head">
            {shortDate(shown.day)} · {shown.races} races
          </div>
          {LINES.map((line) => (
            <div key={line.key} className="tooltip-row">
              <span>
                <span className={`swatch ${line.className}`} />
                {line.label}
              </span>
              <strong>{signedPercent(shown[line.key], 1)}</strong>
            </div>
          ))}
          {cumulative && <div className="muted small">All time, up to this day</div>}
        </div>
      </div>
    </>
  );
}
