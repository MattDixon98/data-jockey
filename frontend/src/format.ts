import type { CourseRef } from "./types";

/** Today's date in UK time, YYYY-MM-DD (races are dated in UK time). */
export function todayUk(): string {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "Europe/London" }).format(new Date());
}

export function addDays(date: string, days: number): string {
  const moved = new Date(`${date}T12:00:00Z`);
  moved.setUTCDate(moved.getUTCDate() + days);
  return moved.toISOString().slice(0, 10);
}

export function longDate(date: string): string {
  return new Date(`${date}T12:00:00Z`).toLocaleDateString("en-GB", {
    weekday: "long",
    day: "numeric",
    month: "long",
    year: "numeric",
    timeZone: "UTC",
  });
}

export const percent = (value: number | null, digits = 0): string =>
  value === null ? "–" : `${(value * 100).toFixed(digits)}%`;

export const signedPercent = (value: number | null, digits = 0): string =>
  value === null ? "–" : `${value > 0 ? "+" : ""}${(value * 100).toFixed(digits)}%`;

export function ordinal(position: number): string {
  const teens = position % 100 >= 11 && position % 100 <= 13;
  const suffix = teens ? "th" : ({ 1: "st", 2: "nd", 3: "rd" } as Record<number, string>)[position % 10] ?? "th";
  return `${position}${suffix}`;
}

/** The source's country codes as shown: the four UK nations as UK, Eire as IRE, others as given. */
const COUNTRY_LABELS: Record<string, string> = { ENG: "UK", Scot: "UK", Wale: "UK", Nort: "UK", Eire: "IRE" };

/** "Huntingdon - UK"; just the name when the country is unknown. */
export function courseLabel(course: CourseRef | null | undefined): string {
  if (!course) return "";
  const country = course.country_code ? COUNTRY_LABELS[course.country_code] ?? course.country_code : null;
  return country ? `${course.name} - ${country}` : course.name;
}

export const raceTypeLabel = (type: string | null): string =>
  type ? type.charAt(0) + type.slice(1).toLowerCase().replace(/_/g, " ") : "";
