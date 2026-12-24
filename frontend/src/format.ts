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

/**
 * The source's country codes as shown, always two letters: the four UK nations as UK, Eire as IE, the source's
 * three-letter racing codes as ISO 3166 (USA → US, AUS → AU...); two-letter codes as given.
 */
const COUNTRY_LABELS: Record<string, string> = {
  ENG: "UK", Scot: "UK", Wale: "UK", Nort: "UK", Eire: "IE",
  USA: "US", CAN: "CA", AUS: "AU", SAF: "ZA", JPN: "JP", GER: "DE", ITY: "IT", ARG: "AR", BRZ: "BR",
  CHI: "CL", URU: "UY", PER: "PE", UAE: "AE", KSA: "SA", BHR: "BH", QAT: "QA", SIN: "SG", MAC: "MO",
  KOR: "KR", IND: "IN", TUR: "TR", SWE: "SE", NOR: "NO", DEN: "DK", SPA: "ES", HOL: "NL", BEL: "BE",
  SWI: "CH", AUT: "AT", CZE: "CZ", POL: "PL", HUN: "HU", MOR: "MA",
};

/** Off while only UK/IRE is shown (USA and FR switched off 24 Dec 2026): set true to bring the tag back. */
const SHOW_COUNTRY = false;

/** "Huntingdon" (or "Huntingdon - UK" with SHOW_COUNTRY); just the name when the country is unknown. */
export function courseLabel(course: CourseRef | null | undefined): string {
  if (!course) return "";
  if (!SHOW_COUNTRY) return course.name;
  const country = course.country_code ? COUNTRY_LABELS[course.country_code] ?? course.country_code : null;
  return country ? `${course.name} - ${country}` : course.name;
}

export const raceTypeLabel = (type: string | null): string =>
  type ? type.charAt(0) + type.slice(1).toLowerCase().replace(/_/g, " ") : "";
