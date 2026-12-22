import { useQuery } from "@tanstack/react-query";

import type { Meeting, Pick, RaceDetail, ScorecardRow, SnapshotInfo } from "./types";

async function get<T>(path: string): Promise<T> {
  const response = await fetch(`/api/v1/${path}`);
  if (!response.ok) {
    throw new Error(`${response.status} ${response.statusText}`);
  }
  return response.json();
}

export const useMeetings = (date: string) =>
  useQuery({ queryKey: ["meetings", date], queryFn: () => get<Meeting[]>(`meetings/?date=${date}`) });

export const useUndervalued = (date: string) =>
  useQuery({ queryKey: ["undervalued", date], queryFn: () => get<Pick[]>(`undervalued/?date=${date}`) });

export const useRace = (raceId: string) =>
  useQuery({ queryKey: ["race", raceId], queryFn: () => get<RaceDetail>(`races/${raceId}/`) });

/** The whole-record rows (period_type=all), for one view: one per race group and region. */
export const useScorecardTotals = (view: string) =>
  useQuery({
    queryKey: ["scorecard", "all", view],
    queryFn: () => get<ScorecardRow[]>(`scorecard/?view=${view}&period_type=all`),
  });

/** One row per race day and race group, for one view (after_race or site_pick) and region. */
export const useDailyScorecard = (view: string, region: string) =>
  useQuery({
    queryKey: ["scorecard", "day", view, region],
    queryFn: () => get<ScorecardRow[]>(`scorecard/?view=${view}&period_type=day&region=${region}`),
  });

export const useSnapshotInfo = () =>
  useQuery({ queryKey: ["snapshot"], queryFn: () => get<SnapshotInfo>("snapshot/") });
