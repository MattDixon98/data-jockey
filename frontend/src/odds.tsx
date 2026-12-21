// Odds shown fractional (5/2) or decimal (3.50), one choice for the whole site,
// remembered in localStorage. The API sends every price both ways.

import { useSyncExternalStore } from "react";

import { Choice } from "./choice";

export type OddsFormat = "fractional" | "decimal";

const STORAGE_KEY = "odds-format";
const listeners = new Set<() => void>();

function read(): OddsFormat {
  try {
    return localStorage.getItem(STORAGE_KEY) === "decimal" ? "decimal" : "fractional";
  } catch {
    return "fractional";
  }
}

function write(format: OddsFormat) {
  try {
    localStorage.setItem(STORAGE_KEY, format);
  } catch {
    // Storage blocked (private mode): the choice still holds until a reload.
  }
  current = format;
  listeners.forEach((listener) => listener());
}

let current = read();

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export const useOddsFormat = () => useSyncExternalStore(subscribe, () => current);

/** A price in the chosen format, falling back to the other one if it's missing. */
export function Odds({ fractional, decimal }: { fractional: string | null | undefined; decimal: number | null | undefined }) {
  const format = useOddsFormat();
  const asDecimal = decimal == null ? null : decimal.toFixed(2);
  const shown = format === "decimal" ? (asDecimal ?? fractional) : (fractional ?? asDecimal);
  return <>{shown ?? "–"}</>;
}

export function OddsToggle() {
  const format = useOddsFormat();
  return (
    <Choice<OddsFormat>
      options={[
        { key: "fractional", label: "Fractional", title: "Fractional odds, e.g. 5/2" },
        { key: "decimal", label: "Decimal", title: "Decimal odds (stake included), e.g. 3.50" },
      ]}
      value={format}
      onChange={write}
    />
  );
}
