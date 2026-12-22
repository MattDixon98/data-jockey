import { useEffect } from "react";

const SITE = "Data Jockey";
// index.html's description: the fallback for pages that don't give their own.
const DEFAULT_DESCRIPTION = document.querySelector('meta[name="description"]')?.getAttribute("content") ?? "";

/** The meta description for the page on screen (Google renders the app, so each
 * page gets its own snippet in the results). The tab title always stays the site name. */
export function usePageMeta(description?: string | null) {
  useEffect(() => {
    document.title = SITE;
    document.querySelector('meta[name="description"]')?.setAttribute("content", description || DEFAULT_DESCRIPTION);
  }, [description]);
}
