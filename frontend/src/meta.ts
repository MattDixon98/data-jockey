import { useEffect } from "react";

const SITE = "Data Jockey";
// index.html's description: the fallback for pages that don't give their own.
const DEFAULT_DESCRIPTION = document.querySelector('meta[name="description"]')?.getAttribute("content") ?? "";

/** The tab title ("<title> – Data Jockey", or just the site name) and the meta
 * description for the page on screen. Google renders the app, so it reads these
 * too: each page gets its own entry in the results rather than "Data Jockey". */
export function usePageMeta(title: string | null, description?: string | null) {
  useEffect(() => {
    document.title = title ? `${title} – ${SITE}` : SITE;
    document.querySelector('meta[name="description"]')?.setAttribute("content", description || DEFAULT_DESCRIPTION);
  }, [title, description]);
}
