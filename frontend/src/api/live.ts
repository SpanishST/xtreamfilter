import { useEffect } from "react";
import { useQueryClient, type InfiniteData, type QueryClient, type QueryKey } from "@tanstack/react-query";

import type { CacheStatusResponse, CategoryProgress, LogEntry, RefreshProgress } from "./types";

/** The server says something every 20 s at least: after this long, the connection is dead. */
const SILENCE_MS = 50_000;
/** How often the connection is checked. Without it, the page asks for its data at this pace. */
const CHECK_MS = 30_000;
/** Wait before trying again a server that refused the connection. */
const RETRY_MS = 5_000;

/** What to ask for again, by what the server says has changed. Only what is on screen is asked at once. */
const QUERIES: Record<string, QueryKey[]> = {
  cart: [["cart"]],
  cache: [["cache-status"], ["monitor", "series"], ["monitor", "movies"]],
  monitor: [["monitor", "series"], ["monitor", "movies"]],
  logs: [["log-counts"], ["logs"]],
  telegram: [["telegram-bot-status"]],
};
/** What may have changed while nobody listened. The status of the cart comes first in every new stream. */
const NOT_HEARD: QueryKey[] = [
  ["database-maintenance-status"],
  ["category-progress"],
  ["browse"],
  ["categories"],
  ...Object.values(QUERIES).flat(),
];

/** Whether Browse still shows the titles of before the refresh. Its last step, the TV guide, changes none of them. */
export function isCatalogueRefreshing(progress?: RefreshProgress): boolean {
  return Boolean(progress?.in_progress) && progress?.phase !== "guide";
}

function askAgain(queryClient: QueryClient, keys: QueryKey[]) {
  for (const queryKey of keys) {
    void queryClient.invalidateQueries({
      queryKey,
      // A long list of logs that someone is reading must not move.
      predicate: (query) =>
        queryKey[0] !== "logs" || ((query.state.data as InfiniteData<LogEntry[]> | undefined)?.pages.length ?? 0) <= 1,
    });
  }
}

/** Replaces an answer. One still on its way is older, and must not come after. */
async function replace(queryClient: QueryClient, queryKey: QueryKey, data: unknown) {
  await queryClient.cancelQueries({ queryKey });
  queryClient.setQueryData(queryKey, data);
}

function connect(queryClient: QueryClient): () => void {
  let source: EventSource | undefined;
  let lastHeard = 0;
  let retry: number | undefined;

  const close = () => {
    window.clearTimeout(retry);
    source?.close();
    source = undefined;
  };
  const open = () => {
    close();
    const stream = new EventSource("/api/events");
    source = stream;
    lastHeard = Date.now();
    const on = (event: string, act: (data: string) => void) =>
      stream.addEventListener(event, (message: MessageEvent<string>) => {
        lastHeard = Date.now();
        act(message.data);
      });
    on("ready", () => askAgain(queryClient, NOT_HEARD));
    on("ping", () => {});
    on("changed", (data) => {
      for (const topic of JSON.parse(data) as string[]) askAgain(queryClient, QUERIES[topic] ?? []);
    });
    on("cart-status", (data) => void replace(queryClient, ["cart-status"], JSON.parse(data)));
    on("maintenance", (data) => void replace(queryClient, ["database-maintenance-status"], JSON.parse(data)));
    on("categories", (data) => {
      const progress = JSON.parse(data) as CategoryProgress;
      const before = queryClient.getQueryData<CategoryProgress>(["category-progress"]);
      void replace(queryClient, ["category-progress"], progress);
      // The update has ended. Not when a rule only made some outdated: their titles have not moved.
      if (!progress.in_progress && (before?.in_progress || !progress.outdated)) {
        askAgain(queryClient, [["browse"], ["categories"]]);
      }
    });
    on("refresh", (data) => {
      const progress = JSON.parse(data) as RefreshProgress;
      const before = queryClient.getQueryData<CacheStatusResponse>(["cache-status"])?.refresh_progress;
      queryClient.setQueryData<CacheStatusResponse>(
        ["cache-status"],
        (status) =>
          status && {
            ...status,
            refresh_progress: progress,
            refresh_in_progress: Boolean(progress.in_progress),
            last_refresh_outcome: progress.status,
            last_refresh_summary: progress.summary,
          },
      );
      if (isCatalogueRefreshing(before) && !isCatalogueRefreshing(progress)) {
        askAgain(queryClient, [["cache-status"], ["browse"], ["categories"]]);
      }
    });
    // The browser connects again on its own, unless the server or a proxy answered with an error.
    stream.onerror = () => {
      if (stream.readyState === EventSource.CLOSED && source === stream) retry = window.setTimeout(open, RETRY_MS);
    };
  };

  // A browser allows six connections to a server, all tabs together: a hidden page gives its own back.
  const follow = () => (document.hidden ? close() : open());
  const check = window.setInterval(() => {
    if (document.hidden) return;
    if (source?.readyState === EventSource.OPEN && Date.now() - lastHeard < SILENCE_MS) return;
    askAgain(queryClient, [["cart-status"], ...NOT_HEARD]);
    open();
  }, CHECK_MS);
  document.addEventListener("visibilitychange", follow);
  follow();
  return () => {
    document.removeEventListener("visibilitychange", follow);
    window.clearInterval(check);
    close();
  };
}

/** Keeps what the pages show up to date, from what the server says. To use once, around every page. */
export function useLiveUpdates() {
  const queryClient = useQueryClient();
  useEffect(() => connect(queryClient), [queryClient]);
}
