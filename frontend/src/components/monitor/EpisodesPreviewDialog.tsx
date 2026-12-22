import { Loader2, RotateCcw } from "lucide-react";

import { useSeriesEpisodes } from "@/api/hooks/monitor";
import type { MonitoredSeries, PreviewEpisode } from "@/api/types";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { episodeLabel } from "@/lib/format";
import { cn } from "@/lib/utils";

interface EpisodesPreviewDialogProps {
  entry: MonitoredSeries;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** Called with the re-downloadable episodes; the parent swaps in the re-download dialog. */
  onReddownload: (episodes: PreviewEpisode[]) => void;
}

const STATUS_CLASS: Record<string, string> = {
  new: "bg-primary/15 text-primary",
  downloaded: "bg-emerald-500/15 text-emerald-300",
  known: "bg-muted text-muted-foreground",
};

const STATUS_LABEL: Record<string, string> = {
  new: "New",
  downloaded: "Downloaded",
  known: "Known",
};

/** Group episodes by season, seasons sorted numerically. */
export function groupBySeason(episodes: PreviewEpisode[]): [string, PreviewEpisode[]][] {
  const groups = new Map<string, PreviewEpisode[]>();
  for (const episode of episodes) {
    const key = String(episode.season ?? "?");
    const bucket = groups.get(key);
    if (bucket) bucket.push(episode);
    else groups.set(key, [episode]);
  }
  return [...groups.entries()].sort(
    (a, b) => (Number.parseInt(a[0], 10) || 0) - (Number.parseInt(b[0], 10) || 0),
  );
}

export function EpisodesPreviewDialog({
  entry,
  open,
  onOpenChange,
  onReddownload,
}: EpisodesPreviewDialogProps) {
  const { data, isLoading, isError } = useSeriesEpisodes(open ? entry.id : null);
  const episodes = data?.episodes ?? [];
  const reDownloadable = episodes.filter(
    (episode) => episode.status === "known" || episode.status === "downloaded",
  );

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>Episode preview: {entry.canonical_name || entry.series_name}</DialogTitle>
          <DialogDescription>
            {isLoading
              ? "Loading episodes…"
              : data
                ? `Total: ${data.episodes.length} episodes — ${data.new_count} new (would be downloaded on next check)`
                : ""}
          </DialogDescription>
        </DialogHeader>

        {isLoading && (
          <div className="flex justify-center py-10" role="status" aria-label="Loading episodes">
            <Loader2 className="size-6 animate-spin text-muted-foreground" aria-hidden />
          </div>
        )}

        {isError && (
          <p className="rounded-md border border-destructive/30 bg-destructive/10 p-4 text-sm text-destructive">
            Failed to load episode preview.
          </p>
        )}

        {data && (
          <div className="space-y-4">
            {groupBySeason(episodes).map(([season, seasonEpisodes]) => (
              <section key={season}>
                <h3 className="mb-1.5 text-sm font-semibold text-muted-foreground">
                  Season {season} ({seasonEpisodes.length} episodes)
                </h3>
                <ul className="divide-y divide-border/60 rounded-md border">
                  {seasonEpisodes.map((episode, index) => {
                    const status = String(episode.status ?? "known");
                    return (
                      <li
                        key={`${episode.season}-${episode.episode_num}-${index}`}
                        className="flex items-center gap-3 px-3 py-2 text-sm"
                      >
                        <span className="shrink-0 font-mono text-xs text-muted-foreground">
                          {episodeLabel(
                            Number(episode.season),
                            Number(episode.episode_num),
                          )}
                        </span>
                        <span className="min-w-0 flex-1 truncate">
                          {episode.title || `Episode ${episode.episode_num ?? ""}`}
                        </span>
                        <span
                          className={cn(
                            "shrink-0 rounded px-2 py-0.5 text-xs font-medium",
                            STATUS_CLASS[status] ?? STATUS_CLASS.known,
                          )}
                        >
                          {STATUS_LABEL[status] ?? status}
                        </span>
                      </li>
                    );
                  })}
                </ul>
              </section>
            ))}
          </div>
        )}

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Close
          </Button>
          {reDownloadable.length > 0 && (
            <Button onClick={() => onReddownload(reDownloadable)}>
              <RotateCcw aria-hidden />
              Re-download
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
