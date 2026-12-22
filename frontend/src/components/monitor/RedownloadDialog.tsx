import { useMemo, useState } from "react";
import { toast } from "sonner";
import { Loader2 } from "lucide-react";

import { useRedownload } from "@/api/hooks/monitor";
import type { MonitoredSeries, PreviewEpisode } from "@/api/types";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { episodeLabel } from "@/lib/format";
import { cn } from "@/lib/utils";
import { effectiveSeriesSources } from "./shared";
import { groupBySeason } from "./EpisodesPreviewDialog";

interface RedownloadDialogProps {
  entry: MonitoredSeries;
  /** All preview episodes; only known/downloaded ones are offered. */
  episodes: PreviewEpisode[];
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

const selectionKey = (episode: PreviewEpisode) =>
  `${episode.season ?? "?"}:${episode.episode_num ?? "?"}`;

export function RedownloadDialog({
  entry,
  episodes,
  open,
  onOpenChange,
}: RedownloadDialogProps) {
  const sources = useMemo(() => effectiveSeriesSources(entry), [entry]);
  const [sourceId, setSourceId] = useState(sources[0]?.source_id ?? "");
  const [selected, setSelected] = useState<Set<string>>(new Set());

  const reDownloadable = useMemo(
    () =>
      episodes.filter(
        (episode) => episode.status === "known" || episode.status === "downloaded",
      ),
    [episodes],
  );
  const seasons = useMemo(() => groupBySeason(reDownloadable), [reDownloadable]);

  const redownload = useRedownload();

  const toggleEpisode = (key: string, checked: boolean) => {
    setSelected((previous) => {
      const next = new Set(previous);
      if (checked) next.add(key);
      else next.delete(key);
      return next;
    });
  };

  const toggleSeason = (seasonEpisodes: PreviewEpisode[], checked: boolean) => {
    setSelected((previous) => {
      const next = new Set(previous);
      for (const episode of seasonEpisodes) {
        const key = selectionKey(episode);
        if (checked) next.add(key);
        else next.delete(key);
      }
      return next;
    });
  };

  const submit = async () => {
    if (!sourceId) {
      toast.error("Select a source");
      return;
    }
    if (selected.size === 0) {
      toast.error("Select at least one episode");
      return;
    }
    const payload = [...selected].map((key) => {
      const [season, episodeNum] = key.split(":");
      return { season: season ?? "", episode_num: Number.parseInt(episodeNum ?? "0", 10) };
    });
    try {
      const result = await redownload.mutateAsync({
        id: entry.id,
        sourceId,
        episodes: payload,
      });
      let message = `${result.queued} episode(s) queued for download`;
      if (result.skipped_in_cart > 0) {
        message += `, ${result.skipped_in_cart} already in cart`;
      }
      toast.success(message);
      onOpenChange(false);
    } catch {
      toast.error("Failed to queue re-download");
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>Re-download: {entry.canonical_name || entry.series_name}</DialogTitle>
          <DialogDescription>
            Pick a source and the episodes to queue again — they are added to the cart.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          <div className="space-y-1.5">
            <label htmlFor="rd-source" className="text-sm font-medium">
              Source
            </label>
            {sources.length === 0 ? (
              <p className="text-sm text-muted-foreground">No sources configured</p>
            ) : (
              <Select value={sourceId} onValueChange={setSourceId}>
                <SelectTrigger id="rd-source" className="w-full">
                  <SelectValue placeholder="Select a source" />
                </SelectTrigger>
                <SelectContent>
                  {sources.map((source) => {
                    const extra = source.category || source.series_name || "";
                    return (
                      <SelectItem key={source.source_id} value={source.source_id}>
                        {source.source_name || source.source_id}
                        {extra ? ` — ${extra}` : ""}
                      </SelectItem>
                    );
                  })}
                </SelectContent>
              </Select>
            )}
          </div>

          <div className="space-y-1.5">
            <div className="text-sm font-medium">
              {selected.size > 0
                ? `${selected.size} episode(s) selected for re-download`
                : "Episodes"}
            </div>
            {seasons.length === 0 ? (
              <p className="rounded-md border border-dashed p-4 text-center text-sm text-muted-foreground">
                No episodes available for re-download
              </p>
            ) : (
              <div className="max-h-72 space-y-3 overflow-y-auto rounded-md border p-3">
                {seasons.map(([season, seasonEpisodes]) => {
                  const keys = seasonEpisodes.map(selectionKey);
                  const allChecked = keys.every((key) => selected.has(key));
                  return (
                    <div key={season}>
                      <label className="flex cursor-pointer items-center gap-2 text-sm font-medium">
                        <Checkbox
                          checked={allChecked}
                          onCheckedChange={(checked) =>
                            toggleSeason(seasonEpisodes, checked === true)
                          }
                        />
                        Season {season}
                        <span className="text-xs font-normal text-muted-foreground">
                          {seasonEpisodes.length} episodes
                        </span>
                      </label>
                      <ul className="mt-1 space-y-0.5">
                        {seasonEpisodes.map((episode) => {
                          const key = selectionKey(episode);
                          return (
                            <li key={key}>
                              <label className="flex cursor-pointer items-center gap-2 rounded px-2 py-1 text-sm transition-colors hover:bg-muted/50">
                                <Checkbox
                                  checked={selected.has(key)}
                                  onCheckedChange={(checked) =>
                                    toggleEpisode(key, checked === true)
                                  }
                                />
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
                                    "shrink-0 text-xs",
                                    episode.status === "downloaded"
                                      ? "text-emerald-300"
                                      : "text-muted-foreground",
                                  )}
                                >
                                  {episode.status === "downloaded" ? "Downloaded" : "Known"}
                                </span>
                              </label>
                            </li>
                          );
                        })}
                      </ul>
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button
            onClick={submit}
            disabled={redownload.isPending || selected.size === 0 || sources.length === 0}
          >
            {redownload.isPending && <Loader2 className="animate-spin" aria-hidden />}
            Queue re-download
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
