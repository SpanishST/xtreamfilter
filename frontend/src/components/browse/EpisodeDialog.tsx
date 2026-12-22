import { useMemo, useState } from "react";
import { toast } from "sonner";
import { ListPlus, Loader2, Play, Plus } from "lucide-react";

import type { SeriesEpisode } from "@/api/types";
import { useAddToCart, useSeriesEpisodesForCart } from "@/api/hooks/browse";
import { useMonitoredSeries } from "@/api/hooks/monitor";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { useSyncedForm } from "@/lib/useSyncedForm";

import type { CartSourceOption, PlayTarget } from "./types";

interface EpisodeTarget {
  sourceId: string;
  seriesId: string;
  seriesName: string;
  icon: string;
  group: string;
  /** Present for grouped titles — enables the source selector. */
  allSources?: CartSourceOption[];
}

interface EpisodeDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  target: EpisodeTarget;
  sourceNames: Record<string, string>;
  onPlayEpisode: (target: PlayTarget) => void;
}

/** Mirrors the legacy `_findMonitoredCanonical` lookup. */
function findMonitoredCanonical(
  monitored: { canonical_name?: string | null; series_name?: string; source_id?: string | null; series_id?: string; monitor_sources?: { source_id: string; series_ref?: string | null }[] }[],
  sourceId: string,
  seriesId: string,
  seriesName: string,
): string | null {
  const normName = (seriesName || "").toLowerCase().trim();
  for (const entry of monitored) {
    if (!entry.canonical_name) continue;
    if ((entry.monitor_sources ?? []).some((ms) => ms.source_id === sourceId && ms.series_ref === seriesId)) {
      return entry.canonical_name;
    }
    if (entry.source_id === sourceId && entry.series_id === seriesId) {
      return entry.canonical_name;
    }
    if (normName && (entry.series_name || "").toLowerCase().trim() === normName) {
      return entry.canonical_name;
    }
  }
  return null;
}

export function EpisodeDialog({ open, onOpenChange, target, sourceNames, onPlayEpisode }: EpisodeDialogProps) {
  const allSources = target.allSources ?? [];
  const multipleSources = allSources.length > 1;

  const [sourceId, setSourceId] = useState(target.sourceId);
  const [seriesId, setSeriesId] = useState(target.seriesId);
  const [icon, setIcon] = useState(target.icon);
  const [group, setGroup] = useState(target.group);
  const [folderName, setFolderName] = useState("");
  const [selected, setSelected] = useState<Set<string>>(new Set());

  const monitored = useMonitoredSeries();
  const episodes = useSeriesEpisodesForCart(sourceId, seriesId);
  const addToCart = useAddToCart();

  const canonical = useMemo(() => {
    const list = monitored.data?.series ?? [];
    return findMonitoredCanonical(list, sourceId, seriesId, target.seriesName);
  }, [monitored.data, sourceId, seriesId, target.seriesName]);

  // Prefill the folder name with the monitored canonical title (render-phase sync).
  useSyncedForm(canonical ?? target.seriesName, setFolderName);

  const seasonEntries = Object.entries(episodes.data?.seasons ?? {});

  const toggleEpisode = (streamId: string) =>
    setSelected((prev) => {
      const next = new Set(prev);
      if (next.has(streamId)) next.delete(streamId);
      else next.add(streamId);
      return next;
    });

  const basePayload = (extra: Record<string, unknown>) => ({
    source_id: sourceId,
    series_id: seriesId,
    content_type: "series",
    name: folderName.trim() || target.seriesName,
    series_name: folderName.trim() || target.seriesName,
    monitor_canonical: canonical || null,
    icon,
    group,
    ...extra,
  });

  const addAll = async () => {
    try {
      const result = await addToCart.mutateAsync(basePayload({ add_mode: "series" }));
      toast.success(`Added ${result.added ?? 0} episodes to cart`);
      onOpenChange(false);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Failed to add episodes");
    }
  };

  const addSeason = async (seasonNum: string) => {
    try {
      const result = await addToCart.mutateAsync(basePayload({ add_mode: "season", season_num: seasonNum }));
      toast.success(`Added ${result.added ?? 0} episodes (Season ${seasonNum}) to cart`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Failed to add season");
    }
  };

  const addSelected = async () => {
    const chosen = seasonEntries
      .flatMap(([season, list]) => list.map((ep) => ({ season, ep })))
      .filter(({ ep }) => selected.has(String(ep.stream_id)));
    if (chosen.length === 0) {
      toast.info("No episodes selected");
      return;
    }
    let added = 0;
    for (const { season, ep } of chosen) {
      try {
        await addToCart.mutateAsync(
          basePayload({
            add_mode: "episode",
            stream_id: String(ep.stream_id),
            name: ep.title || `Episode ${ep.episode_num}`,
            season,
            episode_num: parseInt(String(ep.episode_num), 10),
            episode_title: ep.title || "",
            container_extension: ep.container_extension || "mp4",
          }),
        );
        added += 1;
      } catch {
        // Legacy counts successes only — keep going.
      }
    }
    toast.success(`Added ${added} episodes to cart`);
    onOpenChange(false);
  };

  const playEpisode = (ep: SeriesEpisode) => {
    const title = ep.title || `Episode ${ep.episode_num}`;
    onPlayEpisode({
      contentType: "series",
      sourceId,
      itemId: String(ep.stream_id),
      name: folderName.trim() || target.seriesName ? `${folderName.trim() || target.seriesName} - ${title}` : title,
      icon,
      group,
      ext: ep.container_extension || "mp4",
    });
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>Select Episodes: {target.seriesName}</DialogTitle>
        </DialogHeader>

        <div className="space-y-3">
          {multipleSources && (
            <div className="flex items-center gap-2">
              <Label htmlFor="episode-source" className="shrink-0">
                Source:
              </Label>
              <Select
                value={`${sourceId}|${seriesId}`}
                onValueChange={(value) => {
                  const [nextSourceId, nextSeriesId, , nextIcon, nextGroup] = value.split("|");
                  setSourceId(nextSourceId);
                  setSeriesId(nextSeriesId);
                  setIcon(nextIcon || target.icon);
                  setGroup(nextGroup || target.group);
                  setSelected(new Set());
                }}
              >
                <SelectTrigger id="episode-source" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {allSources.map((source) => (
                    <SelectItem
                      key={`${source.source_id}-${source.item_id}`}
                      value={`${source.source_id}|${source.item_id}|${source.name}|${source.icon}|${source.group}`}
                    >
                      {sourceNames[source.source_id] ?? source.source_name} — {source.name}
                      {source.group ? ` (${source.group})` : ""}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          )}

          <div className="space-y-1">
            <Label htmlFor="episode-folder" className="text-xs text-muted-foreground">
              Download folder name
            </Label>
            <Input
              id="episode-folder"
              placeholder="Series title"
              value={folderName}
              onChange={(event) => setFolderName(event.target.value)}
            />
          </div>

          <div className="flex gap-2">
            <Button type="button" size="sm" onClick={() => void addAll()} disabled={addToCart.isPending || episodes.isLoading}>
              <ListPlus className="size-4" aria-hidden /> Add All Episodes
            </Button>
            <Button type="button" size="sm" variant="secondary" onClick={() => void addSelected()} disabled={addToCart.isPending}>
              <Plus className="size-4" aria-hidden /> Add Selected
            </Button>
          </div>

          {episodes.isLoading ? (
            <div className="flex items-center justify-center gap-2 py-8 text-muted-foreground">
              <Loader2 className="size-4 animate-spin" aria-hidden /> Loading episodes...
            </div>
          ) : episodes.isError ? (
            <p className="py-4 text-sm text-destructive">
              Failed to load episodes:{" "}
              {episodes.error instanceof Error ? episodes.error.message : "Unknown error"}
            </p>
          ) : (
            <div className="max-h-[45vh] space-y-3 overflow-y-auto pr-1">
              {seasonEntries.map(([seasonNum, list]) => (
                <div key={seasonNum} className="rounded-md border border-muted/60">
                  <div className="flex items-center justify-between border-b border-muted/60 px-3 py-1.5">
                    <h4 className="text-sm font-semibold">
                      Season {seasonNum} ({list.length} episodes)
                    </h4>
                    <Button
                      type="button"
                      size="sm"
                      variant="secondary"
                      onClick={() => void addSeason(seasonNum)}
                      disabled={addToCart.isPending}
                    >
                      Add Season
                    </Button>
                  </div>
                  <ul>
                    {list.map((ep) => (
                      <li
                        key={String(ep.stream_id)}
                        className="flex items-center gap-2 px-3 py-1.5 text-sm hover:bg-accent/40"
                      >
                        <input
                          type="checkbox"
                          checked={selected.has(String(ep.stream_id))}
                          onChange={() => toggleEpisode(String(ep.stream_id))}
                          aria-label={`Select episode ${ep.episode_num}`}
                          className="size-3.5 shrink-0 accent-[#00d4ff]"
                        />
                        <Button
                          type="button"
                          size="icon"
                          variant="ghost"
                          className="size-6 shrink-0"
                          title="Play episode"
                          aria-label="Play episode"
                          onClick={() => playEpisode(ep)}
                        >
                          <Play className="size-3" aria-hidden />
                        </Button>
                        <span className="shrink-0 font-mono text-xs text-muted-foreground">
                          E{String(ep.episode_num).padStart(2, "0")}
                        </span>
                        <span className="min-w-0 flex-1 truncate">{ep.title || `Episode ${ep.episode_num}`}</span>
                        <span className="shrink-0 text-xs text-muted-foreground">
                          {ep.container_extension || "mp4"}
                        </span>
                      </li>
                    ))}
                  </ul>
                </div>
              ))}
              {seasonEntries.length === 0 && (
                <p className="py-4 text-center text-sm text-muted-foreground">No episodes found.</p>
              )}
            </div>
          )}
        </div>

        <DialogFooter>
          <Button type="button" variant="secondary" onClick={() => onOpenChange(false)}>
            Close
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
