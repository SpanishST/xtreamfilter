import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { toast } from "sonner";
import { Loader2 } from "lucide-react";

import type { BatchSelection, SeriesEpisode, SeriesEpisodesResponse } from "@/api/types";
import { useBatchCart } from "@/api/hooks/browse";
import { apiGet } from "@/api/client";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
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
import { useSyncedForm } from "@/lib/useSyncedForm";
import { cn } from "@/lib/utils";

import type { BrowseCandidate } from "./types";

type ScopeMode = "all" | "seasons" | "episodes";

interface BulkRowState {
  sourceIndex: number;
  scopeMode: ScopeMode;
  seasons: Set<string>;
  episodeIds: Set<string>;
}

interface EpisodesByRow {
  [rowIndex: number]:
    | { loading: false; seasons: Record<string, SeriesEpisode[]> }
    | { loading: true }
    | { loading: false; error: string };
}

interface BulkReviewDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  candidates: BrowseCandidate[];
  sourceNames: Record<string, string>;
  /** Called after a successful batch add (or "Clear selection") — the page clears its selection. */
  onAdded: () => void;
}

function sourceLabel(
  variant: BrowseCandidate["variants"][number],
  sourceNames: Record<string, string>,
): string {
  const name = sourceNames[variant.source_id] ?? variant.source_name ?? variant.source_id;
  return variant.group ? `${name} — ${variant.group}` : name;
}

/** Number of episodes a series row would add with the current scope. */
function episodeCount(
  seasons: Record<string, SeriesEpisode[]> | undefined,
  row: BulkRowState,
): number {
  if (!seasons) return 0;
  const all = Object.values(seasons).flat();
  if (row.scopeMode === "seasons") {
    return all.filter((ep) => row.seasons.has(String(seasonOf(ep, seasons)))).length;
  }
  if (row.scopeMode === "episodes") return row.episodeIds.size;
  return all.length;
}

/** Find which season key an episode belongs to (the API rows lack `season`). */
function seasonOf(ep: SeriesEpisode, seasons: Record<string, SeriesEpisode[]>): string {
  if (ep.season !== undefined) return String(ep.season);
  for (const [seasonNum, list] of Object.entries(seasons)) {
    if (list.some((candidate) => String(candidate.stream_id) === String(ep.stream_id))) {
      return seasonNum;
    }
  }
  return "";
}

interface SeriesScopeControlsProps {
  seasons: Record<string, SeriesEpisode[]>;
  row: BulkRowState;
  onRowChange: (update: (prev: BulkRowState) => BulkRowState) => void;
}

/** Pure episode-scope picker for one series row. */
function SeriesScopeControls({ seasons, row, onRowChange }: SeriesScopeControlsProps) {
  const count = episodeCount(seasons, row);
  return (
    <div className="mt-2 space-y-2">
      <div className="flex flex-wrap gap-1.5">
        {(
          [
            { mode: "all", label: "All episodes" },
            { mode: "seasons", label: "Selected seasons" },
            { mode: "episodes", label: "Selected episodes" },
          ] as const
        ).map((option) => (
          <button
            key={option.mode}
            type="button"
            onClick={() => onRowChange((prev) => ({ ...prev, scopeMode: option.mode }))}
            className={cn(
              "rounded-md border px-2.5 py-1.5 text-xs",
              row.scopeMode === option.mode
                ? "border-primary bg-primary/15 text-primary"
                : "border-muted/60 text-muted-foreground hover:border-primary/50",
            )}
          >
            {option.label}
          </button>
        ))}
      </div>

      {row.scopeMode === "seasons" && (
        <div className="flex flex-wrap gap-x-3 gap-y-1">
          {Object.entries(seasons).map(([seasonNum, list]) => (
            <label key={seasonNum} className="flex items-center gap-1.5 text-xs">
              <input
                type="checkbox"
                checked={row.seasons.has(String(seasonNum))}
                onChange={() =>
                  onRowChange((prev) => {
                    const seasonsNext = new Set(prev.seasons);
                    if (seasonsNext.has(String(seasonNum))) seasonsNext.delete(String(seasonNum));
                    else seasonsNext.add(String(seasonNum));
                    return { ...prev, seasons: seasonsNext };
                  })
                }
                className="size-3.5 accent-[#00d4ff]"
              />
              Season {seasonNum} ({list.length})
            </label>
          ))}
        </div>
      )}

      {row.scopeMode === "episodes" && (
        <div className="flex max-h-36 flex-wrap gap-x-3 gap-y-1 overflow-y-auto">
          {Object.entries(seasons).flatMap(([seasonNum, list]) =>
            list.map((ep) => (
              <label key={String(ep.stream_id)} className="flex items-center gap-1.5 text-xs">
                <input
                  type="checkbox"
                  checked={row.episodeIds.has(String(ep.stream_id))}
                  onChange={() =>
                    onRowChange((prev) => {
                      const episodeIds = new Set(prev.episodeIds);
                      const id = String(ep.stream_id);
                      if (episodeIds.has(id)) episodeIds.delete(id);
                      else episodeIds.add(id);
                      return { ...prev, episodeIds };
                    })
                  }
                  className="size-3.5 accent-[#00d4ff]"
                />
                S{seasonNum}E{String(ep.episode_num).padStart(2, "0")}
              </label>
            )),
          )}
        </div>
      )}

      <p className="text-xs text-muted-foreground">
        {count} episode{count === 1 ? "" : "s"} selected
      </p>
    </div>
  );
}

/**
 * "Configure Download Selection" modal: pick the source for duplicate
 * titles and the episode scope for series before batch-adding to the cart.
 */
export function BulkReviewDialog({ open, onOpenChange, candidates, sourceNames, onAdded }: BulkReviewDialogProps) {
  const [rows, setRows] = useState<BulkRowState[] | null>(null);
  const batch = useBatchCart();

  // Re-initialise rows whenever a fresh candidate list arrives while open.
  useSyncedForm(open ? candidates : undefined, (list) => {
    setRows(
      list.map(() => ({
        sourceIndex: 0,
        scopeMode: "all" as ScopeMode,
        seasons: new Set<string>(),
        episodeIds: new Set<string>(),
      })),
    );
  });

  // One combined query loads the episode list for every series row.
  const seriesPairs = useMemo(() => {
    if (!rows) return [] as { index: number; sourceId: string; seriesId: string }[];
    const pairs: { index: number; sourceId: string; seriesId: string }[] = [];
    for (const [index, row] of rows.entries()) {
      const candidate = candidates[index];
      if (!candidate || candidate.content_type !== "series") continue;
      const variant = candidate.variants[row.sourceIndex] ?? candidate.variants[0];
      if (variant?.series_id) pairs.push({ index, sourceId: variant.source_id, seriesId: variant.series_id });
    }
    return pairs;
  }, [rows, candidates]);

  const episodesQuery = useQuery({
    queryKey: ["cart", "series-episodes", "bulk", JSON.stringify(seriesPairs)],
    queryFn: async (): Promise<EpisodesByRow> => {
      const results = await Promise.allSettled(
        seriesPairs.map((pair) =>
          apiGet<SeriesEpisodesResponse>(
            `/api/cart/series-episodes/${encodeURIComponent(pair.sourceId)}/${encodeURIComponent(pair.seriesId)}`,
          ),
        ),
      );
      const map: EpisodesByRow = {};
      seriesPairs.forEach((pair, i) => {
        const result = results[i];
        if (result.status === "fulfilled" && result.value.seasons) {
          map[pair.index] = { loading: false, seasons: result.value.seasons };
        } else {
          const reason =
            result.status === "rejected" && result.reason instanceof Error
              ? result.reason.message
              : "Could not load episodes";
          map[pair.index] = { loading: false, error: reason };
        }
      });
      return map;
    },
    enabled: open && seriesPairs.length > 0,
    retry: 1,
    staleTime: 60_000,
  });

  const episodesByRow: EpisodesByRow = episodesQuery.data ?? {};

  const updateRow = (index: number, update: (prev: BulkRowState) => BulkRowState) =>
    setRows((prev) => (prev ? prev.map((row, i) => (i === index ? update(row) : row)) : prev));

  const changeSource = (index: number, sourceIndex: number) =>
    updateRow(index, (prev) => ({
      ...prev,
      sourceIndex,
      seasons: new Set(),
      episodeIds: new Set(),
    }));

  const submit = async () => {
    if (!rows) return;
    const selections: BatchSelection[] = [];
    for (const [index, row] of rows.entries()) {
      const candidate = candidates[index];
      if (!candidate) continue;
      const variant = candidate.variants[row.sourceIndex] ?? candidate.variants[0];
      const selection: BatchSelection = {
        content_type: candidate.content_type,
        source_id: variant.source_id,
        stream_id: variant.stream_id,
        series_id: candidate.content_type === "series" ? variant.series_id : undefined,
        name: candidate.name,
        series_name: candidate.content_type === "series" ? candidate.name : undefined,
        icon: candidate.icon || variant.icon || "",
        group: candidate.group || variant.group || "",
        container_extension: variant.container_extension || "mp4",
      };
      if (candidate.content_type === "series") {
        const rowEpisodes = episodesByRow[index];
        if (!rowEpisodes || rowEpisodes.loading || !("seasons" in rowEpisodes)) {
          toast.error("Resolve all series episode lists before adding");
          return;
        }
        if (row.scopeMode === "seasons" && row.seasons.size === 0) {
          toast.error("Select at least one season");
          return;
        }
        if (row.scopeMode === "episodes" && row.episodeIds.size === 0) {
          toast.error("Select at least one episode");
          return;
        }
        selection.scope =
          row.scopeMode === "all"
            ? { mode: "all" }
            : row.scopeMode === "seasons"
              ? { mode: "seasons", seasons: Array.from(row.seasons) }
              : { mode: "episodes", episode_ids: Array.from(row.episodeIds) };
      }
      selections.push(selection);
    }

    try {
      const data = await batch.mutateAsync(selections);
      const skipped = (data.skipped ?? []).reduce((sum, item) => sum + (item.count ?? 0), 0);
      const errors = (data.errors ?? []).length;
      let message = `Added ${data.added} file${data.added === 1 ? "" : "s"}`;
      if (skipped) message += `, skipped ${skipped}`;
      if (errors) message += `, ${errors} error${errors === 1 ? "" : "s"}`;
      if (errors && !data.added) toast.error(message);
      else if (skipped || errors) toast.info(message);
      else toast.success(message);
      onOpenChange(false);
      onAdded();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Error adding selection to cart");
    }
  };

  // Summary line: "N movies + M series → K files will be added".
  let movieCount = 0;
  let seriesCount = 0;
  let episodeTotal = 0;
  if (rows) {
    for (const [index, row] of rows.entries()) {
      const candidate = candidates[index];
      if (!candidate) continue;
      if (candidate.content_type === "vod") {
        movieCount += 1;
      } else {
        seriesCount += 1;
        const rowEpisodes = episodesByRow[index];
        if (rowEpisodes && !rowEpisodes.loading && "seasons" in rowEpisodes) {
          episodeTotal += episodeCount(rowEpisodes.seasons, row);
        }
      }
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-3xl">
        <DialogHeader>
          <DialogTitle>Configure Download Selection</DialogTitle>
        </DialogHeader>

        <p className="text-xs text-muted-foreground">
          Each title is added once. Choose the source for duplicate titles and the episode
          scope for series.
        </p>

        <div className="space-y-3">
          {(rows ?? []).map((row, index) => {
            const candidate = candidates[index];
            if (!candidate) return null;
            const variant = candidate.variants[row.sourceIndex] ?? candidate.variants[0];
            const isSeries = candidate.content_type === "series";
            const posterUrl = variant.icon || candidate.icon || "";
            const rowEpisodes = episodesByRow[index];
            return (
              <div key={candidate.selectionKey} className="rounded-md border border-muted/60 p-3">
                <div className="flex gap-3">
                  <div className="flex size-14 shrink-0 items-center justify-center overflow-hidden rounded bg-black/40 text-xl">
                    {posterUrl ? (
                      <img src={posterUrl} alt="" loading="lazy" className="size-full object-cover" />
                    ) : (
                      <span aria-hidden>{isSeries ? "📺" : "🎬"}</span>
                    )}
                  </div>
                  <div className="min-w-0 flex-1 space-y-1.5">
                    <div className="flex items-center gap-2">
                      <span className="truncate text-sm font-medium" title={candidate.name}>
                        {isSeries ? "📺 " : "🎬 "}
                        {candidate.name}
                      </span>
                      <span className="shrink-0 rounded bg-primary/15 px-1.5 py-0.5 text-[10px] uppercase text-primary">
                        {isSeries ? "Series" : "Movie"}
                      </span>
                    </div>

                    {candidate.variants.length === 1 ? (
                      <p className="text-xs text-muted-foreground">
                        Source: {sourceLabel(variant, sourceNames)}
                      </p>
                    ) : (
                      <div className="flex items-center gap-2">
                        <span className="shrink-0 text-xs text-muted-foreground">Source</span>
                        <Select
                          value={String(row.sourceIndex)}
                          onValueChange={(value) => changeSource(index, Number.parseInt(value, 10))}
                        >
                          <SelectTrigger size="sm" className="w-64">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            {candidate.variants.map((sourceVariant, variantIndex) => (
                              <SelectItem key={variantIndex} value={String(variantIndex)}>
                                {sourceLabel(sourceVariant, sourceNames)}
                              </SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                      </div>
                    )}

                    {isSeries &&
                      (rowEpisodes && "seasons" in rowEpisodes ? (
                        <SeriesScopeControls
                          seasons={rowEpisodes.seasons}
                          row={row}
                          onRowChange={(update) => updateRow(index, update)}
                        />
                      ) : rowEpisodes && "error" in rowEpisodes ? (
                        <p className="mt-2 text-xs text-destructive">{rowEpisodes.error}</p>
                      ) : rowEpisodes?.loading || (!rowEpisodes && episodesQuery.isFetching) ? (
                        <p className="mt-2 flex items-center gap-1.5 text-xs text-muted-foreground">
                          <Loader2 className="size-3 animate-spin" aria-hidden /> Loading episode list…
                        </p>
                      ) : null)}
                  </div>
                </div>
              </div>
            );
          })}
        </div>

        {rows && (
          <div className="rounded-md border border-primary/20 bg-primary/10 px-3 py-2 text-sm text-primary">
            {movieCount} movie{movieCount === 1 ? "" : "s"} + {seriesCount} series →{" "}
            {movieCount + episodeTotal} file{movieCount + episodeTotal === 1 ? "" : "s"} will be added
          </div>
        )}

        <DialogFooter>
          <Button
            type="button"
            variant="destructive"
            onClick={() => {
              onOpenChange(false);
              onAdded();
            }}
          >
            Clear selection
          </Button>
          <Button type="button" variant="secondary" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button type="button" onClick={() => void submit()} disabled={batch.isPending || !rows}>
            {batch.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            Add to Cart
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
