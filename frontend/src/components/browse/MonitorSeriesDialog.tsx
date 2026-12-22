import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { toast } from "sonner";
import { Loader2, SatelliteDish } from "lucide-react";

import type { CreateSeriesMonitorPayload, SeriesEpisodesResponse } from "@/api/types";
import {
  useCreateSeriesMonitor,
  useCustomCategories,
  useMonitoredSeries,
  useUpdateSeries,
} from "@/api/hooks/monitor";
import { useSeriesMeta } from "@/api/hooks/browse";
import { apiGet } from "@/api/client";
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
import { cn } from "@/lib/utils";

import type { MonitorTarget, MonitorSourceOption } from "./types";

type Scope = "new_only" | "all" | "season";
type Action = "both" | "download" | "notify";

interface MonitorSeriesDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  target: MonitorTarget;
}

interface MonitorForm {
  existingId: string | null;
  scope: Scope;
  action: Action;
  seasonFilter: string;
  backfill: boolean;
  canonicalName: string;
  checkedSources: Set<string>;
  customCategoryIds: Set<string>;
}

const SCOPES: { value: Scope; title: string; desc: string }[] = [
  { value: "new_only", title: "New Only", desc: "Future episodes" },
  { value: "all", title: "All", desc: "Every episode" },
  { value: "season", title: "Season", desc: "One season" },
];

const ACTIONS: { value: Action; title: string; desc: string }[] = [
  { value: "both", title: "Both", desc: "Download + Notify" },
  { value: "download", title: "Download", desc: "Download only" },
  { value: "notify", title: "Notify", desc: "Telegram only" },
];

/** Flat list of source options for the checkbox list. */
function buildSourceOptions(target: MonitorTarget): MonitorSourceOption[] {
  if (target.allSources && target.allSources.length > 0) return target.allSources;
  if (target.sourceId) {
    return [
      {
        source_id: target.sourceId,
        source_name: target.sourceName || target.sourceId,
        series_id: target.seriesId ?? "",
        category: "",
        series_name: "",
      },
    ];
  }
  return [];
}

export function MonitorSeriesDialog({ open, onOpenChange, target }: MonitorSeriesDialogProps) {
  const monitored = useMonitoredSeries();
  const customCategories = useCustomCategories();
  const createMonitor = useCreateSeriesMonitor();
  const updateMonitor = useUpdateSeries();

  const sourceOptions = useMemo(() => buildSourceOptions(target), [target]);
  const [form, setForm] = useState<MonitorForm | null>(null);

  // Existing-entry detection + form initialisation once /api/monitor arrives
  // (render-phase sync — the component is mounted fresh for each target).
  useSyncedForm(open ? monitored.data : undefined, (data) => {
    const normName = target.seriesName.toLowerCase().trim();
    let existing: (typeof data.series)[number] | null = null;
    for (const entry of data.series ?? []) {
      if (
        (entry.monitor_sources ?? []).some(
          (ms) => ms.source_id === target.sourceId && ms.series_ref === target.seriesId,
        )
      ) {
        existing = entry;
        break;
      }
      if (target.sourceId && entry.source_id === target.sourceId && entry.series_id === target.seriesId) {
        existing = entry;
        break;
      }
      if ((entry.series_name || "").toLowerCase().trim() === normName) {
        existing = entry;
        break;
      }
    }

    const checked = new Set<string>();
    if (existing) {
      for (const ms of existing.monitor_sources ?? []) {
        checked.add(`${ms.source_id}|${ms.series_ref ?? ""}`);
      }
    } else {
      for (const option of sourceOptions) {
        checked.add(`${option.source_id}|${option.series_id}`);
      }
    }

    const doBackfill = Boolean(existing && existing.backfill && existing.backfill !== "none");
    setForm({
      existingId: existing?.id ?? null,
      scope: (existing?.scope as Scope) || "new_only",
      action: (existing?.action as Action) || "both",
      seasonFilter:
        existing?.scope === "season" && existing?.season_filter ? String(existing.season_filter) : "",
      backfill: doBackfill,
      canonicalName: existing?.canonical_name || existing?.series_name || target.seriesName,
      checkedSources: checked,
      customCategoryIds: new Set(existing?.custom_category_ids ?? []),
    });
  });

  // Canonical name suggestion from TMDB metadata (new entries only).
  const metaSource =
    target.sourceId ?? (sourceOptions[0]?.source_id ?? null);
  const metaRef = target.seriesId ?? (sourceOptions[0]?.series_id ?? null);
  const meta = useSeriesMeta(open ? metaSource : null, open ? metaRef : null);
  useSyncedForm(
    form && !form.existingId && meta.data?.name ? meta.data.name : undefined,
    (name) => setForm((prev) => (prev && !prev.existingId ? { ...prev, canonicalName: name } : prev)),
  );

  // Merged season list across all sources' episode lists.
  const seasonsQuery = useQuery({
    queryKey: ["monitor", "seasons-list", JSON.stringify(sourceOptions)],
    queryFn: async () => {
      if (sourceOptions.length === 0) return [] as { season: string; count: number }[];
      const results = await Promise.allSettled(
        sourceOptions.map((option) =>
          apiGet<SeriesEpisodesResponse>(
            `/api/cart/series-episodes/${encodeURIComponent(option.source_id)}/${encodeURIComponent(option.series_id)}`,
          ),
        ),
      );
      const merged: Record<string, number> = {};
      for (const result of results) {
        if (result.status !== "fulfilled" || !result.value.seasons) continue;
        for (const [seasonNum, eps] of Object.entries(result.value.seasons)) {
          if (!merged[seasonNum] || eps.length > merged[seasonNum]) merged[seasonNum] = eps.length;
        }
      }
      return Object.keys(merged)
        .sort((a, b) => Number.parseInt(a, 10) - Number.parseInt(b, 10))
        .map((season) => ({ season, count: merged[season] }));
    },
    enabled: open && sourceOptions.length > 0,
    retry: 1,
    staleTime: 60_000,
  });

  const seriesCustomCategories = (customCategories.data?.categories ?? []).filter((cat) =>
    (cat.content_types ?? []).includes("series"),
  );

  const showSeasonGroup = form?.scope === "season";
  const showBackfill = form ? form.scope !== "new_only" && form.action !== "notify" : false;

  const submit = async () => {
    if (!form) return;
    const seasonFilter = form.scope === "season" ? form.seasonFilter : null;
    const backfill = form.backfill ? (form.scope === "season" ? "season" : "all") : "none";

    if (form.scope === "season" && !seasonFilter) {
      toast.error("Please select a season");
      return;
    }

    // Sources are always stored individually.
    const monitorSources = sourceOptions
      .filter((option) => form.checkedSources.has(`${option.source_id}|${option.series_id}`))
      .map((option) => ({
        source_id: option.source_id,
        series_ref: option.series_id,
        source_name: option.source_name || "",
        category: option.category || "",
        series_name: option.series_name || "",
      }));
    const customCategoryIds = Array.from(form.customCategoryIds);
    if (
      monitorSources.length === 0 &&
      customCategoryIds.length === 0 &&
      sourceOptions.length > 0
    ) {
      toast.error("Please select at least one source or custom category");
      return;
    }

    const canonicalName = form.canonicalName.trim() || null;

    try {
      if (form.existingId) {
        await updateMonitor.mutateAsync({
          id: form.existingId,
          payload: {
            scope: form.scope,
            season_filter: seasonFilter,
            action: form.action,
            canonical_name: canonicalName,
            monitor_sources: monitorSources,
            custom_category_ids: customCategoryIds,
          },
        });
        toast.success(`Monitoring updated: ${target.seriesName}`);
      } else {
        // Derive legacy single-source fields for backward compat.
        const single = monitorSources.length === 1 ? monitorSources[0] : null;
        const payload: CreateSeriesMonitorPayload = {
          series_name: target.seriesName,
          canonical_name: canonicalName,
          series_id: single ? single.series_ref ?? "" : target.seriesId ?? "",
          source_id: single?.source_id ?? null,
          source_name: single?.source_name ?? null,
          source_category: single?.category ?? null,
          monitor_sources: monitorSources,
          custom_category_ids: customCategoryIds,
          cover: target.icon,
          scope: form.scope,
          season_filter: seasonFilter,
          action: form.action,
          backfill: backfill as "none" | "all" | "season",
          backfill_season: backfill === "season" ? seasonFilter : null,
        };
        const result = await createMonitor.mutateAsync(payload);
        let message = `Monitoring started: ${target.seriesName}`;
        if ((result.backfill_queued ?? 0) > 0) {
          message += ` — ${result.backfill_queued} episode(s) queued`;
        }
        toast.success(message);
      }
      onOpenChange(false);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Error saving monitoring");
    }
  };

  const saving = createMonitor.isPending || updateMonitor.isPending;
  const allChecked =
    sourceOptions.length > 0 &&
    sourceOptions.every((option) => form?.checkedSources.has(`${option.source_id}|${option.series_id}`));

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>📡 Monitor: {target.seriesName}</DialogTitle>
        </DialogHeader>

        {!form ? (
          <div className="flex justify-center py-8">
            <Loader2 className="size-5 animate-spin text-primary" aria-hidden />
          </div>
        ) : (
          <div className="space-y-4">
            <div className="space-y-1.5">
              <Label>What to monitor</Label>
              <div className="flex flex-wrap gap-2">
                {SCOPES.map((option) => (
                  <button
                    key={option.value}
                    type="button"
                    onClick={() =>
                      setForm((prev) =>
                        prev
                          ? {
                              ...prev,
                              scope: option.value,
                              backfill:
                                option.value === "new_only" || prev.action === "notify"
                                  ? false
                                  : prev.backfill,
                            }
                          : prev,
                      )
                    }
                    className={cn(
                      "min-w-24 flex-1 rounded-lg border p-2.5 text-center",
                      form.scope === option.value
                        ? "border-primary bg-primary/15 text-primary"
                        : "border-muted/60 hover:bg-accent/40",
                    )}
                  >
                    <span className="block text-sm font-semibold">{option.title}</span>
                    <span className="block text-xs text-muted-foreground">{option.desc}</span>
                  </button>
                ))}
              </div>
            </div>

            {showSeasonGroup && (
              <div className="space-y-1.5">
                <Label htmlFor="monitor-season">Season</Label>
                <Select
                  value={form.seasonFilter}
                  onValueChange={(value) => setForm((prev) => (prev ? { ...prev, seasonFilter: value } : prev))}
                >
                  <SelectTrigger id="monitor-season" className="w-full">
                    <SelectValue placeholder="Select a season" />
                  </SelectTrigger>
                  <SelectContent>
                    {(seasonsQuery.data ?? []).length === 0 && (
                      <SelectItem value="__empty" disabled>
                        {seasonsQuery.isFetching ? "Loading..." : "No seasons found"}
                      </SelectItem>
                    )}
                    {(seasonsQuery.data ?? []).map((entry) => (
                      <SelectItem key={entry.season} value={entry.season}>
                        Season {entry.season} ({entry.count} episodes)
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            )}

            <div className="space-y-1.5">
              <Label>Source</Label>
              {sourceOptions.length === 0 ? (
                <p className="text-xs text-muted-foreground">
                  No explicit sources — searches all sources automatically (filtered by custom
                  categories if selected).
                </p>
              ) : (
                <div className="space-y-1 rounded-md border border-muted/60 p-2">
                  <label className="flex items-center gap-2 border-b border-muted/40 pb-1.5 text-sm font-medium">
                    <input
                      type="checkbox"
                      checked={allChecked}
                      onChange={(event) =>
                        setForm((prev) => {
                          if (!prev) return prev;
                          const checked = new Set(prev.checkedSources);
                          for (const option of sourceOptions) {
                            const key = `${option.source_id}|${option.series_id}`;
                            if (event.target.checked) checked.add(key);
                            else checked.delete(key);
                          }
                          return { ...prev, checkedSources: checked };
                        })
                      }
                      className="size-4 accent-[#00d4ff]"
                    />
                    Select / deselect all
                  </label>
                  {sourceOptions.map((option) => {
                    const key = `${option.source_id}|${option.series_id}`;
                    return (
                      <label key={key} className="flex items-center gap-2 py-0.5 text-sm">
                        <input
                          type="checkbox"
                          checked={form.checkedSources.has(key)}
                          onChange={(event) =>
                            setForm((prev) => {
                              if (!prev) return prev;
                              const checked = new Set(prev.checkedSources);
                              if (event.target.checked) checked.add(key);
                              else checked.delete(key);
                              return { ...prev, checkedSources: checked };
                            })
                          }
                          className="size-4 shrink-0 accent-[#00d4ff]"
                        />
                        <span className="font-medium">{option.source_name || option.source_id}</span>
                        {option.category && (
                          <span className="rounded bg-primary/15 px-1.5 text-[10px] text-primary">
                            {option.category}
                          </span>
                        )}
                        {option.series_name && (
                          <span className="truncate text-xs text-muted-foreground">
                            {option.series_name}
                          </span>
                        )}
                      </label>
                    );
                  })}
                </div>
              )}
            </div>

            <details className="rounded-md border border-muted/60 px-3 py-2">
              <summary className="cursor-pointer text-sm font-medium">
                Custom category channels <span className="font-normal text-muted-foreground">(optional)</span>
              </summary>
              <div className="mt-2 max-h-56 space-y-1 overflow-y-auto">
                {seriesCustomCategories.length === 0 && (
                  <p className="text-xs text-muted-foreground">No matching custom categories.</p>
                )}
                {seriesCustomCategories.map((cat) => (
                  <label key={cat.id} className="flex items-center gap-2 text-sm">
                    <input
                      type="checkbox"
                      checked={form.customCategoryIds.has(cat.id)}
                      onChange={(event) =>
                        setForm((prev) => {
                          if (!prev) return prev;
                          const ids = new Set(prev.customCategoryIds);
                          if (event.target.checked) ids.add(cat.id);
                          else ids.delete(cat.id);
                          return { ...prev, customCategoryIds: ids };
                        })
                      }
                      className="size-4 accent-[#00d4ff]"
                    />
                    <span>{cat.name}</span>
                  </label>
                ))}
              </div>
            </details>

            <div className="space-y-1.5">
              <Label>Action</Label>
              <div className="flex flex-wrap gap-2">
                {ACTIONS.map((option) => (
                  <button
                    key={option.value}
                    type="button"
                    onClick={() =>
                      setForm((prev) =>
                        prev
                          ? {
                              ...prev,
                              action: option.value,
                              backfill:
                                option.value === "notify" || prev.scope === "new_only"
                                  ? false
                                  : prev.backfill,
                            }
                          : prev,
                      )
                    }
                    className={cn(
                      "min-w-24 flex-1 rounded-lg border p-2.5 text-center",
                      form.action === option.value
                        ? "border-primary bg-primary/15 text-primary"
                        : "border-muted/60 hover:bg-accent/40",
                    )}
                  >
                    <span className="block text-sm font-semibold">{option.title}</span>
                    <span className="block text-xs text-muted-foreground">{option.desc}</span>
                  </button>
                ))}
              </div>
            </div>

            {showBackfill && (
              <label className="flex cursor-pointer items-center gap-2 text-sm">
                <input
                  type="checkbox"
                  checked={form.backfill}
                  onChange={(event) => setForm((prev) => (prev ? { ...prev, backfill: event.target.checked } : prev))}
                  className="size-4 accent-[#00d4ff]"
                />
                Download existing episodes now
              </label>
            )}

            <div className="space-y-1.5">
              <Label htmlFor="monitor-canonical">
                Monitoring title{" "}
                <span className="text-xs font-normal text-muted-foreground">
                  (from metadata — editable, also used as download folder name)
                </span>
              </Label>
              <Input
                id="monitor-canonical"
                placeholder="Loading…"
                value={form.canonicalName}
                onChange={(event) =>
                  setForm((prev) => (prev ? { ...prev, canonicalName: event.target.value } : prev))
                }
              />
            </div>
          </div>
        )}

        <DialogFooter>
          <Button type="button" variant="secondary" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button type="button" onClick={() => void submit()} disabled={!form || saving}>
            {saving ? (
              <Loader2 className="size-4 animate-spin" aria-hidden />
            ) : (
              <SatelliteDish className="size-4" aria-hidden />
            )}
            {form?.existingId ? "Update Monitoring" : "Start Monitoring"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
