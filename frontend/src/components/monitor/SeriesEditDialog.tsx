import { useMemo, useState } from "react";
import { toast } from "sonner";
import { Loader2 } from "lucide-react";

import { useCustomCategories, useSeriesLookup, useUpdateSeries } from "@/api/hooks/monitor";
import type { MonitorAction, MonitorScope, MonitorSourceRef, MonitoredSeries } from "@/api/types";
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
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { CATEGORY_ICON_MAP, effectiveSeriesSources } from "./shared";
import { cn } from "@/lib/utils";

interface SeriesEditDialogProps {
  entry: MonitoredSeries;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

const SCOPES: { value: MonitorScope; title: string; desc: string }[] = [
  { value: "new_only", title: "New Only", desc: "Future episodes" },
  { value: "all", title: "All", desc: "Every episode" },
  { value: "season", title: "Season", desc: "One season" },
];

const ACTIONS: { value: MonitorAction; title: string; desc: string }[] = [
  { value: "both", title: "Both", desc: "Download + Notify" },
  { value: "download", title: "Download", desc: "Download only" },
  { value: "notify", title: "Notify", desc: "Telegram only" },
];

/** Checkbox-list option for one source (current or discovered via lookup). */
interface SourceOption extends MonitorSourceRef {
  available: boolean;
}

function OptionButton({
  selected,
  title,
  desc,
  onClick,
}: {
  selected: boolean;
  title: string;
  desc: string;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      aria-pressed={selected}
      className={cn(
        "rounded-lg border px-3 py-2 text-left transition-colors",
        selected
          ? "border-primary bg-primary/10"
          : "border-border bg-muted/30 hover:border-primary/40",
      )}
    >
      <div className="text-sm font-medium">{title}</div>
      <div className="text-xs text-muted-foreground">{desc}</div>
    </button>
  );
}

export function SeriesEditDialog({ entry, open, onOpenChange }: SeriesEditDialogProps) {
  const [scope, setScope] = useState<MonitorScope>(
    (entry.scope as MonitorScope) ?? "new_only",
  );
  const [seasonFilter, setSeasonFilter] = useState(String(entry.season_filter ?? ""));
  const [action, setAction] = useState<MonitorAction>((entry.action as MonitorAction) ?? "both");
  const [canonicalName, setCanonicalName] = useState(
    entry.canonical_name || entry.series_name || "",
  );
  const [backfill, setBackfill] = useState(false);
  const [selectedIds, setSelectedIds] = useState<Set<string>>(
    () => new Set(effectiveSeriesSources(entry).map((source) => source.source_id)),
  );
  const [customCats, setCustomCats] = useState<Set<string>>(
    () => new Set(entry.custom_category_ids ?? []),
  );

  const baseSources = useMemo(() => effectiveSeriesSources(entry), [entry]);
  const baseIds = useMemo(
    () => new Set(baseSources.map((source) => source.source_id)),
    [baseSources],
  );

  const lookupParams = useMemo(
    () => ({
      name: entry.canonical_name || entry.series_name || "",
      tmdbId: entry.tmdb_id ?? "",
      imdbId: entry.imdb_id ?? "",
    }),
    [entry],
  );
  const lookup = useSeriesLookup(open ? lookupParams : null);

  const extraSources: SourceOption[] = useMemo(() => {
    const results = lookup.data?.results ?? [];
    return results
      .filter((result) => !baseIds.has(result.source_id))
      .map((result) => ({
        source_id: result.source_id,
        series_ref: result.series_ref ?? "",
        source_name: result.source_name || result.source_id,
        category: "",
        series_name: result.name ?? "",
        available: true,
      }));
  }, [lookup.data, baseIds]);

  const options: SourceOption[] = useMemo(
    () => [
      ...baseSources.map((source) => ({ ...source, available: false })),
      ...extraSources,
    ],
    [baseSources, extraSources],
  );

  const { data: categoriesData } = useCustomCategories();
  const customCategories = useMemo(
    () =>
      (categoriesData?.categories ?? []).filter((category) =>
        (category.content_types ?? []).includes("series"),
      ),
    [categoriesData],
  );

  const updateSeries = useUpdateSeries();

  const toggleSource = (sourceId: string, checked: boolean) => {
    setSelectedIds((previous) => {
      const next = new Set(previous);
      if (checked) next.add(sourceId);
      else next.delete(sourceId);
      return next;
    });
  };

  const toggleCustomCat = (categoryId: string, checked: boolean) => {
    setCustomCats((previous) => {
      const next = new Set(previous);
      if (checked) next.add(categoryId);
      else next.delete(categoryId);
      return next;
    });
  };

  const save = async () => {
    const season = seasonFilter.trim();
    if (scope === "season" && !season) {
      toast.error("Please enter a season number");
      return;
    }
    if (options.length > 0 && selectedIds.size === 0) {
      toast.error("Please select at least one source");
      return;
    }
    const monitorSources: MonitorSourceRef[] = options
      .filter((option) => selectedIds.has(option.source_id))
      .map(({ available: _available, ...ref }) => ref);

    try {
      await updateSeries.mutateAsync({
        id: entry.id,
        payload: {
          scope,
          season_filter: scope === "season" ? season : null,
          action,
          monitor_sources: monitorSources,
          canonical_name: canonicalName.trim() || null,
          custom_category_ids: [...customCats],
          backfill: backfill ? "all" : "none",
        },
      });
      toast.success("Monitoring updated");
      onOpenChange(false);
    } catch {
      toast.error("Failed to save monitoring");
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>Edit: {entry.canonical_name || entry.series_name}</DialogTitle>
          <DialogDescription>
            Change what gets monitored, where, and what happens when something new shows up.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          <div className="space-y-2">
            <Label>What to monitor</Label>
            <div className="grid grid-cols-3 gap-2">
              {SCOPES.map((option) => (
                <OptionButton
                  key={option.value}
                  selected={scope === option.value}
                  title={option.title}
                  desc={option.desc}
                  onClick={() => setScope(option.value)}
                />
              ))}
            </div>
            {scope === "season" && (
              <div className="space-y-1.5">
                <Label htmlFor="edit-season-input">Season number</Label>
                <Input
                  id="edit-season-input"
                  type="number"
                  min={1}
                  placeholder="e.g. 2"
                  value={seasonFilter}
                  onChange={(event) => setSeasonFilter(event.target.value)}
                  className="max-w-32"
                />
              </div>
            )}
          </div>

          <div className="space-y-2">
            <Label>Action</Label>
            <div className="grid grid-cols-3 gap-2">
              {ACTIONS.map((option) => (
                <OptionButton
                  key={option.value}
                  selected={action === option.value}
                  title={option.title}
                  desc={option.desc}
                  onClick={() => setAction(option.value)}
                />
              ))}
            </div>
          </div>

          <div className="space-y-2">
            <Label>Sources</Label>
            {options.length === 0 && !lookup.isFetching ? (
              <p className="rounded-md border border-dashed p-3 text-xs text-muted-foreground">
                No explicit sources — searches all sources automatically (filtered by custom
                categories if selected).
              </p>
            ) : (
              <div className="max-h-52 space-y-1 overflow-y-auto rounded-md border p-2">
                {options.map((option) => (
                  <label
                    key={`${option.source_id}:${option.available ? "extra" : "base"}`}
                    className="flex cursor-pointer items-center gap-2 rounded px-2 py-1.5 text-sm transition-colors hover:bg-muted/50"
                  >
                    <Checkbox
                      checked={selectedIds.has(option.source_id)}
                      onCheckedChange={(checked) =>
                        toggleSource(option.source_id, checked === true)
                      }
                    />
                    <span className="font-medium">
                      {option.source_name || option.source_id}
                    </span>
                    {option.category && (
                      <span className="text-xs text-muted-foreground">({option.category})</span>
                    )}
                    {option.series_name && (
                      <span className="truncate text-xs text-muted-foreground">
                        {option.series_name}
                      </span>
                    )}
                    {option.available && (
                      <span className="ml-auto shrink-0 rounded bg-primary/15 px-1.5 py-0.5 text-[10px] font-semibold text-primary">
                        available
                      </span>
                    )}
                  </label>
                ))}
                {lookup.isFetching && (
                  <div className="flex items-center gap-2 px-2 py-1.5 text-xs text-muted-foreground">
                    <Loader2 className="size-3 animate-spin" aria-hidden />
                    Searching other sources…
                  </div>
                )}
              </div>
            )}
          </div>

          {customCategories.length > 0 && (
            <details
              className="rounded-md border px-3 py-2"
              open={customCats.size > 0}
            >
              <summary className="cursor-pointer text-sm font-medium">
                Custom category channels{" "}
                <span className="font-normal text-muted-foreground">(optional)</span>
              </summary>
              <div className="mt-2 max-h-40 space-y-1 overflow-y-auto">
                {customCategories.map((category) => (
                  <label
                    key={category.id}
                    className="flex cursor-pointer items-center gap-2 rounded px-2 py-1.5 text-sm transition-colors hover:bg-muted/50"
                  >
                    <Checkbox
                      checked={customCats.has(category.id)}
                      onCheckedChange={(checked) =>
                        toggleCustomCat(category.id, checked === true)
                      }
                    />
                    <span aria-hidden>{CATEGORY_ICON_MAP[category.icon] ?? category.icon ?? "📁"}</span>
                    <span>{category.name}</span>
                  </label>
                ))}
              </div>
            </details>
          )}

          <div className="space-y-1.5">
            <Label htmlFor="edit-canonical-name">Canonical name</Label>
            <Input
              id="edit-canonical-name"
              value={canonicalName}
              onChange={(event) => setCanonicalName(event.target.value)}
              placeholder="Series name used across sources"
            />
          </div>

          {action !== "notify" && (
            <label className="flex cursor-pointer items-center gap-2 text-sm">
              <Checkbox checked={backfill} onCheckedChange={(checked) => setBackfill(checked === true)} />
              Backfill: queue all known episodes for download
            </label>
          )}
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button onClick={save} disabled={updateSeries.isPending}>
            {updateSeries.isPending && <Loader2 className="animate-spin" aria-hidden />}
            Save
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
