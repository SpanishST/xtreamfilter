import { useEffect, useMemo, useState } from "react";
import { toast } from "sonner";
import { Film, Loader2, Search, X } from "lucide-react";

import {
  useAddMovie,
  useCustomCategories,
  useMovieLookup,
  useVodCategories,
} from "@/api/hooks/monitor";
import type { MonitorAction, MovieLookupResult } from "@/api/types";
import { Button } from "@/components/ui/button";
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
import { Switch } from "@/components/ui/switch";
import { cn } from "@/lib/utils";
import {
  CustomCategoryPicker,
  MovieSourcePicker,
  type SourceSelection,
} from "./MovieSourcePicker";

interface AddMovieDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** Notify the parent the monitor was added (switches to the movies tab). */
  onAdded: () => void;
}

const ACTIONS: { value: MonitorAction; title: string; desc: string }[] = [
  { value: "download", title: "Download", desc: "Download when found" },
  { value: "notify", title: "Notify", desc: "Telegram only" },
  { value: "both", title: "Both", desc: "Download + Notify" },
];

const TMDB_ID_PATTERN = /^(tmdb:)?\d{4,}$/i;

export function AddMovieDialog({ open, onOpenChange, onAdded }: AddMovieDialogProps) {
  const [query, setQuery] = useState("");
  const [debounced, setDebounced] = useState("");
  const [selected, setSelected] = useState<MovieLookupResult | null>(null);
  const [canonical, setCanonical] = useState("");
  const [action, setAction] = useState<MonitorAction>("download");
  const [applyRules, setApplyRules] = useState(true);
  const [sourceSel, setSourceSel] = useState<SourceSelection[]>([]);
  const [customCats, setCustomCats] = useState<Set<string>>(new Set());

  // Debounce the autocomplete query like the legacy 320ms timer.
  useEffect(() => {
    const timer = window.setTimeout(() => setDebounced(query), 320);
    return () => window.clearTimeout(timer);
  }, [query]);

  const lookup = useMovieLookup(selected ? "" : debounced);
  const results = lookup.data?.results ?? [];

  const vodCategories = useVodCategories();
  const { data: customData } = useCustomCategories();
  const customCategories = useMemo(
    () =>
      (customData?.categories ?? []).filter((category) =>
        (category.content_types ?? []).includes("vod"),
      ),
    [customData],
  );

  const addMovie = useAddMovie();

  const pickResult = (result: MovieLookupResult) => {
    setSelected(result);
    setQuery(result.name);
    setCanonical(result.name);
  };

  const clearSelection = () => {
    setSelected(null);
    setQuery("");
    setCanonical("");
  };

  const save = async () => {
    const trimmed = query.trim();
    let movieName = selected?.name ?? trimmed;
    let tmdbId = selected?.tmdb_id ?? "";
    const cover = selected?.cover ?? "";

    if (!tmdbId && TMDB_ID_PATTERN.test(trimmed)) {
      tmdbId = trimmed.replace(/^tmdb:/i, "");
      movieName = movieName || `TMDB:${tmdbId}`;
    }
    if (!movieName && !tmdbId) {
      toast.error("Please enter a movie title or TMDB ID");
      return;
    }

    const monitorSources = sourceSel.map((selection) => ({
      source_id: selection.sourceId,
      source_name: selection.sourceName,
      category_filter: applyRules ? selection.categoryIds : [],
    }));

    try {
      const result = await addMovie.mutateAsync({
        movie_name: movieName,
        tmdb_id: tmdbId || null,
        cover,
        canonical_name: canonical.trim() || null,
        action,
        monitor_sources: monitorSources,
        custom_category_ids: [...customCats],
      });
      toast.success(
        `Movie monitor added: ${result.entry?.canonical_name || result.entry?.movie_name || movieName}`,
      );
      onOpenChange(false);
      onAdded();
    } catch {
      toast.error("Failed to save movie monitor");
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>Add Movie Monitor</DialogTitle>
          <DialogDescription>
            Watch for a film that isn&apos;t in your catalogue yet — search by title or enter
            a TMDB ID.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor="add-movie-query">Movie</Label>
            <div className="relative">
              <Search
                className="absolute top-1/2 left-3 size-4 -translate-y-1/2 text-muted-foreground"
                aria-hidden
              />
              <Input
                id="add-movie-query"
                value={query}
                placeholder="Search by title or TMDB ID…"
                autoComplete="off"
                onChange={(event) => {
                  setQuery(event.target.value);
                  if (selected) setSelected(null);
                }}
                className="pl-9"
              />
              {selected && (
                <button
                  type="button"
                  onClick={clearSelection}
                  aria-label="Clear selection"
                  className="absolute top-1/2 right-2 -translate-y-1/2 rounded p-1 text-muted-foreground hover:text-foreground"
                >
                  <X className="size-4" aria-hidden />
                </button>
              )}
              {!selected && debounced.trim().length >= 2 && results.length > 0 && (
                <ul className="absolute z-10 mt-1 max-h-64 w-full overflow-y-auto rounded-md border bg-popover shadow-md">
                  {results.map((result) => (
                    <li key={`${result.source_id}:${result.stream_id ?? result.name}`}>
                      <button
                        type="button"
                        onClick={() => pickResult(result)}
                        className="flex w-full items-center gap-3 px-3 py-2 text-left text-sm transition-colors hover:bg-muted/60"
                      >
                        {result.cover ? (
                          <img
                            src={result.cover}
                            alt=""
                            loading="lazy"
                            className="h-10 w-7 shrink-0 rounded object-cover"
                          />
                        ) : (
                          <span className="flex h-10 w-7 shrink-0 items-center justify-center rounded bg-muted">
                            <Film className="size-4 text-muted-foreground" aria-hidden />
                          </span>
                        )}
                        <span className="min-w-0 flex-1">
                          <span className="block truncate font-medium">{result.name}</span>
                          <span className="block truncate text-xs text-muted-foreground">
                            {result.source_id}
                          </span>
                        </span>
                        {result.tmdb_id && (
                          <span className="shrink-0 rounded bg-primary/15 px-1.5 py-0.5 text-[10px] font-semibold text-primary">
                            TMDB {result.tmdb_id}
                          </span>
                        )}
                      </button>
                    </li>
                  ))}
                </ul>
              )}
            </div>
            {lookup.isFetching && !selected && (
              <div className="flex items-center gap-2 text-xs text-muted-foreground">
                <Loader2 className="size-3 animate-spin" aria-hidden />
                Searching catalogue…
              </div>
            )}
          </div>

          {selected && (
            <div className="flex items-center gap-3 rounded-md border bg-muted/30 p-2.5">
              {selected.cover ? (
                <img
                  src={selected.cover}
                  alt=""
                  className="h-14 w-10 rounded object-cover"
                />
              ) : (
                <span className="flex h-14 w-10 items-center justify-center rounded bg-muted">
                  <Film className="size-5 text-muted-foreground" aria-hidden />
                </span>
              )}
              <div className="min-w-0">
                <div className="truncate text-sm font-medium">{selected.name}</div>
                <div className="text-xs text-muted-foreground">
                  {selected.tmdb_id ? `TMDB ${selected.tmdb_id}` : "No external ID"}
                </div>
              </div>
            </div>
          )}

          <div className="space-y-2">
            <Label>Action</Label>
            <div className="grid grid-cols-3 gap-2">
              {ACTIONS.map((option) => (
                <button
                  key={option.value}
                  type="button"
                  onClick={() => setAction(option.value)}
                  aria-pressed={action === option.value}
                  className={cn(
                    "rounded-lg border px-3 py-2 text-left transition-colors",
                    action === option.value
                      ? "border-primary bg-primary/10"
                      : "border-border bg-muted/30 hover:border-primary/40",
                  )}
                >
                  <div className="text-sm font-medium">{option.title}</div>
                  <div className="text-xs text-muted-foreground">{option.desc}</div>
                </button>
              ))}
            </div>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="add-movie-canonical">Canonical name</Label>
            <Input
              id="add-movie-canonical"
              value={canonical}
              placeholder="Leave blank to use the detected title"
              onChange={(event) => setCanonical(event.target.value)}
            />
          </div>

          <div className="space-y-2">
            <div className="flex items-center justify-between gap-2">
              <Label>Sources</Label>
              <label className="flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
                Apply source filter rules
                <Switch checked={applyRules} onCheckedChange={setApplyRules} />
              </label>
            </div>
            <MovieSourcePicker
              sources={vodCategories.data?.sources ?? []}
              categoriesBySource={vodCategories.data?.by_source ?? {}}
              value={sourceSel}
              onChange={setSourceSel}
              applyRules={applyRules}
            />
          </div>

          {customCategories.length > 0 && (
            <details className="rounded-md border px-3 py-2">
              <summary className="cursor-pointer text-sm font-medium">
                Custom category channels{" "}
                <span className="font-normal text-muted-foreground">(optional)</span>
              </summary>
              <div className="mt-2">
                <CustomCategoryPicker
                  categories={customCategories}
                  value={customCats}
                  onChange={setCustomCats}
                />
              </div>
            </details>
          )}
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button onClick={save} disabled={addMovie.isPending}>
            {addMovie.isPending && <Loader2 className="animate-spin" aria-hidden />}
            Save
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
