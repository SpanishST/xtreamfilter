import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { toast } from "sonner";
import { CheckSquare, Loader2, RefreshCw, Search, SearchX, SquareCheck, X } from "lucide-react";

import type { ActiveSourceDownloads, BrowseCategory, BrowseItem, ContentType } from "@/api/types";
import {
  useAddItemToCategory,
  useAddToCart,
  useBatchCart,
  useBrowse,
  useBrowseGroups,
  useCategoriesSummary,
  useRefreshCategories,
  useRemoveItemFromCategory,
  type BrowseParams,
} from "@/api/hooks/browse";
import { useSources } from "@/api/hooks/sources";
import { apiGet } from "@/api/client";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { cn } from "@/lib/utils";

import { BrowseCard } from "@/components/browse/BrowseCard";
import { BulkReviewDialog } from "@/components/browse/BulkReviewDialog";
import { CategoryDialog } from "@/components/browse/CategoryDialog";
import { DownloadConflictDialog } from "@/components/browse/DownloadConflictDialog";
import { EpisodeDialog } from "@/components/browse/EpisodeDialog";
import { ManageCategoriesDialog } from "@/components/browse/ManageCategoriesDialog";
import { MonitorSeriesDialog } from "@/components/browse/MonitorSeriesDialog";
import { VodAddDialog } from "@/components/browse/VodAddDialog";

// hls.js + mpegts.js are heavy — keep them out of the main browse chunk.
const PlayerOverlay = lazy(() =>
  import("@/components/browse/PlayerOverlay").then((m) => ({ default: m.PlayerOverlay })),
);
import type {
  BrowseCandidate,
  CartTarget,
  MonitorTarget,
  PlayTarget,
} from "@/components/browse/types";
import { candidateForGroup, candidateForItem } from "@/components/browse/selection";
import { categoryIconGlyph } from "@/components/browse/types";

const FILTERS_KEY = "browseFilters";
const PER_PAGE_OPTIONS = [25, 50, 100, 200, 0];

interface Controls {
  contentType: ContentType;
  sourceId: string;
  group: string;
  useSourceFilters: boolean;
  sortBy: string;
  sortOrder: "asc" | "desc";
  minRating: string;
  maxAddedDays: string;
  downloadStatus: string;
  perPage: number;
  categoryId: string | null;
}

const DEFAULT_CONTROLS: Controls = {
  contentType: "live",
  sourceId: "",
  group: "",
  useSourceFilters: false,
  sortBy: "",
  sortOrder: "desc",
  minRating: "0",
  maxAddedDays: "0",
  downloadStatus: "all",
  perPage: 50,
  categoryId: null,
};

/** Persisted filter shape (legacy also stores the raw search input). */
interface SavedControls extends Controls {
  search?: string;
}

function loadSavedControls(): SavedControls {
  try {
    const raw = localStorage.getItem(FILTERS_KEY);
    const parsed = raw ? JSON.parse(raw) : {};
    const merged = { ...DEFAULT_CONTROLS, ...parsed };
    if (!PER_PAGE_OPTIONS.includes(Number(merged.perPage))) merged.perPage = 50;
    return merged as SavedControls;
  } catch {
    return { ...DEFAULT_CONTROLS };
  }
}

function buildParams(controls: Controls, search: string, page: number): BrowseParams {
  return {
    type: controls.contentType,
    search: search || undefined,
    source: controls.sourceId || undefined,
    group: controls.group || undefined,
    useSourceFilters: controls.useSourceFilters,
    sortBy: controls.sortBy || undefined,
    sortOrder: controls.sortOrder,
    minRating: controls.minRating,
    maxAddedDays: controls.maxAddedDays,
    downloadStatus: controls.downloadStatus,
    categoryId: controls.categoryId ?? undefined,
    page,
    perPage: controls.perPage,
  };
}

/** Merge a candidate into the registry, deduping variants by source|stream. */
function mergeCandidate(registry: Map<string, BrowseCandidate>, candidate: BrowseCandidate): void {
  const existing = registry.get(candidate.selectionKey);
  if (!existing) {
    registry.set(candidate.selectionKey, candidate);
    return;
  }
  const variants = new Map(
    existing.variants.map((variant) => [`${variant.source_id}|${variant.stream_id}`, variant]),
  );
  for (const variant of candidate.variants) {
    variants.set(`${variant.source_id}|${variant.stream_id}`, variant);
  }
  existing.variants = Array.from(variants.values());
  existing.name = candidate.name || existing.name;
  existing.icon = candidate.icon || existing.icon;
  existing.group = candidate.group || existing.group;
}

/** Build the selectable candidates for the currently rendered results. */
function buildDisplayedCandidates(
  items: BrowseItem[],
  grouped: boolean,
  fallbackType: ContentType,
): Map<string, BrowseCandidate> {
  const map = new Map<string, BrowseCandidate>();
  for (const item of items) {
    if (grouped && Number(item.count ?? 1) > 1) {
      mergeCandidate(map, candidateForGroup(item, fallbackType));
      continue;
    }
    const single = grouped && item.items?.length ? item.items[0] : item;
    const type = single.content_type ?? fallbackType;
    if (type === "vod" || type === "series") {
      mergeCandidate(map, candidateForItem(single, fallbackType));
    }
  }
  return map;
}

interface ConflictState {
  target: PlayTarget;
  sourceName: string;
  maxConnections: number;
  activeDownloads: number;
}

export default function BrowsePage() {
  const urlParams = useMemo(() => new URLSearchParams(window.location.search), []);

  const [controls, setControls] = useState<Controls>(() => {
    const saved = loadSavedControls();
    const preType = urlParams.get("type");
    if (preType && ["live", "vod", "series"].includes(preType)) {
      saved.contentType = preType as ContentType;
    }
    return saved;
  });
  const [searchInput, setSearchInput] = useState<string>(
    () => urlParams.get("search") ?? loadSavedControls().search ?? "",
  );
  const [page, setPage] = useState(1);
  const [applied, setApplied] = useState<BrowseParams | null>(() => {
    // URL ?search= wins: run the search immediately on load (legacy defers
    // ~400ms for the dropdowns; the query itself does not need them).
    const preSearch = urlParams.get("search");
    if (preSearch) return buildParams(controls, preSearch, 1);
    return null;
  });

  // Latest-values ref so callbacks can build params without stale closures.
  // Updated in an effect (after commit) — event handlers always run later.
  const latestRef = useRef({ controls, searchInput, page });
  useEffect(() => {
    latestRef.current = { controls, searchInput, page };
  }, [controls, searchInput, page]);

  const sources = useSources();
  const categories = useCategoriesSummary();
  const groups = useBrowseGroups(controls.contentType, controls.sourceId);
  const browse = useBrowse(applied);
  const refreshCategories = useRefreshCategories();
  const addToCart = useBatchCart();
  const addSingleToCart = useAddToCart();
  const addItemToCategory = useAddItemToCategory();
  const removeItemFromCategory = useRemoveItemFromCategory();

  const categoryList = useMemo<BrowseCategory[]>(() => categories.data?.categories ?? [], [categories.data]);

  // --- Persist filters (like the legacy saveBrowseFilters) -------------------
  useEffect(() => {
    try {
      localStorage.setItem(
        FILTERS_KEY,
        JSON.stringify({
          search: searchInput,
          contentType: controls.contentType,
          sourceId: controls.sourceId,
          groupName: controls.group,
          useSourceFilters: controls.useSourceFilters,
          sortBy: controls.sortBy,
          sortOrder: controls.sortOrder,
          minRating: controls.minRating,
          maxAddedDays: controls.maxAddedDays,
          downloadStatus: controls.downloadStatus,
          perPage: String(controls.perPage),
          categoryId: controls.categoryId,
        }),
      );
    } catch {
      // Storage unavailable — ignore.
    }
  }, [controls, searchInput]);

  // --- Commit helpers --------------------------------------------------------
  const commit = useCallback((patch: Partial<Controls>, resetPage = true) => {
    const current = latestRef.current;
    const next = { ...current.controls, ...patch };
    const nextPage = resetPage ? 1 : current.page;
    setControls(next);
    setPage(nextPage);
    setApplied(buildParams(next, current.searchInput, nextPage));
  }, []);

  const goToPage = useCallback((nextPage: number) => {
    const current = latestRef.current;
    setPage(nextPage);
    setApplied(buildParams(current.controls, current.searchInput, nextPage));
  }, []);

  // --- Debounced search (300ms), with the tmdb: auto-switch ------------------
  const firstSearchRender = useRef(true);
  const suppressSearchDebounce = useRef(false);
  useEffect(() => {
    if (firstSearchRender.current) {
      firstSearchRender.current = false;
      return;
    }
    if (suppressSearchDebounce.current) {
      suppressSearchDebounce.current = false;
      return;
    }
    const value = searchInput.trim().toLowerCase();
    if (value.startsWith("tmdb:") && latestRef.current.controls.contentType === "live") {
      // Auto-switch to Films tab when a tmdb: search is typed.
      setControls((prev) => ({ ...prev, contentType: "vod" }));
    }
    const timer = setTimeout(() => {
      const current = latestRef.current;
      setPage(1);
      setApplied(buildParams(current.controls, current.searchInput, 1));
    }, 300);
    return () => clearTimeout(timer);
  }, [searchInput]);

  // --- Restore the saved category scope once categories load -----------------
  const pendingCategory = useRef<string | null>(loadSavedControls().categoryId);
  useEffect(() => {
    const pending = pendingCategory.current;
    if (!pending || categoryList.length === 0) return;
    pendingCategory.current = null;
    if (categoryList.some((cat) => cat.id === pending)) {
      commit({ categoryId: pending });
    }
  }, [categoryList, commit]);

  // --- Selection state -------------------------------------------------------
  const [selectionMode, setSelectionMode] = useState(false);
  const [selections, setSelections] = useState<Map<string, BrowseCandidate>>(new Map());
  const registryRef = useRef<Map<string, BrowseCandidate>>(new Map());

  const displayed = useMemo(
    () =>
      buildDisplayedCandidates(
        browse.data?.items ?? [],
        browse.data?.grouped ?? false,
        (applied?.type as ContentType) ?? "live",
      ),
    [browse.data, applied],
  );

  // Keep a persistent candidate registry across pages (like the legacy Map).
  useEffect(() => {
    for (const candidate of displayed.values()) mergeCandidate(registryRef.current, candidate);
  }, [displayed]);

  const displayedKeys = useMemo(() => Array.from(displayed.keys()), [displayed]);
  const allDisplayedSelected =
    displayedKeys.length > 0 && displayedKeys.every((key) => selections.has(key));

  const toggleSelect = useCallback((candidate: BrowseCandidate) => {
    mergeCandidate(registryRef.current, candidate);
    setSelections((prev) => {
      const next = new Map(prev);
      if (next.has(candidate.selectionKey)) next.delete(candidate.selectionKey);
      else next.set(candidate.selectionKey, candidate);
      return next;
    });
  }, []);

  const toggleSelectAllDisplayed = useCallback(() => {
    setSelections((prev) => {
      const next = new Map(prev);
      const select = !displayedKeys.every((key) => prev.has(key));
      for (const key of displayedKeys) {
        if (select) {
          const candidate = registryRef.current.get(key);
          if (candidate) next.set(key, candidate);
        } else {
          next.delete(key);
        }
      }
      return next;
    });
  }, [displayedKeys]);

  const clearSelection = useCallback(() => setSelections(new Map()), []);

  const toggleSelectionMode = useCallback(() => {
    setSelectionMode((prev) => {
      if (prev) setSelections(new Map());
      return !prev;
    });
  }, []);

  // --- Bulk add ---------------------------------------------------------------
  const [bulkOpen, setBulkOpen] = useState(false);

  const submitDirectBatch = useCallback(
    async (candidates: BrowseCandidate[]) => {
      const selectionsList = candidates.map((candidate) => {
        const variant = candidate.variants[0];
        return {
          content_type: candidate.content_type,
          source_id: variant.source_id,
          stream_id: variant.stream_id,
          name: candidate.name,
          icon: candidate.icon || variant.icon || "",
          group: candidate.group || variant.group || "",
          container_extension: variant.container_extension || "mp4",
        };
      });
      try {
        const data = await addToCart.mutateAsync(selectionsList);
        const skipped = (data.skipped ?? []).reduce((sum, item) => sum + (item.count ?? 0), 0);
        let message = `Added ${data.added} file${data.added === 1 ? "" : "s"}`;
        if (skipped) message += `, skipped ${skipped}`;
        toast.success(message);
        clearSelection();
      } catch (error) {
        toast.error(error instanceof Error ? error.message : "Error adding selection to cart");
      }
    },
    [addToCart, clearSelection],
  );

  // Stable identity for the selected-candidates list (BulkReviewDialog's
  // useSyncedForm resets on identity change — a fresh array each render
  // would loop).
  const selectionList = useMemo(() => Array.from(selections.values()), [selections]);

  const openBulkReview = useCallback(() => {
    if (selectionList.length === 0) return;
    // A batch of single-source movies has nothing to configure — add directly.
    const directMovieBatch = selectionList.every(
      (candidate) => candidate.content_type === "vod" && candidate.variants.length === 1,
    );
    if (directMovieBatch) {
      void submitDirectBatch(selectionList);
      return;
    }
    setBulkOpen(true);
  }, [selectionList, submitDirectBatch]);

  // --- Playback (with download-conflict check) --------------------------------
  const [playerTarget, setPlayerTarget] = useState<PlayTarget | null>(null);
  const [conflict, setConflict] = useState<ConflictState | null>(null);

  const handlePlay = useCallback(async (target: PlayTarget) => {
    try {
      const downloads = await apiGet<ActiveSourceDownloads>("/api/cart/active-source-downloads");
      const active = downloads[target.sourceId] ?? 0;
      if (active > 0) {
        const source = sources.data?.sources.find((entry) => entry.id === target.sourceId);
        const maxConn = source?.max_connections ?? 1;
        if (active >= maxConn) {
          setConflict({
            target,
            sourceName: source?.name ?? target.sourceId ?? "this source",
            maxConnections: maxConn,
            activeDownloads: active,
          });
          return;
        }
      }
    } catch {
      // Non-blocking — proceed on error.
    }
    setPlayerTarget(target);
  }, [sources.data]);

  const playerSourceIndex = useMemo(() => {
    if (!playerTarget) return 0;
    const index = sources.data?.sources.findIndex((entry) => entry.id === playerTarget.sourceId) ?? -1;
    return index < 0 ? 0 : index;
  }, [playerTarget, sources.data]);

  // --- Cart dialogs -------------------------------------------------------------
  const [vodTarget, setVodTarget] = useState<CartTarget | null>(null);
  const [episodeTarget, setEpisodeTarget] = useState<CartTarget | null>(null);
  const [monitorTarget, setMonitorTarget] = useState<MonitorTarget | null>(null);

  const handleAddToCart = useCallback((target: CartTarget) => {
    if (target.contentType === "series") {
      setEpisodeTarget(target);
    } else {
      setVodTarget(target);
    }
  }, []);

  const handleVodAdd = useCallback(
    async (picked: { sourceId: string; itemId: string; name: string; icon: string; group: string; ext: string }) => {
      try {
        await addSingleToCart.mutateAsync({
          source_id: picked.sourceId,
          stream_id: picked.itemId,
          content_type: "vod",
          name: picked.name,
          icon: picked.icon,
          group: picked.group,
          container_extension: picked.ext || "mp4",
        });
        toast.success(`Added to cart: ${picked.name}`);
      } catch (error) {
        toast.error(error instanceof Error ? error.message : "Error adding to cart");
      }
    },
    [addSingleToCart],
  );

  const sourceNames = useMemo(() => {
    const map: Record<string, string> = {};
    for (const source of sources.data?.sources ?? []) map[source.id] = source.name;
    return map;
  }, [sources.data]);

  // --- Category membership toggle ------------------------------------------------
  const handleToggleCategory = useCallback(
    (category: BrowseCategory, item: BrowseItem, contentType: ContentType) => {
      const isMember = (category.items ?? []).some(
        (entry) =>
          entry.source_id === item.source_id &&
          String(entry.id) === String(item.id) &&
          entry.content_type === contentType,
      );
      if (isMember) {
        removeItemFromCategory.mutate(
          {
            categoryId: category.id,
            contentType,
            sourceId: item.source_id,
            itemId: String(item.id),
          },
          {
            onSuccess: () => toast.info(`Removed from ${category.name}`),
            onError: (error) =>
              toast.error(error instanceof Error ? error.message : "Failed to update category"),
          },
        );
      } else {
        addItemToCategory.mutate(
          {
            categoryId: category.id,
            sourceId: item.source_id,
            itemId: String(item.id),
            contentType,
          },
          {
            onSuccess: () => toast.success(`Added to ${category.name}`),
            onError: (error) =>
              toast.error(error instanceof Error ? error.message : "Failed to update category"),
          },
        );
      }
    },
    [addItemToCategory, removeItemFromCategory],
  );

  // --- Category dialogs ------------------------------------------------------------
  const [categoryDialog, setCategoryDialog] = useState<{ open: boolean; categoryId: string | null }>({
    open: false,
    categoryId: null,
  });
  const [manageOpen, setManageOpen] = useState(false);

  const handleReset = useCallback(() => {
    try {
      localStorage.removeItem(FILTERS_KEY);
    } catch {
      // ignore
    }
    // The searchInput reset below must not re-trigger the debounced search.
    suppressSearchDebounce.current = true;
    setControls({ ...DEFAULT_CONTROLS });
    setSearchInput("");
    setPage(1);
    setApplied(null);
    clearSelection();
    setSelectionMode(false);
    toast.info("Filters reset");
  }, [clearSelection]);

  const selectScope = useCallback(
    (categoryId: string | null) => {
      const current = latestRef.current.controls;
      const nextId = categoryId !== null && categoryId === current.categoryId ? null : categoryId;
      commit({ categoryId: nextId });
      // Leaving a category scope on the live tab disables bulk selection.
      if (nextId === null && current.contentType === "live") {
        setSelectionMode(false);
        setSelections(new Map());
      }
    },
    [commit],
  );

  const setContentType = useCallback((type: ContentType) => {
    // Legacy behaviour: switching tabs does not auto-search.
    setControls((prev) => ({ ...prev, contentType: type, group: "" }));
    setPage(1);
    // Legacy updateSelectionAvailability: bulk selection needs films/series
    // or a category scope — leaving it exits selection mode (and clears).
    if (type === "live" && latestRef.current.controls.categoryId === null) {
      setSelectionMode(false);
      setSelections(new Map());
    }
  }, []);

  const inCategoryView = controls.categoryId !== null;
  const showSortRow = inCategoryView || ["vod", "series"].includes(controls.contentType);
  const downloadStatusDisabled = !inCategoryView && controls.contentType === "live";
  const items = browse.data?.items ?? [];
  const grouped = browse.data?.grouped ?? false;
  const showingCount = items.length;
  const totalCount = browse.data?.total ?? 0;
  const totalPages = browse.data?.total_pages ?? 1;

  const groupOptions = useMemo(() => {
    if (browse.data?.groups && browse.data.groups.length > 0) return browse.data.groups;
    return groups.data?.groups ?? [];
  }, [browse.data, groups.data]);

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-2xl font-bold tracking-tight">Browse</h1>
        <p className="text-sm text-muted-foreground">
          Search films, series and live channels across all sources.
        </p>
      </div>

      {/* Category scope pills */}
      <div className="flex flex-wrap items-center gap-1.5">
        <button
          type="button"
          onClick={() => selectScope(null)}
          className={cn(
            "flex items-center gap-1.5 rounded-full border px-3 py-1.5 text-sm",
            controls.categoryId === null
              ? "border-primary bg-primary/15 text-primary"
              : "border-muted/60 text-muted-foreground hover:border-primary/50",
          )}
        >
          <span aria-hidden>📋</span> All Content
        </button>
        {categoryList.length > 0 && <div className="mx-1 h-5 w-px bg-muted/60" aria-hidden />}
        {categoryList.map((cat) => {
          // The summary endpoint provides pre-aggregated item_count.
          const count = cat.item_count ?? 0;
          const active = controls.categoryId === cat.id;
          return (
            <button
              key={cat.id}
              type="button"
              onClick={() => selectScope(cat.id)}
              className={cn(
                "flex items-center gap-1.5 rounded-full border px-3 py-1.5 text-sm",
                active
                  ? "border-primary bg-primary/15 text-primary"
                  : "border-muted/60 text-muted-foreground hover:border-primary/50",
              )}
            >
              <span aria-hidden>{categoryIconGlyph(cat.icon)}</span>
              <span className="max-w-40 truncate">
                {cat.name}
                {cat.mode === "automatic" ? " 🤖" : ""}
              </span>
              <span className="rounded-full bg-muted px-1.5 text-xs">{count}</span>
            </button>
          );
        })}
        <div className="ml-1 flex items-center gap-1.5">
          <Button
            type="button"
            variant="secondary"
            size="sm"
            title="Refresh automatic categories"
            aria-label="Refresh automatic categories"
            disabled={refreshCategories.isPending}
            onClick={() => refreshCategories.mutate()}
          >
            <RefreshCw className={cn("size-3.5", refreshCategories.isPending && "animate-spin")} aria-hidden />
          </Button>
          <Button
            type="button"
            size="sm"
            onClick={() => setCategoryDialog({ open: true, categoryId: null })}
          >
            + New
          </Button>
          <Button type="button" variant="secondary" size="sm" onClick={() => setManageOpen(true)}>
            Manage
          </Button>
        </div>
      </div>

      {/* Controls */}
      <div className="rounded-lg border bg-card p-4">
        {!inCategoryView && (
          <div className="flex flex-wrap items-end gap-3">
            <div className="min-w-56 flex-1 space-y-1.5">
              <Label htmlFor="browse-search">Search</Label>
              <div className="flex gap-2">
                <Input
                  id="browse-search"
                  placeholder="Search films, series, channels... or tmdb:12345"
                  value={searchInput}
                  onChange={(event) => setSearchInput(event.target.value)}
                  onKeyDown={(event) => {
                    if (event.key === "Enter") {
                      const current = latestRef.current;
                      setPage(1);
                      setApplied(buildParams(current.controls, current.searchInput, 1));
                    }
                  }}
                />
                <Button
                  type="button"
                  onClick={() => {
                    const current = latestRef.current;
                    setPage(1);
                    setApplied(buildParams(current.controls, current.searchInput, 1));
                  }}
                  className="shrink-0"
                >
                  <Search className="size-4" aria-hidden /> Search
                </Button>
              </div>
            </div>

            <div className="space-y-1.5">
              <Label>Content Type</Label>
              <div className="flex gap-1">
                {(
                  [
                    { value: "vod", label: "Films" },
                    { value: "series", label: "Series" },
                    { value: "live", label: "Live" },
                  ] as const
                ).map((option) => (
                  <button
                    key={option.value}
                    type="button"
                    onClick={() => setContentType(option.value)}
                    className={cn(
                      "rounded-md border px-3 py-1.5 text-sm",
                      controls.contentType === option.value
                        ? "border-primary bg-primary/15 text-primary"
                        : "border-muted/60 text-muted-foreground hover:border-primary/50",
                    )}
                  >
                    {option.label}
                  </button>
                ))}
              </div>
            </div>

            <div className="w-44 space-y-1.5">
              <Label>Source</Label>
              <Select
                value={controls.sourceId || "__all__"}
                onValueChange={(value) =>
                  setControls((prev) => ({ ...prev, sourceId: value === "__all__" ? "" : value, group: "" }))
                }
              >
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="__all__">All Sources</SelectItem>
                  {(sources.data?.sources ?? []).map((source) => (
                    <SelectItem key={source.id} value={source.id}>
                      {source.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="w-48 space-y-1.5">
              <Label>Group</Label>
              <Select
                value={controls.group || "__all__"}
                onValueChange={(value) =>
                  setControls((prev) => ({ ...prev, group: value === "__all__" ? "" : value }))
                }
              >
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="__all__">All Groups</SelectItem>
                  {groupOptions.map((group) => (
                    <SelectItem key={group.name} value={group.name}>
                      {group.name} ({group.count})
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="flex items-center gap-2 self-center pt-5">
              <Switch
                id="use-source-filters-browse"
                checked={controls.useSourceFilters}
                onCheckedChange={(checked) => setControls((prev) => ({ ...prev, useSourceFilters: checked }))}
              />
              <Label htmlFor="use-source-filters-browse" className="whitespace-nowrap">
                Apply source filter rules
              </Label>
            </div>

            <Button type="button" variant="secondary" onClick={handleReset} title="Clear all filters and search">
              ↺ Reset
            </Button>
          </div>
        )}

        {showSortRow && (
          <div className="mt-3 flex flex-wrap items-end gap-3 border-t pt-3 first:border-0 first:pt-0">
            <div className="w-44 space-y-1.5">
              <Label>Download Status</Label>
              <Select
                value={controls.downloadStatus}
                onValueChange={(value) => commit({ downloadStatus: value })}
                disabled={downloadStatusDisabled}
              >
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="all">All</SelectItem>
                  <SelectItem value="downloaded">Already downloaded</SelectItem>
                  <SelectItem value="not_downloaded">Not downloaded yet</SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="w-36 space-y-1.5">
              <Label>Sort By</Label>
              <Select value={controls.sortBy || "__default__"} onValueChange={(value) => commit({ sortBy: value === "__default__" ? "" : value })}>
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="__default__">Default</SelectItem>
                  <SelectItem value="name">Name</SelectItem>
                  <SelectItem value="added">Added Date</SelectItem>
                  <SelectItem value="rating">Rating</SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="w-32 space-y-1.5">
              <Label>Order</Label>
              <Select value={controls.sortOrder} onValueChange={(value) => commit({ sortOrder: value as "asc" | "desc" })}>
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="desc">Descending</SelectItem>
                  <SelectItem value="asc">Ascending</SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="w-28 space-y-1.5">
              <Label>Min Rating</Label>
              <Select value={controls.minRating} onValueChange={(value) => commit({ minRating: value })}>
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {Array.from({ length: 10 }, (_, rating) => (
                    <SelectItem key={rating} value={String(rating)}>
                      {rating === 0 ? "Any" : `${rating}+`}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="w-36 space-y-1.5">
              <Label>Added Within</Label>
              <Select value={controls.maxAddedDays} onValueChange={(value) => commit({ maxAddedDays: value })}>
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="0">Any time</SelectItem>
                  <SelectItem value="1">Last 24h</SelectItem>
                  <SelectItem value="7">Last 7 days</SelectItem>
                  <SelectItem value="14">Last 14 days</SelectItem>
                  <SelectItem value="30">Last 30 days</SelectItem>
                  <SelectItem value="90">Last 3 months</SelectItem>
                  <SelectItem value="180">Last 6 months</SelectItem>
                  <SelectItem value="365">Last year</SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>
        )}
      </div>

      {/* Stats bar */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm text-muted-foreground">
          Showing <strong className="text-foreground">{showingCount}</strong> of{" "}
          <strong className="text-foreground">{totalCount}</strong> items
        </p>
        <div className="flex items-center gap-2">
          <label className="flex items-center gap-1.5 text-sm text-muted-foreground">
            Results
            <Select
              value={String(controls.perPage)}
              onValueChange={(value) => commit({ perPage: Number(value) })}
            >
              <SelectTrigger size="sm" className="w-28">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {PER_PAGE_OPTIONS.map((option) => (
                  <SelectItem key={option} value={String(option)}>
                    {option === 0 ? "All" : `${option} / page`}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </label>
          <Button
            type="button"
            variant="secondary"
            size="sm"
            disabled={!selectionMode || displayedKeys.length === 0}
            onClick={toggleSelectAllDisplayed}
          >
            {allDisplayedSelected ? (
              <>
                <X className="size-3.5" aria-hidden /> Clear shown
              </>
            ) : (
              <>
                <SquareCheck className="size-3.5" aria-hidden /> Select all shown
              </>
            )}
          </Button>
          <Button
            type="button"
            variant={selectionMode ? "default" : "secondary"}
            size="sm"
            disabled={downloadStatusDisabled}
            title={
              downloadStatusDisabled
                ? "Bulk download is available for films and series"
                : "Select titles for bulk download"
            }
            onClick={toggleSelectionMode}
          >
            {selectionMode ? (
              <>
                <X className="size-3.5" aria-hidden /> Done selecting
              </>
            ) : (
              <>
                <CheckSquare className="size-3.5" aria-hidden /> Select
              </>
            )}
          </Button>
        </div>
      </div>

      {/* Selection bar */}
      {selectionMode && selections.size > 0 && (
        <div className="flex flex-wrap items-center gap-3 rounded-lg border border-primary/30 bg-primary/10 px-4 py-2.5">
          <p className="text-sm">
            <strong className="text-primary">{selections.size}</strong> titles selected
          </p>
          <Button type="button" variant="secondary" size="sm" onClick={clearSelection}>
            Clear
          </Button>
          <Button type="button" size="sm" onClick={openBulkReview}>
            Configure and add
          </Button>
        </div>
      )}

      {/* Results */}
      {applied === null ? (
        <div className="flex flex-col items-center justify-center gap-3 rounded-lg border border-dashed bg-card/40 px-6 py-16 text-center">
          <SearchX className="size-10 text-muted-foreground/50" aria-hidden />
          <h3 className="font-semibold text-muted-foreground">No content found</h3>
          <p className="text-sm text-muted-foreground/80">
            Use the filters above and click <strong>Search</strong> to find content.
          </p>
        </div>
      ) : browse.isFetching && items.length === 0 ? (
        <div className="flex items-center justify-center gap-2 py-16 text-muted-foreground">
          <Loader2 className="size-5 animate-spin" aria-hidden /> Loading content...
        </div>
      ) : items.length === 0 ? (
        <div className="flex flex-col items-center justify-center gap-3 rounded-lg border border-dashed bg-card/40 px-6 py-16 text-center">
          <SearchX className="size-10 text-muted-foreground/50" aria-hidden />
          <h3 className="font-semibold text-muted-foreground">No content found</h3>
          <p className="text-sm text-muted-foreground/80">Try adjusting your filters or search terms</p>
        </div>
      ) : (
        <>
          <div className="grid grid-cols-2 gap-4 sm:grid-cols-3 md:grid-cols-4 lg:grid-cols-5 xl:grid-cols-6">
            {items.map((item) => {
              // Legacy renderContent: grouped cards stay as-is; single cards
              // within a grouped response render the first sub-item.
              const isGroup = grouped && Number(item.count ?? 1) > 1;
              const cardItem = isGroup
                ? item
                : grouped && item.items?.length
                  ? item.items[0]
                  : item;
              const key = selectionKeyFor(cardItem, isGroup);
              return (
                <BrowseCard
                  key={`${cardItem.source_id}-${cardItem.id}-${cardItem.name}`}
                  item={cardItem}
                  grouped={isGroup}
                  fallbackType={(applied?.type as ContentType) ?? "live"}
                  inCategoryView={inCategoryView}
                  categories={categoryList}
                  selectionMode={selectionMode}
                  selected={key !== null && selections.has(key)}
                  onToggleSelect={toggleSelect}
                  onPlay={(target) => void handlePlay(target)}
                  onAddToCart={handleAddToCart}
                  onMonitor={setMonitorTarget}
                  onToggleCategory={handleToggleCategory}
                />
              );
            })}
          </div>

          {totalPages > 1 && (
            <div className="flex items-center justify-center gap-2 pt-2">
              <Button type="button" variant="secondary" size="sm" disabled={page <= 1} onClick={() => goToPage(1)}>
                First
              </Button>
              <Button
                type="button"
                variant="secondary"
                size="sm"
                disabled={page <= 1}
                onClick={() => goToPage(page - 1)}
              >
                Previous
              </Button>
              <span className="px-2 text-sm text-muted-foreground">
                Page <strong className="text-foreground">{page}</strong> of{" "}
                <strong className="text-foreground">{totalPages}</strong>
              </span>
              <Button
                type="button"
                variant="secondary"
                size="sm"
                disabled={page >= totalPages}
                onClick={() => goToPage(page + 1)}
              >
                Next
              </Button>
              <Button
                type="button"
                variant="secondary"
                size="sm"
                disabled={page >= totalPages}
                onClick={() => goToPage(totalPages)}
              >
                Last
              </Button>
            </div>
          )}
        </>
      )}

      {/* Dialogs */}
      {categoryDialog.open && (
        <CategoryDialog
          open={categoryDialog.open}
          onOpenChange={(open) => setCategoryDialog((prev) => ({ ...prev, open }))}
          categoryId={categoryDialog.categoryId}
          onSaved={(categoryId) => commit({ categoryId })}
        />
      )}

      <ManageCategoriesDialog
        open={manageOpen}
        onOpenChange={setManageOpen}
        categories={categoryList}
        onEdit={(categoryId) => setCategoryDialog({ open: true, categoryId })}
        onCreate={() => setCategoryDialog({ open: true, categoryId: null })}
      />

      {vodTarget && (
        <VodAddDialog
          open
          onOpenChange={(open) => !open && setVodTarget(null)}
          target={vodTarget}
          sourceNames={sourceNames}
          onAdd={handleVodAdd}
        />
      )}

      {episodeTarget && (
        <EpisodeDialog
          open
          onOpenChange={(open) => !open && setEpisodeTarget(null)}
          target={{
            sourceId: episodeTarget.sourceId,
            seriesId: episodeTarget.itemId,
            seriesName: episodeTarget.name,
            icon: episodeTarget.icon,
            group: episodeTarget.group,
            allSources: episodeTarget.allSources,
          }}
          sourceNames={sourceNames}
          onPlayEpisode={(target) => void handlePlay(target)}
        />
      )}

      {monitorTarget && (
        <MonitorSeriesDialog
          open
          onOpenChange={(open) => !open && setMonitorTarget(null)}
          target={monitorTarget}
        />
      )}

      {bulkOpen && (
        <BulkReviewDialog
          open
          onOpenChange={setBulkOpen}
          candidates={selectionList}
          sourceNames={sourceNames}
          onAdded={() => {
            setBulkOpen(false);
            clearSelection();
          }}
        />
      )}

      {conflict && (
        <DownloadConflictDialog
          open
          sourceName={conflict.sourceName}
          maxConnections={conflict.maxConnections}
          activeDownloads={conflict.activeDownloads}
          onDecision={(proceed) => {
            const target = conflict.target;
            setConflict(null);
            if (proceed) setPlayerTarget(target);
          }}
        />
      )}

      {playerTarget && (
        <Suspense
          fallback={
            <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/85">
              <Loader2 className="size-6 animate-spin text-primary" aria-hidden />
            </div>
          }
        >
          <PlayerOverlay
            target={playerTarget}
            sourceIndex={playerSourceIndex}
            sourceName={sourceNames[playerTarget.sourceId]}
            onClose={() => setPlayerTarget(null)}
          />
        </Suspense>
      )}
    </div>
  );
}

/** Selection key a card would register for (mirrors BrowseCard's candidate). */
function selectionKeyFor(item: BrowseItem, isGroup: boolean): string | null {
  const type = (isGroup ? item.items?.[0]?.content_type : item.content_type) ?? "live";
  if (type !== "vod" && type !== "series") return null;
  if (isGroup) {
    const tmdb = item.tmdb_id ? String(item.tmdb_id) : "";
    return `group|${type}|${tmdb || String(item.name ?? "").toLowerCase().trim()}`;
  }
  return `${type}|${item.source_id ?? ""}|${item.id ?? ""}`;
}
