import { useState } from "react";

import type { MonitoredMovieSource, VodCategory, VodSourceInfo } from "@/api/types";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { CATEGORY_ICON_MAP, shouldIncludeByRules } from "./shared";
import { cn } from "@/lib/utils";

/** One picked source plus its selected VOD category ids. */
export interface SourceSelection {
  sourceId: string;
  sourceName: string;
  categoryIds: string[];
}

export function selectionsFromMonitored(
  monitorSources: MonitoredMovieSource[] | undefined,
): SourceSelection[] {
  return (monitorSources ?? []).map((source) => ({
    sourceId: source.source_id,
    sourceName: source.source_name ?? source.source_id,
    categoryIds: (source.category_filter ?? []).map(String),
  }));
}

interface MovieSourcePickerProps {
  sources: VodSourceInfo[];
  categoriesBySource: Record<string, VodCategory[]>;
  value: SourceSelection[];
  onChange: (value: SourceSelection[]) => void;
  /**
   * When true (default), only categories passing the source's own group
   * filter rules are listed — mirrors the legacy "apply source filter rules"
   * toggle. When false, every category is listed.
   */
  applyRules: boolean;
}

/**
 * Per-source checkbox list with an optional per-source VOD category filter,
 * used by both the add- and edit-movie dialogs.
 */
export function MovieSourcePicker({
  sources,
  categoriesBySource,
  value,
  onChange,
  applyRules,
}: MovieSourcePickerProps) {
  const [searches, setSearches] = useState<Record<string, string>>({});

  if (sources.length === 0) {
    return (
      <p className="rounded-md border border-dashed p-3 text-xs text-muted-foreground">
        No enabled sources found.
      </p>
    );
  }

  const toggleSource = (source: VodSourceInfo, checked: boolean) => {
    if (checked) {
      onChange([
        ...value,
        { sourceId: source.id, sourceName: source.name, categoryIds: [] },
      ]);
    } else {
      onChange(value.filter((selection) => selection.sourceId !== source.id));
    }
  };

  const toggleCategory = (sourceId: string, categoryId: string, checked: boolean) => {
    onChange(
      value.map((selection) => {
        if (selection.sourceId !== sourceId) return selection;
        const categoryIds = checked
          ? [...selection.categoryIds, categoryId]
          : selection.categoryIds.filter((id) => id !== categoryId);
        return { ...selection, categoryIds };
      }),
    );
  };

  return (
    <div className="space-y-2.5">
      {sources.map((source) => {
        const selection = value.find((item) => item.sourceId === source.id);
        const checked = selection !== undefined;
        const categories = categoriesBySource[source.id] ?? [];
        const query = (searches[source.id] ?? "").trim().toLowerCase();
        const visible = categories.filter((category) => {
          if (applyRules && !shouldIncludeByRules(category.category_name, source.vod_group_filters)) {
            return false;
          }
          return !query || category.category_name.toLowerCase().includes(query);
        });
        return (
          <div key={source.id} className="space-y-1.5">
            <label className="flex cursor-pointer items-center gap-2 text-sm">
              <Checkbox
                checked={checked}
                onCheckedChange={(state) => toggleSource(source, state === true)}
              />
              <span className="font-medium">{source.name}</span>
            </label>
            {checked && categories.length > 0 && (
              <div className="ml-6 space-y-1.5 rounded-md border p-2">
                <Input
                  placeholder="Filter categories…"
                  value={searches[source.id] ?? ""}
                  onChange={(event) =>
                    setSearches((previous) => ({
                      ...previous,
                      [source.id]: event.target.value,
                    }))
                  }
                  className="h-7 text-xs"
                  aria-label={`Filter categories for ${source.name}`}
                />
                <div className="max-h-36 space-y-0.5 overflow-y-auto">
                  {visible.map((category) => {
                    const categoryId = String(category.category_id);
                    return (
                      <label
                        key={categoryId}
                        className="flex cursor-pointer items-center gap-2 rounded px-1.5 py-1 text-xs transition-colors hover:bg-muted/50"
                      >
                        <Checkbox
                          checked={selection?.categoryIds.includes(categoryId) ?? false}
                          onCheckedChange={(state) =>
                            toggleCategory(source.id, categoryId, state === true)
                          }
                        />
                        {category.category_name}
                      </label>
                    );
                  })}
                  {visible.length === 0 && (
                    <p className="px-1.5 py-1 text-xs text-muted-foreground">
                      No matching categories
                    </p>
                  )}
                </div>
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
}

interface CustomCategoryPickerProps {
  categories: { id: string; name: string; icon: string }[];
  value: Set<string>;
  onChange: (value: Set<string>) => void;
  emptyHint?: string;
}

/** Checkbox list of user-defined custom categories (optional watch scope). */
export function CustomCategoryPicker({
  categories,
  value,
  onChange,
  emptyHint = "No custom categories for this content type.",
}: CustomCategoryPickerProps) {
  if (categories.length === 0) {
    return <p className="text-xs text-muted-foreground">{emptyHint}</p>;
  }
  return (
    <div className="max-h-40 space-y-0.5 overflow-y-auto rounded-md border p-2">
      {categories.map((category) => (
        <label
          key={category.id}
          className={cn(
            "flex cursor-pointer items-center gap-2 rounded px-2 py-1.5 text-sm transition-colors hover:bg-muted/50",
          )}
        >
          <Checkbox
            checked={value.has(category.id)}
            onCheckedChange={(checked) => {
              const next = new Set(value);
              if (checked === true) next.add(category.id);
              else next.delete(category.id);
              onChange(next);
            }}
          />
          <span aria-hidden>{CATEGORY_ICON_MAP[category.icon] ?? category.icon ?? "📁"}</span>
          <span>{category.name}</span>
        </label>
      ))}
    </div>
  );
}
