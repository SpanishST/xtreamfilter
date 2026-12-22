import { useState } from "react";
import { toast } from "sonner";
import { Loader2, Plus, Trash2 } from "lucide-react";

import type { CategoryPatternMatch, ContentType, CategoryPayload } from "@/api/types";
import { useCategoryDetail, useSaveCategory } from "@/api/hooks/browse";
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
import { Switch } from "@/components/ui/switch";
import { useSyncedForm } from "@/lib/useSyncedForm";
import { cn } from "@/lib/utils";

import { CATEGORY_ICON_KEYS, categoryIconGlyph } from "./types";

const PATTERN_MATCHES: { value: CategoryPatternMatch; label: string }[] = [
  { value: "contains", label: "Contains" },
  { value: "not_contains", label: "Does not contain" },
  { value: "starts_with", label: "Starts with" },
  { value: "ends_with", label: "Ends with" },
  { value: "exact", label: "Exact match" },
  { value: "regex", label: "Regex" },
];

const CONTENT_TYPES: { value: ContentType; label: string }[] = [
  { value: "live", label: "Channels" },
  { value: "vod", label: "Films" },
  { value: "series", label: "Series" },
];

interface CategoryForm {
  name: string;
  icon: string;
  mode: "manual" | "automatic";
  contentTypes: ContentType[];
  patternLogic: "and" | "or";
  useSourceFilters: boolean;
  notifyTelegram: boolean;
  useRecentlyAdded: boolean;
  recentlyAddedDays: string;
  patterns: { match: string; value: string }[];
}

const DEFAULT_FORM: CategoryForm = {
  name: "",
  icon: "folder",
  mode: "manual",
  contentTypes: ["live", "vod", "series"],
  patternLogic: "and",
  useSourceFilters: false,
  notifyTelegram: false,
  useRecentlyAdded: false,
  recentlyAddedDays: "7",
  patterns: [],
};

interface CategoryDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** Category id to edit; `null` creates a new one. */
  categoryId: string | null;
  /** Called with the saved (new or existing) category id. */
  onSaved: (categoryId: string) => void;
}

export function CategoryDialog({ open, onOpenChange, categoryId, onSaved }: CategoryDialogProps) {
  const [form, setForm] = useState<CategoryForm>(DEFAULT_FORM);
  const detail = useCategoryDetail(categoryId);
  const save = useSaveCategory();

  // Sync the edit form when the fetched category arrives (render-phase pattern).
  useSyncedForm(detail.data?.category, (cat) => {
    const recentlyAdded = cat.recently_added_days ?? 0;
    setForm({
      name: cat.name,
      icon: cat.icon || "folder",
      mode: cat.mode === "automatic" ? "automatic" : "manual",
      contentTypes: (cat.content_types ?? []).length > 0 ? cat.content_types : DEFAULT_FORM.contentTypes,
      patternLogic: cat.pattern_logic === "or" ? "or" : "and",
      useSourceFilters: Boolean(cat.use_source_filters),
      notifyTelegram: Boolean(cat.notify_telegram),
      useRecentlyAdded: recentlyAdded > 0,
      recentlyAddedDays: recentlyAdded > 0 ? String(recentlyAdded) : "7",
      patterns: (cat.patterns ?? []).map((p) => ({ match: p.match, value: p.value })),
    });
  });

  const set = <K extends keyof CategoryForm>(key: K, value: CategoryForm[K]) =>
    setForm((prev) => ({ ...prev, [key]: value }));

  const toggleContentType = (type: ContentType) =>
    setForm((prev) => ({
      ...prev,
      contentTypes: prev.contentTypes.includes(type)
        ? prev.contentTypes.filter((t) => t !== type)
        : [...prev.contentTypes, type],
    }));

  const submit = async () => {
    const name = form.name.trim();
    if (!name) {
      toast.error("Category name is required");
      return;
    }
    const payload: CategoryPayload = {
      name,
      icon: form.icon,
      mode: form.mode,
      content_types: form.contentTypes,
      patterns: form.patterns
        .filter((p) => p.value.trim())
        .map((p) => ({ match: p.match, value: p.value.trim(), case_sensitive: false })),
      pattern_logic: form.patternLogic,
      use_source_filters: form.useSourceFilters,
      notify_telegram: form.notifyTelegram,
      recently_added_days: form.useRecentlyAdded ? parseInt(form.recentlyAddedDays, 10) : 0,
    };
    try {
      const result = await save.mutateAsync({ id: categoryId ?? undefined, payload });
      const savedId = result.category?.id ?? categoryId ?? "";
      toast.success(categoryId ? "Category updated" : "Category created");
      onOpenChange(false);
      if (savedId) onSaved(savedId);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Failed to save category");
    }
  };

  const loadingDetail = categoryId !== null && detail.isPending;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>{categoryId ? "Edit Category" : "Create Category"}</DialogTitle>
        </DialogHeader>

        {loadingDetail ? (
          <div className="flex justify-center py-8">
            <Loader2 className="size-5 animate-spin text-primary" aria-hidden />
          </div>
        ) : (
          <div className="space-y-4">
            <div className="grid gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="category-name">Category Name</Label>
                <Input
                  id="category-name"
                  placeholder="My Category"
                  value={form.name}
                  onChange={(event) => set("name", event.target.value)}
                />
              </div>
              <div className="space-y-1.5">
                <Label>Icon</Label>
                <div className="flex flex-wrap gap-1">
                  {CATEGORY_ICON_KEYS.map((key) => (
                    <button
                      key={key}
                      type="button"
                      aria-label={`Icon ${key}`}
                      onClick={() => set("icon", key)}
                      className={cn(
                        "flex size-8 items-center justify-center rounded border text-base",
                        form.icon === key
                          ? "border-primary bg-primary/20"
                          : "border-muted/60 hover:border-primary/50",
                      )}
                    >
                      {categoryIconGlyph(key)}
                    </button>
                  ))}
                </div>
              </div>
            </div>

            <div className="space-y-1.5">
              <Label>Mode</Label>
              <div className="grid grid-cols-2 gap-2">
                {(
                  [
                    { mode: "manual", title: "Manual", desc: "Add items yourself" },
                    { mode: "automatic", title: "Automatic", desc: "Use search patterns" },
                  ] as const
                ).map((option) => (
                  <button
                    key={option.mode}
                    type="button"
                    onClick={() => set("mode", option.mode)}
                    className={cn(
                      "rounded-md border p-2 text-left",
                      form.mode === option.mode
                        ? "border-primary bg-primary/10"
                        : "border-muted/60 hover:border-primary/50",
                    )}
                  >
                    <span className="block text-sm font-semibold">{option.title}</span>
                    <span className="block text-xs text-muted-foreground">{option.desc}</span>
                  </button>
                ))}
              </div>
            </div>

            <div className="space-y-1.5">
              <Label>Content Types</Label>
              <div className="flex gap-2">
                {CONTENT_TYPES.map((option) => (
                  <button
                    key={option.value}
                    type="button"
                    onClick={() => toggleContentType(option.value)}
                    className={cn(
                      "rounded-md border px-3 py-1.5 text-sm",
                      form.contentTypes.includes(option.value)
                        ? "border-primary bg-primary/20 text-primary"
                        : "border-muted/60 text-muted-foreground hover:border-primary/50",
                    )}
                  >
                    {option.label}
                  </button>
                ))}
              </div>
            </div>

            {form.mode === "automatic" && (
              <div className="space-y-4 rounded-md border border-muted/60 p-3">
                <div className="flex items-center gap-2">
                  <Switch
                    id="use-recently-added"
                    checked={form.useRecentlyAdded}
                    onCheckedChange={(checked) => set("useRecentlyAdded", checked)}
                  />
                  <Label htmlFor="use-recently-added">Only include items added within</Label>
                  <Select
                    value={form.recentlyAddedDays}
                    onValueChange={(value) => set("recentlyAddedDays", value)}
                    disabled={!form.useRecentlyAdded}
                  >
                    <SelectTrigger size="sm" className="w-36">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {["7", "14", "30", "60", "90"].map((days) => (
                        <SelectItem key={days} value={days}>
                          Last {days} days
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                <div className="space-y-1.5">
                  <Label>Search Patterns (matches item name) — optional</Label>
                  <div className="space-y-2">
                    {(form.patterns.length === 0 ? [{ match: "contains", value: "" }] : form.patterns).map(
                      (pattern, index) => (
                        <div key={index} className="flex items-center gap-2">
                          <Select
                            value={pattern.match}
                            onValueChange={(value) =>
                              setForm((prev) => {
                                const patterns =
                                  prev.patterns.length === 0
                                    ? [{ match: "contains", value: "" }]
                                    : prev.patterns;
                                return {
                                  ...prev,
                                  patterns: patterns.map((p, i) =>
                                    i === index ? { ...p, match: value as CategoryPatternMatch } : p,
                                  ),
                                };
                              })
                            }
                          >
                            <SelectTrigger className="w-44">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              {PATTERN_MATCHES.map((option) => (
                                <SelectItem key={option.value} value={option.value}>
                                  {option.label}
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                          <Input
                            placeholder="e.g. 4K, Sport, Movie"
                            value={pattern.value}
                            onChange={(event) =>
                              setForm((prev) => {
                                const patterns =
                                  prev.patterns.length === 0
                                    ? [{ match: "contains", value: "" }]
                                    : prev.patterns;
                                return {
                                  ...prev,
                                  patterns: patterns.map((p, i) =>
                                    i === index ? { ...p, value: event.target.value } : p,
                                  ),
                                };
                              })
                            }
                          />
                          {form.patterns.length > 1 && (
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon"
                              aria-label="Remove pattern"
                              onClick={() =>
                                setForm((prev) => ({
                                  ...prev,
                                  patterns: prev.patterns.filter((_, i) => i !== index),
                                }))
                              }
                            >
                              <Trash2 className="size-4 text-destructive" aria-hidden />
                            </Button>
                          )}
                        </div>
                      ),
                    )}
                  </div>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    onClick={() =>
                      setForm((prev) => ({
                        ...prev,
                        patterns: [...prev.patterns, { match: "contains", value: "" }],
                      }))
                    }
                  >
                    <Plus className="size-4" aria-hidden /> Add Pattern
                  </Button>
                </div>

                <div className="flex items-center gap-2">
                  <Label>Match logic:</Label>
                  <Select
                    value={form.patternLogic}
                    onValueChange={(value) => set("patternLogic", value as "and" | "or")}
                  >
                    <SelectTrigger className="w-56">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="or">Match ANY pattern (OR)</SelectItem>
                      <SelectItem value="and">Match ALL patterns (AND)</SelectItem>
                    </SelectContent>
                  </Select>
                </div>

                <div className="flex items-center gap-2">
                  <Switch
                    id="cat-use-source-filters"
                    checked={form.useSourceFilters}
                    onCheckedChange={(checked) => set("useSourceFilters", checked)}
                  />
                  <Label htmlFor="cat-use-source-filters">Apply source filter rules</Label>
                </div>

                <div className="flex items-center gap-2">
                  <Switch
                    id="cat-notify-telegram"
                    checked={form.notifyTelegram}
                    onCheckedChange={(checked) => set("notifyTelegram", checked)}
                  />
                  <Label htmlFor="cat-notify-telegram">
                    📱 Send Telegram notification when new items are found
                  </Label>
                </div>
              </div>
            )}
          </div>
        )}

        <DialogFooter>
          <Button type="button" variant="secondary" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button type="button" onClick={() => void submit()} disabled={save.isPending || loadingDetail}>
            {save.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            Save Category
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
