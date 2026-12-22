import { useMemo, useState } from "react";
import { toast } from "sonner";
import { Loader2 } from "lucide-react";

import { useCustomCategories, useUpdateMovie, useVodCategories } from "@/api/hooks/monitor";
import type { MonitorAction, MonitoredMovie } from "@/api/types";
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
  selectionsFromMonitored,
  type SourceSelection,
} from "./MovieSourcePicker";

interface EditMovieDialogProps {
  movie: MonitoredMovie;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

const ACTIONS: { value: MonitorAction; title: string; desc: string }[] = [
  { value: "download", title: "Download", desc: "Download when found" },
  { value: "notify", title: "Notify", desc: "Telegram only" },
  { value: "both", title: "Both", desc: "Download + Notify" },
];

export function EditMovieDialog({ movie, open, onOpenChange }: EditMovieDialogProps) {
  const [canonical, setCanonical] = useState(movie.canonical_name ?? "");
  const [action, setAction] = useState<MonitorAction>(
    (movie.action as MonitorAction) ?? "download",
  );
  // The legacy dialog always resets the "apply source filter rules" toggle to on.
  const [applyRules, setApplyRules] = useState(true);
  const [sourceSel, setSourceSel] = useState<SourceSelection[]>(() =>
    selectionsFromMonitored(movie.monitor_sources),
  );
  const [customCats, setCustomCats] = useState<Set<string>>(
    () => new Set(movie.custom_category_ids ?? []),
  );

  const vodCategories = useVodCategories();
  const { data: customData } = useCustomCategories();
  const customCategories = useMemo(
    () =>
      (customData?.categories ?? []).filter((category) =>
        (category.content_types ?? []).includes("vod"),
      ),
    [customData],
  );

  const updateMovie = useUpdateMovie();

  const save = async () => {
    const monitorSources = sourceSel.map((selection) => ({
      source_id: selection.sourceId,
      source_name: selection.sourceName,
      category_filter: applyRules ? selection.categoryIds : [],
    }));
    try {
      await updateMovie.mutateAsync({
        id: movie.id,
        payload: {
          canonical_name: canonical.trim() || null,
          action,
          monitor_sources: monitorSources,
          custom_category_ids: [...customCats],
        },
      });
      toast.success("Movie monitor updated");
      onOpenChange(false);
    } catch {
      toast.error("Failed to save movie monitor");
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[85vh] overflow-y-auto sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>Edit: {movie.canonical_name || movie.movie_name}</DialogTitle>
          <DialogDescription>
            Adjust the action, sources and category filters for this movie monitor.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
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
            <Label htmlFor="edit-movie-canonical">Canonical name</Label>
            <Input
              id="edit-movie-canonical"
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
            <details className="rounded-md border px-3 py-2" open={customCats.size > 0}>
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
          <Button onClick={save} disabled={updateMovie.isPending}>
            {updateMovie.isPending && <Loader2 className="animate-spin" aria-hidden />}
            Save
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
