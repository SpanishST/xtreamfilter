import { useEffect, useMemo, useState } from "react";
import { ChevronLeft, ChevronRight, Loader2 } from "lucide-react";
import { toast } from "sonner";

import {
  useAddSourceFilter,
  useFilterBrowserGroups,
  useFilterBrowserItems,
  type BrowserItem,
} from "@/api/hooks/settings";
import type { ContentType } from "@/api/types";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { ScrollArea } from "@/components/ui/scroll-area";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";

const ALL_GROUPS = "__all__";

interface ChannelBrowserDialogProps {
  sourceId: string;
  category: ContentType;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/** Paginated channel/movie/series browser with multi-select rule application. */
export function ChannelBrowserDialog({ sourceId, category, open, onOpenChange }: ChannelBrowserDialogProps) {
  const [page, setPage] = useState(1);
  const [search, setSearch] = useState("");
  const [debouncedSearch, setDebouncedSearch] = useState("");
  const [group, setGroup] = useState<string>(ALL_GROUPS);
  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [actionType, setActionType] = useState<"exclude" | "include">("exclude");
  const [applying, setApplying] = useState(false);

  const groups = useFilterBrowserGroups(category);
  const items = useFilterBrowserItems(
    useMemo(
      () => ({ type: category, page, search: debouncedSearch, group: group === ALL_GROUPS ? "" : group }),
      [category, page, debouncedSearch, group],
    ),
  );

  // 300ms search debounce, matching the legacy browser.
  useEffect(() => {
    const timer = setTimeout(() => setDebouncedSearch(search), 300);
    return () => clearTimeout(timer);
  }, [search]);

  const addFilter = useAddSourceFilter();

  const resetPaging = () => {
    setPage(1);
    setSelected(new Set());
  };

  const totalPages = items.data?.total_pages ?? 1;
  const currentPage = items.data?.page ?? page;
  const total = items.data?.total ?? 0;
  const list = items.data?.items ?? [];

  const toggle = (name: string) => {
    setSelected((prev) => {
      const next = new Set(prev);
      if (next.has(name)) next.delete(name);
      else next.add(name);
      return next;
    });
  };

  const applySelection = () => {
    const names = [...selected];
    if (names.length === 0) return;
    setApplying(true);
    // Legacy added filters one by one; keep that (the API has no batch add).
    let chain: Promise<unknown> = Promise.resolve();
    for (const name of names) {
      chain = chain.then(() =>
        addFilter.mutateAsync({
          sourceId,
          category,
          target: "channels",
          type: actionType,
          match: "exact",
          value: name,
          caseSensitive: false,
        }),
      );
    }
    chain
      .then(() => {
        toast.success(`Applied ${actionType} rule to ${names.length} item${names.length === 1 ? "" : "s"}`);
        onOpenChange(false);
      })
      .catch((error: unknown) => {
        toast.error(error instanceof Error ? error.message : "Failed to apply filters");
      })
      .finally(() => setApplying(false));
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-3xl">
        <DialogHeader>
          <DialogTitle>📋 Browse Items</DialogTitle>
        </DialogHeader>

        <div className="flex flex-wrap items-end gap-3">
          <div className="space-y-1">
            <span className="text-xs text-muted-foreground">Filter by Group</span>
            <Select
              value={group}
              onValueChange={(value) => {
                setGroup(value);
                resetPaging();
              }}
            >
              <SelectTrigger className="w-56" aria-label="Filter by group">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_GROUPS}>All Groups</SelectItem>
                {(groups.data ?? []).map((g) => (
                  <SelectItem key={g.name} value={g.name}>
                    {g.name} ({g.count ?? 0})
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <div className="min-w-52 flex-1 space-y-1">
            <span className="text-xs text-muted-foreground">Search</span>
            <Input
              placeholder="Search by name..."
              value={search}
              onChange={(e) => {
                setSearch(e.target.value);
                resetPaging();
              }}
              aria-label="Search by name"
            />
          </div>
          <Button
            size="icon"
            variant="secondary"
            title="Reload"
            aria-label="Reload items"
            onClick={() => void items.refetch()}
          >
            🔄
          </Button>
        </div>

        <ScrollArea className="h-[45vh] rounded-md border border-border">
          {items.isPending && (
            <div className="flex items-center justify-center gap-2 p-6 text-sm text-muted-foreground">
              <Loader2 className="size-4 animate-spin" aria-hidden />
              Loading...
            </div>
          )}
          {items.isError && <div className="p-6 text-center text-sm text-red-400">Error loading items</div>}
          {items.data && list.length === 0 && (
            <div className="p-6 text-center text-sm text-muted-foreground">No items found</div>
          )}
          {list.map((item: BrowserItem) => (
            <div
              key={`${item.name}|${item.group ?? ""}`}
              className="flex items-center gap-3 border-b border-border/40 px-3 py-2 last:border-b-0"
            >
              <Checkbox
                checked={selected.has(item.name)}
                onCheckedChange={() => toggle(item.name)}
                aria-label={`Select ${item.name}`}
              />
              {item.icon && (
                <img
                  src={item.icon}
                  alt=""
                  loading="lazy"
                  className="size-9 shrink-0 rounded object-cover"
                  onError={(e) => {
                    e.currentTarget.style.display = "none";
                  }}
                />
              )}
              <div className="min-w-0 flex-1">
                <div className="truncate text-sm">{item.name}</div>
                {item.group && <div className="truncate text-xs text-muted-foreground">{item.group}</div>}
              </div>
            </div>
          ))}
        </ScrollArea>

        <DialogFooter className="flex-wrap gap-2 sm:justify-between">
          <div className="flex items-center gap-2 text-sm text-muted-foreground">
            <Button
              size="sm"
              variant="outline"
              disabled={currentPage <= 1}
              onClick={() => setPage((p) => Math.max(1, p - 1))}
            >
              <ChevronLeft className="size-4" aria-hidden /> Prev
            </Button>
            <span>
              Page {currentPage} of {totalPages}
            </span>
            <Button
              size="sm"
              variant="outline"
              disabled={currentPage >= totalPages}
              onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
            >
              Next <ChevronRight className="size-4" aria-hidden />
            </Button>
            <span className="ml-2">
              Total: <strong className="text-foreground">{total}</strong>
            </span>
          </div>
          <div className="flex items-center gap-2">
            <Select value={actionType} onValueChange={(value) => setActionType(value as "exclude" | "include")}>
              <SelectTrigger className="w-44" aria-label="Selection action">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="exclude">Exclude Selected</SelectItem>
                <SelectItem value="include">Include Selected</SelectItem>
              </SelectContent>
            </Select>
            <Button size="sm" disabled={selected.size === 0 || applying} onClick={applySelection}>
              {applying ? "Applying…" : `Apply (${selected.size})`}
            </Button>
          </div>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
