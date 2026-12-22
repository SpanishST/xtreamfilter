import { useMemo, useState } from "react";
import { Check, Loader2, X } from "lucide-react";

import { useAddSourceFilter, useGroupsForBrowser } from "@/api/hooks/settings";
import type { ContentType } from "@/api/types";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { ScrollArea } from "@/components/ui/scroll-area";

interface GroupsBrowserDialogProps {
  sourceId: string;
  category: ContentType;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/** Browse available groups for one source and quick-add include/exclude rules. */
export function GroupsBrowserDialog({ sourceId, category, open, onOpenChange }: GroupsBrowserDialogProps) {
  const groups = useGroupsForBrowser(category, open ? sourceId : null);
  const addFilter = useAddSourceFilter();
  const [search, setSearch] = useState("");
  const [addedKeys, setAddedKeys] = useState<Set<string>>(new Set());

  const filtered = useMemo(() => {
    const needle = search.trim().toLowerCase();
    const all = groups.data ?? [];
    return needle ? all.filter((g) => g.toLowerCase().includes(needle)) : all;
  }, [groups.data, search]);

  const quickAdd = (group: string, filterType: "include" | "exclude") => {
    const key = `${filterType}:${group}`;
    addFilter.mutate(
      { sourceId, category, target: "groups", type: filterType, match: "exact", value: group, caseSensitive: false },
      {
        onSuccess: () => {
          setAddedKeys((prev) => new Set(prev).add(key));
          setTimeout(() => {
            setAddedKeys((prev) => {
              const next = new Set(prev);
              next.delete(key);
              return next;
            });
          }, 1000);
        },
      },
    );
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>📁 Browse Groups</DialogTitle>
        </DialogHeader>
        <Input
          placeholder="🔍 Search groups..."
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          aria-label="Search groups"
        />
        <ScrollArea className="h-[45vh] rounded-md border border-border">
          {groups.isPending && (
            <div className="flex items-center justify-center gap-2 p-6 text-sm text-muted-foreground">
              <Loader2 className="size-4 animate-spin" aria-hidden />
              Loading groups...
            </div>
          )}
          {groups.isError && (
            <div className="p-6 text-center text-sm text-red-400">Error loading groups</div>
          )}
          {groups.data && filtered.length === 0 && (
            <div className="p-6 text-center text-sm text-muted-foreground">No groups found</div>
          )}
          {filtered.map((group) => (
            <div
              key={group}
              className="flex items-center gap-2 border-b border-border/40 px-3 py-2 last:border-b-0"
            >
              <span className="min-w-0 flex-1 break-words text-sm">{group}</span>
              <span className="flex shrink-0 gap-1.5">
                <Button
                  size="icon"
                  variant="secondary"
                  className={
                    addedKeys.has(`include:${group}`)
                      ? "size-7 bg-emerald-600 text-white hover:bg-emerald-600"
                      : "size-7 bg-emerald-600/20 text-emerald-400 hover:bg-emerald-600/30 hover:text-emerald-300"
                  }
                  title="Include Only"
                  aria-label={`Include only ${group}`}
                  onClick={() => quickAdd(group, "include")}
                >
                  <Check className="size-3.5" />
                </Button>
                <Button
                  size="icon"
                  variant="secondary"
                  className="size-7 bg-red-600/20 text-red-400 hover:bg-red-600/30 hover:text-red-300"
                  title="Exclude"
                  aria-label={`Exclude ${group}`}
                  onClick={() => quickAdd(group, "exclude")}
                >
                  <X className="size-3.5" />
                </Button>
              </span>
            </div>
          ))}
        </ScrollArea>
        <p className="text-xs text-muted-foreground">
          {filtered.length} groups found. Click ✓ to include or ✗ to exclude.
        </p>
      </DialogContent>
    </Dialog>
  );
}
