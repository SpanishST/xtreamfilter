import { useEffect, useState } from "react";
import { toast } from "sonner";
import { Ban, Filter, ListFilter, Plus, Search, X } from "lucide-react";

import {
  useAddSourceFilter,
  useChannelQuickSearch,
  useDeleteSourceFilter,
  useSourceFilters,
} from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import type { ContentType, GroupFilterRule } from "@/api/types";
import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { CollapsibleCard } from "@/components/common/CollapsibleCard";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { cn } from "@/lib/utils";
import { ChannelBrowserDialog } from "./ChannelBrowserDialog";
import { GroupsBrowserDialog } from "./GroupsBrowserDialog";

const CATEGORY_LABELS: Record<ContentType, string> = {
  live: "📺 Live TV",
  vod: "🎬 Movies",
  series: "📺 Series",
};

const MATCH_OPTIONS = [
  { value: "contains", label: "Contains" },
  { value: "not_contains", label: "Not Contains" },
  { value: "starts_with", label: "Starts With" },
  { value: "ends_with", label: "Ends With" },
  { value: "exact", label: "Exact Match" },
  { value: "regex", label: "Regex" },
  { value: "all", label: "All (Match Everything)" },
];

const MATCH_LABELS: Record<string, string> = {
  contains: "contains",
  not_contains: "not contains",
  starts_with: "starts with",
  ends_with: "ends with",
  exact: "equals",
  regex: "regex",
  all: "⛔ ALL",
};

interface BuilderForm {
  type: "include" | "exclude";
  match: string;
  value: string;
  caseSensitive: boolean;
}

const EMPTY_FORM: BuilderForm = { type: "exclude", match: "contains", value: "", caseSensitive: false };

function FilterList({
  filters,
  categoryLabel,
  target,
  onDelete,
}: {
  filters: GroupFilterRule[];
  categoryLabel: string;
  target: string;
  onDelete: (index: number) => void;
}) {
  if (filters.length === 0) {
    return (
      <div className="rounded-lg border border-dashed border-border p-4 text-center text-sm text-muted-foreground">
        No {target} filters for {categoryLabel}
      </div>
    );
  }
  return (
    <div className="space-y-1.5">
      {filters.map((rule, index) => {
        const isAll = rule.match === "all";
        return (
          <div
            key={index}
            className={cn(
              "flex items-center gap-2 rounded-md border px-3 py-2 text-sm",
              isAll ? "border-red-500/50 bg-red-500/15" : "border-border bg-black/20",
            )}
          >
            <span
              className={cn(
                "rounded px-1.5 py-0.5 text-xs font-semibold uppercase",
                rule.type === "include" ? "bg-emerald-500/15 text-emerald-400" : "bg-red-500/15 text-red-400",
              )}
            >
              {rule.type}
            </span>
            <span className="text-xs text-muted-foreground">{MATCH_LABELS[rule.match ?? ""] ?? rule.match}</span>
            <span className="min-w-0 flex-1 truncate">
              {isAll ? "(everything)" : `${rule.value}${rule.case_sensitive ? " (case)" : ""}`}
            </span>
            <Button
              size="icon"
              variant="ghost"
              className="size-7 text-muted-foreground hover:text-foreground"
              title="Delete rule"
              aria-label="Delete rule"
              onClick={() => onDelete(index)}
            >
              <X className="size-3.5" aria-hidden />
            </Button>
          </div>
        );
      })}
    </div>
  );
}

export function FilterRulesCard() {
  const sources = useSources();
  const [sourceId, setSourceId] = useState<string | null>(null);
  const [category, setCategory] = useState<ContentType>("live");
  const [tab, setTab] = useState<"groups" | "channels">("groups");
  const [groupForm, setGroupForm] = useState<BuilderForm>(EMPTY_FORM);
  const [channelForm, setChannelForm] = useState<BuilderForm>(EMPTY_FORM);
  const [channelSearch, setChannelSearch] = useState("");
  const [debouncedChannelSearch, setDebouncedChannelSearch] = useState("");
  const [confirmExcludeAll, setConfirmExcludeAll] = useState<"groups" | "channels" | null>(null);
  const [groupsBrowserOpen, setGroupsBrowserOpen] = useState(false);
  const [channelBrowserOpen, setChannelBrowserOpen] = useState(false);

  const sourceList = sources.data?.sources ?? [];
  // Guard against a deleted source staying selected.
  const activeSourceId = sourceList.some((s) => s.id === sourceId) ? sourceId : null;
  const filters = useSourceFilters(activeSourceId);
  const addFilter = useAddSourceFilter();
  const deleteFilter = useDeleteSourceFilter();

  // 300ms debounce for the inline channel search, like the legacy page.
  useEffect(() => {
    const timer = setTimeout(() => setDebouncedChannelSearch(channelSearch), 300);
    return () => clearTimeout(timer);
  }, [channelSearch]);

  const quickSearch = useChannelQuickSearch(category, activeSourceId ? debouncedChannelSearch : "");

  const addRule = (target: "groups" | "channels", form: BuilderForm) => {
    if (!activeSourceId) {
      toast.error("Please select a source first");
      return;
    }
    let value = form.value.trim();
    if (form.match === "all") {
      value = "*";
    } else if (!value) {
      toast.error("Please enter a value");
      return;
    }
    addFilter.mutate(
      {
        sourceId: activeSourceId,
        category,
        target,
        type: form.type,
        match: form.match,
        value,
        caseSensitive: form.caseSensitive,
      },
      {
        onSuccess: () => {
          if (form.match !== "all") {
            if (target === "groups") setGroupForm((prev) => ({ ...prev, value: "" }));
            else setChannelForm((prev) => ({ ...prev, value: "" }));
          }
        },
        onError: (error) => {
          toast.error(error instanceof Error ? error.message : "Failed to add filter");
        },
      },
    );
  };

  const excludeAll = (target: "groups" | "channels") => {
    if (!activeSourceId) return;
    addFilter.mutate(
      {
        sourceId: activeSourceId,
        category,
        target,
        type: "exclude",
        match: "all",
        value: "*",
        caseSensitive: false,
      },
      {
        onError: (error) => {
          toast.error(error instanceof Error ? error.message : "Failed to add filter");
        },
      },
    );
  };

  const removeRule = (target: "groups" | "channels", index: number) => {
    if (!activeSourceId) return;
    deleteFilter.mutate(
      { sourceId: activeSourceId, category, target, index },
      {
        onError: (error) => {
          toast.error(error instanceof Error ? error.message : "Failed to delete filter");
        },
      },
    );
  };

  const categoryLabel = CATEGORY_LABELS[category];

  return (
    <>
      <CollapsibleCard
        icon={<Filter className="size-5 text-primary" aria-hidden />}
        title="Filter Rules"
        description="Filters are configured per source. Select a source to edit its filters."
      >
        <div className="max-w-sm space-y-1.5">
          <Label htmlFor="filter-source">Select Source</Label>
          <Select
            value={activeSourceId ?? ""}
            onValueChange={(value) => setSourceId(value || null)}
          >
            <SelectTrigger id="filter-source" aria-label="Select source">
              <SelectValue placeholder="-- Select a source --" />
            </SelectTrigger>
            <SelectContent>
              {sourceList.map((source) => (
                <SelectItem key={source.id} value={source.id}>
                  {source.name || source.id}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        {activeSourceId && (
          <div className="space-y-4">
            <Tabs value={category} onValueChange={(value) => setCategory(value as ContentType)}>
              <TabsList>
                {(Object.keys(CATEGORY_LABELS) as ContentType[]).map((cat) => (
                  <TabsTrigger key={cat} value={cat}>
                    {CATEGORY_LABELS[cat]}
                  </TabsTrigger>
                ))}
              </TabsList>
            </Tabs>

            <Tabs value={tab} onValueChange={(value) => setTab(value as "groups" | "channels")}>
              <TabsList>
                <TabsTrigger value="groups">
                  <ListFilter className="size-4" aria-hidden /> Group Filters
                </TabsTrigger>
                <TabsTrigger value="channels">
                  <Search className="size-4" aria-hidden /> Channel/Name Filters
                </TabsTrigger>
              </TabsList>

              <TabsContent value="groups" className="mt-4 space-y-4">
                <div className="grid gap-3 sm:grid-cols-[auto_auto_1fr_auto_auto] sm:items-end">
                  <div className="space-y-1">
                    <Label>Action</Label>
                    <Select
                      value={groupForm.type}
                      onValueChange={(value) => setGroupForm((prev) => ({ ...prev, type: value as "include" | "exclude" }))}
                    >
                      <SelectTrigger className="w-36" aria-label="Group filter action">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="exclude">Exclude</SelectItem>
                        <SelectItem value="include">Include Only</SelectItem>
                      </SelectContent>
                    </Select>
                  </div>
                  <div className="space-y-1">
                    <Label>Match Type</Label>
                    <Select
                      value={groupForm.match}
                      onValueChange={(value) => setGroupForm((prev) => ({ ...prev, match: value }))}
                    >
                      <SelectTrigger className="w-44" aria-label="Group match type">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        {MATCH_OPTIONS.map((option) => (
                          <SelectItem key={option.value} value={option.value}>
                            {option.label}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>
                  <div className="space-y-1">
                    <Label>Value</Label>
                    <Input
                      placeholder="e.g., AR|, ADULT, XXX"
                      value={groupForm.value}
                      disabled={groupForm.match === "all"}
                      onChange={(e) => setGroupForm((prev) => ({ ...prev, value: e.target.value }))}
                      onKeyDown={(e) => {
                        if (e.key === "Enter") addRule("groups", groupForm);
                      }}
                    />
                  </div>
                  <div className="flex h-9 items-center gap-2">
                    <Checkbox
                      id="group-case"
                      checked={groupForm.caseSensitive}
                      onCheckedChange={(checked) => setGroupForm((prev) => ({ ...prev, caseSensitive: checked === true }))}
                    />
                    <Label htmlFor="group-case" className="text-sm font-normal">
                      Case
                    </Label>
                  </div>
                  <Button size="sm" disabled={addFilter.isPending} onClick={() => addRule("groups", groupForm)}>
                    <Plus className="size-4" aria-hidden /> Add
                  </Button>
                </div>

                <Button
                  size="sm"
                  variant="destructive"
                  title="Exclude all groups, then use Include rules to whitelist"
                  onClick={() => setConfirmExcludeAll("groups")}
                >
                  <Ban className="size-4" aria-hidden /> Exclude All Groups
                </Button>

                <FilterList
                  filters={filters.data?.[category]?.groups ?? []}
                  categoryLabel={categoryLabel}
                  target="group"
                  onDelete={(index) => removeRule("groups", index)}
                />

                <div className="space-y-2 rounded-lg border border-border bg-muted/20 p-3">
                  <p className="text-xs font-medium text-muted-foreground">Quick Add — browse available groups:</p>
                  <Button size="sm" variant="secondary" onClick={() => setGroupsBrowserOpen(true)}>
                    📁 Browse Groups
                  </Button>
                </div>
              </TabsContent>

              <TabsContent value="channels" className="mt-4 space-y-4">
                <div className="grid gap-3 sm:grid-cols-[auto_auto_1fr_auto_auto] sm:items-end">
                  <div className="space-y-1">
                    <Label>Action</Label>
                    <Select
                      value={channelForm.type}
                      onValueChange={(value) => setChannelForm((prev) => ({ ...prev, type: value as "include" | "exclude" }))}
                    >
                      <SelectTrigger className="w-36" aria-label="Channel filter action">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="exclude">Exclude</SelectItem>
                        <SelectItem value="include">Include Only</SelectItem>
                      </SelectContent>
                    </Select>
                  </div>
                  <div className="space-y-1">
                    <Label>Match Type</Label>
                    <Select
                      value={channelForm.match}
                      onValueChange={(value) => setChannelForm((prev) => ({ ...prev, match: value }))}
                    >
                      <SelectTrigger className="w-44" aria-label="Channel match type">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        {MATCH_OPTIONS.map((option) => (
                          <SelectItem key={option.value} value={option.value}>
                            {option.label}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>
                  <div className="space-y-1">
                    <Label>Value</Label>
                    <Input
                      placeholder="e.g., TEST, XXX, 18+"
                      value={channelForm.value}
                      disabled={channelForm.match === "all"}
                      onChange={(e) => setChannelForm((prev) => ({ ...prev, value: e.target.value }))}
                      onKeyDown={(e) => {
                        if (e.key === "Enter") addRule("channels", channelForm);
                      }}
                    />
                  </div>
                  <div className="flex h-9 items-center gap-2">
                    <Checkbox
                      id="channel-case"
                      checked={channelForm.caseSensitive}
                      onCheckedChange={(checked) => setChannelForm((prev) => ({ ...prev, caseSensitive: checked === true }))}
                    />
                    <Label htmlFor="channel-case" className="text-sm font-normal">
                      Case
                    </Label>
                  </div>
                  <Button size="sm" disabled={addFilter.isPending} onClick={() => addRule("channels", channelForm)}>
                    <Plus className="size-4" aria-hidden /> Add
                  </Button>
                </div>

                <Button
                  size="sm"
                  variant="destructive"
                  title="Exclude all channels, then use Include rules to whitelist"
                  onClick={() => setConfirmExcludeAll("channels")}
                >
                  <Ban className="size-4" aria-hidden /> Exclude All Channels
                </Button>

                <FilterList
                  filters={filters.data?.[category]?.channels ?? []}
                  categoryLabel={categoryLabel}
                  target="channel"
                  onDelete={(index) => removeRule("channels", index)}
                />

                <div className="space-y-2 rounded-lg border border-border bg-muted/20 p-3">
                  <p className="text-xs font-medium text-muted-foreground">Search and browse channels:</p>
                  <div className="flex gap-2">
                    <Input
                      placeholder="Type to search..."
                      value={channelSearch}
                      onChange={(e) => setChannelSearch(e.target.value)}
                      aria-label="Search channels"
                    />
                    <Button size="sm" variant="secondary" className="shrink-0" onClick={() => setChannelBrowserOpen(true)}>
                      📋 Browse All
                    </Button>
                  </div>
                  {channelSearch.trim().length >= 2 && (
                    <div className="max-h-64 space-y-1 overflow-y-auto">
                      {quickSearch.isPending && <p className="p-2 text-sm text-muted-foreground">Searching...</p>}
                      {quickSearch.data && quickSearch.data.items.length === 0 && (
                        <p className="p-2 text-sm text-muted-foreground">No channels found</p>
                      )}
                      {quickSearch.data?.items.map((item) => (
                        <div key={`${item.name}|${item.group ?? ""}`} className="flex items-center gap-2 rounded px-2 py-1.5 text-sm hover:bg-muted/40">
                          <span className="min-w-0 flex-1 truncate">
                            {item.name}
                            {item.group && <span className="ml-2 rounded bg-muted px-1.5 py-0.5 text-xs text-muted-foreground">{item.group}</span>}
                          </span>
                          <Button
                            size="icon"
                            variant="secondary"
                            className="size-7 bg-emerald-600/20 text-emerald-400 hover:bg-emerald-600/30"
                            title="Include"
                            aria-label={`Include ${item.name}`}
                            onClick={() =>
                              addFilter.mutate({
                                sourceId: activeSourceId,
                                category,
                                target: "channels",
                                type: "include",
                                match: "exact",
                                value: item.name,
                                caseSensitive: false,
                              })
                            }
                          >
                            ✓
                          </Button>
                          <Button
                            size="icon"
                            variant="secondary"
                            className="size-7 bg-red-600/20 text-red-400 hover:bg-red-600/30"
                            title="Exclude"
                            aria-label={`Exclude ${item.name}`}
                            onClick={() =>
                              addFilter.mutate({
                                sourceId: activeSourceId,
                                category,
                                target: "channels",
                                type: "exclude",
                                match: "exact",
                                value: item.name,
                                caseSensitive: false,
                              })
                            }
                          >
                            ✗
                          </Button>
                        </div>
                      ))}
                      {quickSearch.data && quickSearch.data.total > quickSearch.data.items.length && (
                        <p className="p-2 text-xs text-muted-foreground">
                          Showing {quickSearch.data.items.length} of {quickSearch.data.total} results
                        </p>
                      )}
                    </div>
                  )}
                </div>
              </TabsContent>
            </Tabs>
          </div>
        )}
      </CollapsibleCard>

      {activeSourceId && groupsBrowserOpen && (
        <GroupsBrowserDialog
          sourceId={activeSourceId}
          category={category}
          open={groupsBrowserOpen}
          onOpenChange={setGroupsBrowserOpen}
        />
      )}
      {activeSourceId && channelBrowserOpen && (
        <ChannelBrowserDialog
          sourceId={activeSourceId}
          category={category}
          open={channelBrowserOpen}
          onOpenChange={setChannelBrowserOpen}
        />
      )}
      <ConfirmDialog
        open={confirmExcludeAll !== null}
        onOpenChange={(open) => !open && setConfirmExcludeAll(null)}
        title={`Exclude all ${confirmExcludeAll === "groups" ? "groups" : "channels"}?`}
        description={`This will exclude ALL ${confirmExcludeAll ?? ""}. You can then use "Include Only" rules to whitelist specific items.`}
        confirmLabel="Exclude all"
        destructive
        onConfirm={() => {
          if (confirmExcludeAll) excludeAll(confirmExcludeAll);
          setConfirmExcludeAll(null);
        }}
      />
    </>
  );
}
