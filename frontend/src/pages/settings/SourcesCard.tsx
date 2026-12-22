import { useState } from "react";
import { toast } from "sonner";
import { Plus, Server } from "lucide-react";

import { useAddSource } from "@/api/hooks/settings";
import { useDeleteSource, useSources } from "@/api/hooks/sources";
import type { Source } from "@/api/types";
import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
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
import { cn } from "@/lib/utils";
import { SourceEditDialog } from "./SourceEditDialog";
import { SubscriptionInfoDialog } from "./SubscriptionInfoDialog";

function AddSourceDialog({
  open,
  onOpenChange,
  onAdded,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onAdded: (sourceId: string) => void;
}) {
  const addSource = useAddSource();
  const [name, setName] = useState("New Source");

  const submit = () => {
    const trimmed = name.trim();
    if (!trimmed) return;
    addSource.mutate(trimmed, {
      onSuccess: (data) => {
        toast.success("Source added — configure it now");
        onOpenChange(false);
        setName("New Source");
        // Legacy opens the edit dialog for the freshly created source.
        if (data.source?.id) onAdded(data.source.id);
      },
      onError: (error) => {
        toast.error(error instanceof Error ? error.message : "Failed to add source");
      },
    });
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>Add New Source</DialogTitle>
          <DialogDescription>Give the source a name, then configure its credentials.</DialogDescription>
        </DialogHeader>
        <div className="space-y-1.5">
          <Label htmlFor="new-source-name">Source Name</Label>
          <Input
            id="new-source-name"
            value={name}
            onChange={(e) => setName(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") submit();
            }}
          />
        </div>
        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button disabled={addSource.isPending || !name.trim()} onClick={submit}>
            Add Source
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

export function SourcesCard() {
  const sources = useSources();
  const deleteSource = useDeleteSource();
  const [adding, setAdding] = useState(false);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [infoId, setInfoId] = useState<string | null>(null);
  const [deleting, setDeleting] = useState<Source | null>(null);

  const list = sources.data?.sources ?? [];
  const editingSource = list.find((source) => source.id === editingId) ?? null;
  const infoSource = list.find((source) => source.id === infoId) ?? null;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Server className="size-5 text-primary" aria-hidden />
          Sources
        </CardTitle>
        <p className="text-sm text-muted-foreground">
          Configure multiple Xtream sources. Each source can have its own filters and optional group prefix.
        </p>
      </CardHeader>
      <CardContent className="space-y-2.5">
        {sources.isLoading && <p className="text-sm text-muted-foreground">Loading sources…</p>}
        {!sources.isLoading && list.length === 0 && (
          <div className="rounded-lg border border-dashed border-border p-6 text-center text-sm text-muted-foreground">
            No sources configured. Add a source to get started.
          </div>
        )}
        {list.map((source) => (
          <Card size="sm" key={source.id} className={cn(!source.enabled && "opacity-60")}>
            <CardHeader>
              <div className="flex items-center justify-between gap-2">
                <div className="flex min-w-0 flex-wrap items-center gap-2">
                  <CardTitle className="flex min-w-0 items-center gap-1.5 text-primary">
                    <span aria-hidden className="shrink-0">
                      {source.enabled ? "✅" : "⏸️"}
                    </span>
                    <span className="truncate">{source.name || "Unnamed"}</span>
                  </CardTitle>
                  {source.prefix && <Badge variant="secondary">Prefix: {source.prefix}</Badge>}
                  {source.route && (
                    <Badge className="bg-emerald-900/60 text-emerald-300">Route: /{source.route}/</Badge>
                  )}
                </div>
                <div className="flex shrink-0 gap-1.5">
                  <Button size="sm" variant="secondary" title="Subscription details" onClick={() => setInfoId(source.id)}>
                    📊 Info
                  </Button>
                  <Button size="sm" variant="secondary" title="Edit source" onClick={() => setEditingId(source.id)}>
                    ✏️ Edit
                  </Button>
                  <Button size="sm" variant="destructive" title="Delete source" onClick={() => setDeleting(source)}>
                    🗑️
                  </Button>
                </div>
              </div>
            </CardHeader>
            <CardContent className="truncate text-sm text-muted-foreground">
              {source.host || "No host configured"}
            </CardContent>
          </Card>
        ))}
        <Button variant="default" className="mt-1" onClick={() => setAdding(true)}>
          <Plus className="size-4" aria-hidden />
          Add New Source
        </Button>
      </CardContent>

      <AddSourceDialog open={adding} onOpenChange={setAdding} onAdded={setEditingId} />
      {editingSource && (
        <SourceEditDialog source={editingSource} open onOpenChange={(open) => !open && setEditingId(null)} />
      )}
      {infoSource && (
        <SubscriptionInfoDialog
          sourceId={infoSource.id}
          sourceName={infoSource.name || infoSource.id}
          open
          onOpenChange={(open) => !open && setInfoId(null)}
        />
      )}
      <ConfirmDialog
        open={deleting !== null}
        onOpenChange={(open) => !open && setDeleting(null)}
        title={`Delete "${deleting?.name ?? ""}"?`}
        description="This removes the source and its cached data. This cannot be undone."
        confirmLabel="Delete source"
        destructive
        onConfirm={() => {
          if (!deleting) return;
          deleteSource.mutate(deleting.id, {
            onSuccess: () => {
              toast.success("Source deleted");
              setDeleting(null);
            },
            onError: (error) => {
              toast.error(error instanceof Error ? error.message : "Failed to delete source");
              setDeleting(null);
            },
          });
        }}
      />
    </Card>
  );
}
