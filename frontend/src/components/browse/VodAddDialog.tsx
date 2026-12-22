import { useState } from "react";
import { toast } from "sonner";
import { Loader2 } from "lucide-react";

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

import type { CartTarget } from "./types";

interface VodAddDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  target: CartTarget;
  /** Human-readable source names keyed by source id. */
  sourceNames: Record<string, string>;
  onAdd: (payload: {
    sourceId: string;
    itemId: string;
    name: string;
    icon: string;
    group: string;
    ext: string;
  }) => Promise<void>;
}

/**
 * "Add Movie to Cart" modal: editable file name plus an optional source
 * picker when the title exists on several sources.
 *
 * Callers should render this conditionally so `target` is fresh on mount.
 */
export function VodAddDialog({ open, onOpenChange, target, sourceNames, onAdd }: VodAddDialogProps) {
  const allSources = target.allSources ?? [];
  const multipleSources = allSources.length > 1;
  const initialIndex = Math.max(
    0,
    allSources.findIndex((source) => source.source_id === target.sourceId),
  );

  const [name, setName] = useState(target.name);
  const [sourceIndex, setSourceIndex] = useState(initialIndex);
  const [submitting, setSubmitting] = useState(false);

  const submit = async () => {
    const finalName = name.trim();
    if (!finalName) {
      toast.error("Name cannot be empty");
      return;
    }
    const source = multipleSources ? allSources[sourceIndex] : undefined;
    setSubmitting(true);
    try {
      await onAdd({
        sourceId: source ? source.source_id : target.sourceId,
        itemId: source ? source.item_id : target.itemId,
        name: finalName,
        icon: source ? source.icon || "" : target.icon,
        group: source ? source.group || "" : target.group,
        ext: source ? source.container_extension || "mp4" : target.ext,
      });
      onOpenChange(false);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>Add Movie to Cart</DialogTitle>
        </DialogHeader>

        <div className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor="vod-add-name">Movie / File Name</Label>
            <Input
              id="vod-add-name"
              value={name}
              onChange={(event) => setName(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter") void submit();
              }}
            />
            <p className="text-xs text-muted-foreground">
              This name will be used for the downloaded file.
            </p>
          </div>

          {multipleSources && (
            <div className="space-y-1.5">
              <Label>Select Source</Label>
              <Select
                value={String(sourceIndex)}
                onValueChange={(value) => setSourceIndex(parseInt(value, 10))}
              >
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {allSources.map((source, index) => (
                    <SelectItem key={`${source.source_id}-${index}`} value={String(index)}>
                      {sourceNames[source.source_id] ?? source.source_name} — {source.name}
                      {source.group ? ` (${source.group})` : ""}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          )}
        </div>

        <DialogFooter>
          <Button type="button" variant="secondary" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button type="button" onClick={() => void submit()} disabled={submitting}>
            {submitting && <Loader2 className="size-4 animate-spin" aria-hidden />}
            Add to Cart
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
