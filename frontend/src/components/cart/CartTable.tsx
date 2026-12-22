import { useMemo, useState, type DragEvent } from "react";
import { toast } from "sonner";
import {
  Film,
  FolderInput,
  GripVertical,
  MoveUpRight,
  RotateCcw,
  Tv,
  X,
} from "lucide-react";

import {
  useMoveCartItem,
  useRemoveCartItem,
  useReorderCart,
  useRetryCartItem,
  useUpdateItemDestination,
} from "@/api/hooks/cart";
import type { CartItem } from "@/api/types";
import { Button } from "@/components/ui/button";
import { Progress } from "@/components/ui/progress";
import { formatBytes, episodeLabel } from "@/lib/format";
import { cn } from "@/lib/utils";
import { CoverImage } from "@/components/common/CoverImage";
import { FolderPickerDialog } from "./FolderPickerDialog";

const STATUS_CLASS: Record<string, string> = {
  queued: "bg-muted text-muted-foreground",
  downloading: "bg-primary/15 text-primary",
  completed: "bg-emerald-500/15 text-emerald-300",
  failed: "bg-destructive/15 text-destructive",
  cancelled: "bg-amber-500/15 text-amber-300",
  move_failed: "bg-orange-500/15 text-orange-300",
};

interface CartTableProps {
  items: CartItem[];
  sourceNames: Record<string, string>;
  destinationDefaults: { movie: string; series: string };
}

/** Move `id` before/after `targetId` inside the queued-id list. */
function reorderIds(
  list: string[],
  id: string,
  targetId: string,
  insertBefore: boolean,
): string[] {
  const next = list.filter((itemId) => itemId !== id);
  const targetIndex = next.indexOf(targetId);
  if (targetIndex === -1) return next;
  next.splice(insertBefore ? targetIndex : targetIndex + 1, 0, id);
  return next;
}

export function CartTable({ items, sourceNames, destinationDefaults }: CartTableProps) {
  const [dragId, setDragId] = useState<string | null>(null);
  const [queuedOrder, setQueuedOrder] = useState<string[] | null>(null);
  const [destinationFor, setDestinationFor] = useState<CartItem | null>(null);

  const removeItem = useRemoveCartItem();
  const retryItem = useRetryCartItem();
  const moveItem = useMoveCartItem();
  const updateDestination = useUpdateItemDestination();
  const reorder = useReorderCart();

  const originalQueuedOrder = useMemo(
    () =>
      items
        .filter((item) => item.status === "queued")
        .map((item) => item.id),
    [items],
  );
  const effectiveOrder = queuedOrder ?? originalQueuedOrder;

  // Render queued rows in the (possibly dragged) order, in the slots queued
  // rows originally occupied; non-queued rows keep their position.
  const displayed = useMemo(() => {
    if (!queuedOrder) return items;
    const byId = new Map(items.map((item) => [item.id, item]));
    let queueIndex = 0;
    return items.map((item) =>
      item.status === "queued" ? byId.get(effectiveOrder[queueIndex++] ?? item.id)! : item,
    );
  }, [items, queuedOrder, effectiveOrder]);

  const onDragStart = (item: CartItem) => {
    if (item.status !== "queued") return;
    setDragId(item.id);
    setQueuedOrder([...originalQueuedOrder]);
  };

  const onDragOver = (event: DragEvent, item: CartItem) => {
    if (!dragId || dragId === item.id || item.status !== "queued") return;
    event.preventDefault();
    const rect = event.currentTarget.getBoundingClientRect();
    const insertBefore = event.clientY < rect.top + rect.height / 2;
    setQueuedOrder((previous) => reorderIds(previous ?? originalQueuedOrder, dragId, item.id, insertBefore));
  };

  const finishDrag = () => {
    const finalOrder = queuedOrder;
    setDragId(null);
    setQueuedOrder(null);
    if (!finalOrder) return;
    if (finalOrder.join("|") === originalQueuedOrder.join("|")) return;
    reorder.mutate(finalOrder, {
      onSuccess: () => toast.success("Download order updated"),
      onError: () => toast.error("Could not reorder downloads"),
    });
  };

  const retry = async (item: CartItem) => {
    try {
      const result = await retryItem.mutateAsync(item.id);
      toast.success(result.message ?? "Item re-queued");
    } catch {
      toast.error("Failed to retry item");
    }
  };

  const move = async (item: CartItem) => {
    try {
      const result = await moveItem.mutateAsync(item.id);
      toast.success(result.message ?? "File moved successfully");
    } catch {
      toast.error("Move failed");
    }
  };

  const remove = async (item: CartItem) => {
    try {
      await removeItem.mutateAsync(item.id);
    } catch {
      toast.error("Error removing item");
    }
  };

  return (
    <div className="overflow-x-auto rounded-lg border">
      <table className="w-full text-sm">
        <thead>
          <tr className="border-b bg-muted/40 text-left text-xs tracking-wide text-muted-foreground uppercase">
            <th className="w-[40%] px-3 py-2 font-medium">Item</th>
            <th className="px-3 py-2 font-medium">Type</th>
            <th className="px-3 py-2 font-medium">Destination</th>
            <th className="px-3 py-2 font-medium">Status</th>
            <th className="px-3 py-2 font-medium">Progress</th>
            <th className="w-36 px-3 py-2" />
          </tr>
        </thead>
        <tbody>
          {displayed.map((item) => {
            const isQueued = item.status === "queued";
            const isSeries = item.content_type === "series";
            const title = isSeries && item.series_name ? item.series_name : item.name;
            const sourceName = item.source_id ? sourceNames[item.source_id] : undefined;
            const destination =
              item.destination || (isSeries ? destinationDefaults.series : destinationDefaults.movie) || "";
            const canEditDestination = ["queued", "failed", "cancelled", "move_failed"].includes(
              item.status,
            );
            const canRetry = ["failed", "cancelled", "move_failed"].includes(item.status);
            const canMove = item.status === "move_failed" && Boolean(item.temp_path);
            const canRemove = item.status !== "downloading";

            return (
              <tr
                key={item.id}
                draggable={isQueued}
                onDragStart={() => onDragStart(item)}
                onDragOver={(event) => onDragOver(event, item)}
                onDragEnd={finishDrag}
                onDrop={(event) => event.preventDefault()}
                className={cn(
                  "border-b border-border/60 transition-colors last:border-b-0",
                  isQueued && "cursor-default",
                  dragId === item.id && "opacity-50",
                  dragId && isQueued && "hover:bg-muted/40",
                )}
              >
                <td className="px-3 py-2.5">
                  <div className="flex items-center gap-2.5">
                    <span
                      className={cn(
                        "shrink-0 text-muted-foreground",
                        isQueued ? "cursor-grab text-primary/70" : "opacity-25",
                      )}
                      title={isQueued ? "Drag to reorder" : undefined}
                      aria-hidden
                    >
                      <GripVertical className="size-4" />
                    </span>
                    <div className="h-12 w-9 shrink-0 overflow-hidden rounded">
                      <CoverImage
                        src={item.icon}
                        alt=""
                        icon={isSeries ? Tv : Film}
                      />
                    </div>
                    <div className="min-w-0">
                      <div className="truncate font-medium">{title}</div>
                      {isSeries && (
                        <div className="truncate text-xs text-muted-foreground">
                          {episodeLabel(item.season ?? 1, item.episode_num ?? 0)}
                          {item.episode_title ? ` — ${item.episode_title}` : ""}
                        </div>
                      )}
                      {item.group && (
                        <div className="truncate text-xs text-muted-foreground">{item.group}</div>
                      )}
                      {sourceName && (
                        <div className="truncate text-xs text-primary/80">📡 {sourceName}</div>
                      )}
                    </div>
                  </div>
                </td>
                <td className="px-3 py-2.5">
                  <span
                    className={cn(
                      "rounded px-2 py-0.5 text-xs font-medium",
                      isSeries
                        ? "bg-violet-500/15 text-violet-300"
                        : "bg-sky-500/15 text-sky-300",
                    )}
                  >
                    {isSeries ? "Series" : "Film"}
                  </span>
                </td>
                <td className="max-w-40 break-words px-3 py-2.5 text-xs text-muted-foreground">
                  {destination || "Library root"}
                </td>
                <td className="px-3 py-2.5">
                  <span
                    className={cn(
                      "rounded px-2 py-0.5 text-xs font-medium",
                      STATUS_CLASS[item.status] ?? STATUS_CLASS.queued,
                    )}
                  >
                    {item.status}
                  </span>
                  {item.error && (
                    <div className="mt-1 max-w-52 truncate text-xs text-destructive" title={item.error}>
                      {item.error}
                    </div>
                  )}
                </td>
                <td className="px-3 py-2.5">
                  {item.status === "downloading" ? (
                    <div className="flex items-center gap-2">
                      <Progress value={item.progress || 0} className="h-1.5 w-24" />
                      <span className="text-xs text-muted-foreground">{item.progress || 0}%</span>
                    </div>
                  ) : item.status === "completed" && item.file_size ? (
                    <span className="text-xs text-muted-foreground">{formatBytes(item.file_size)}</span>
                  ) : (
                    <span className="text-xs text-muted-foreground">—</span>
                  )}
                </td>
                <td className="px-3 py-2.5">
                  <div className="flex items-center justify-end gap-1">
                    {canEditDestination && (
                      <Button
                        size="icon"
                        variant="ghost"
                        className="size-7 text-primary"
                        title="Choose destination"
                        onClick={() => setDestinationFor(item)}
                      >
                        <FolderInput className="size-4" aria-hidden />
                      </Button>
                    )}
                    {canMove && (
                      <Button
                        size="icon"
                        variant="ghost"
                        className="size-7 text-primary"
                        title="Move to destination"
                        onClick={() => void move(item)}
                      >
                        <MoveUpRight className="size-4" aria-hidden />
                      </Button>
                    )}
                    {canRetry && (
                      <Button
                        size="icon"
                        variant="ghost"
                        className="size-7 text-amber-400"
                        title="Retry"
                        onClick={() => void retry(item)}
                      >
                        <RotateCcw className="size-4" aria-hidden />
                      </Button>
                    )}
                    {canRemove && (
                      <Button
                        size="icon"
                        variant="ghost"
                        className="size-7 text-muted-foreground hover:text-destructive"
                        title="Remove"
                        onClick={() => void remove(item)}
                      >
                        <X className="size-4" aria-hidden />
                      </Button>
                    )}
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>

      {destinationFor !== null && (
        <FolderPickerDialog
          open
          onOpenChange={(open) => {
            if (!open) setDestinationFor(null);
          }}
          initialPath={
            destinationFor.destination ||
            (destinationFor.content_type === "series"
              ? destinationDefaults.series
              : destinationDefaults.movie) ||
            ""
          }
          title="Choose Download Folder"
          onSelect={async (path) => {
            try {
              await updateDestination.mutateAsync({ id: destinationFor.id, destination: path });
              toast.success("Item destination updated");
            } catch {
              toast.error("Could not update destination");
            }
          }}
        />
      )}
    </div>
  );
}