import { useState } from "react";
import { toast } from "sonner";
import { Pause, Play, RotateCw, Square, Trash2, X } from "lucide-react";

import {
  useCancelDownload,
  useClearCart,
  usePauseQueue,
  useResumeQueue,
  useRetryAllFailed,
  useStartDownloads,
} from "@/api/hooks/cart";
import type { CartStatus } from "@/api/types";
import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { Button } from "@/components/ui/button";

function Stat({ value, label, className }: { value: number; label: string; className?: string }) {
  return (
    <div className="flex flex-col items-center px-3">
      <span className={`text-xl font-bold ${className ?? ""}`}>{value}</span>
      <span className="text-xs text-muted-foreground">{label}</span>
    </div>
  );
}

/** Stats summary plus the queue-level action buttons. */
export function CartSummary({ status }: { status: CartStatus | undefined }) {
  const start = useStartDownloads();
  const cancel = useCancelDownload();
  const pause = usePauseQueue();
  const resume = useResumeQueue();
  const retryAll = useRetryAllFailed();
  const clear = useClearCart();
  const [confirmClear, setConfirmClear] = useState<"finished" | "all" | null>(null);

  if (!status) return null;

  const isRunning = status.is_running;
  const queuePaused = status.queue_paused;
  const hasWork = status.queued > 0 || status.downloading > 0;

  const onStart = async () => {
    try {
      const result = await start.mutateAsync();
      toast.success(result.message);
    } catch {
      toast.error("Failed to start downloads");
    }
  };

  const onCancel = async () => {
    try {
      const result = await cancel.mutateAsync();
      toast.info(result.message ?? "Cancelled");
    } catch {
      toast.error("Error cancelling");
    }
  };

  const onTogglePause = async () => {
    try {
      if (queuePaused) {
        const result = await resume.mutateAsync();
        toast.info(result.message ?? "Download queue resumed");
      } else {
        const result = await pause.mutateAsync();
        toast.info(result.message ?? "Download queue paused");
      }
    } catch {
      toast.error("Error updating download queue");
    }
  };

  const onRetryAll = async () => {
    try {
      const result = await retryAll.mutateAsync();
      toast.success(`Re-queued ${result.retried} items`);
    } catch {
      toast.error("Failed to retry items");
    }
  };

  const onClear = async () => {
    if (!confirmClear) return;
    try {
      await clear.mutateAsync(confirmClear);
      toast.info("Cart cleared");
    } catch {
      toast.error("Error clearing cart");
    }
  };

  return (
    <div className="flex flex-wrap items-center justify-between gap-4 rounded-lg border bg-card/40 px-4 py-3">
      <div className="flex flex-wrap items-center divide-x divide-border">
        <Stat value={status.total} label="Total" />
        <Stat value={status.queued} label="Queued" />
        <Stat value={status.downloading} label="Downloading" className="text-primary" />
        <Stat value={status.completed} label="Completed" className="text-emerald-300" />
        <Stat value={status.failed} label="Failed" className="text-destructive" />
      </div>

      <div className="flex flex-wrap items-center gap-2">
        {!(isRunning || queuePaused) && (
          <Button size="sm" onClick={onStart} disabled={status.queued === 0 || start.isPending}>
            <Play aria-hidden />
            Start Downloads
          </Button>
        )}
        {(hasWork || queuePaused) && (
          <Button
            size="sm"
            variant={queuePaused ? "default" : "secondary"}
            onClick={onTogglePause}
            disabled={pause.isPending || resume.isPending}
          >
            {queuePaused ? <Play aria-hidden /> : <Pause aria-hidden />}
            {queuePaused ? "Resume Queue" : "Pause Queue"}
          </Button>
        )}
        {isRunning && (
          <Button size="sm" variant="destructive" onClick={onCancel} disabled={cancel.isPending}>
            <Square aria-hidden />
            Cancel
          </Button>
        )}
        {status.failed > 0 && (
          <Button size="sm" variant="secondary" onClick={onRetryAll} disabled={retryAll.isPending}>
            <RotateCw aria-hidden />
            Retry Failed
          </Button>
        )}
        <Button size="sm" variant="secondary" onClick={() => setConfirmClear("finished")}>
          <X aria-hidden />
          Clear Finished
        </Button>
        <Button size="sm" variant="destructive" onClick={() => setConfirmClear("all")}>
          <Trash2 aria-hidden />
          Clear All
        </Button>
      </div>

      <ConfirmDialog
        open={confirmClear !== null}
        onOpenChange={(open) => {
          if (!open) setConfirmClear(null);
        }}
        title="Clear cart?"
        description={
          confirmClear === "all"
            ? "Remove all items except actively downloading ones from the cart?"
            : "Remove finished items from the cart?"
        }
        confirmLabel="Clear"
        destructive
        onConfirm={() => void onClear()}
      />
    </div>
  );
}