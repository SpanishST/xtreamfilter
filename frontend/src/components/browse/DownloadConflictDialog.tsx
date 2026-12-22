import { TriangleAlert } from "lucide-react";

import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";

interface DownloadConflictDialogProps {
  open: boolean;
  sourceName: string;
  maxConnections: number;
  activeDownloads: number;
  /** Resolve with `true` to play anyway, `false` to cancel playback. */
  onDecision: (proceed: boolean) => void;
}

/**
 * Warns before starting playback on a source that is already at its
 * connection limit because of active downloads.
 */
export function DownloadConflictDialog({
  open,
  sourceName,
  maxConnections,
  activeDownloads,
  onDecision,
}: DownloadConflictDialogProps) {
  return (
    <Dialog open={open} onOpenChange={(next) => !next && onDecision(false)}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2 text-amber-400">
            <TriangleAlert className="size-5" aria-hidden /> Download Conflict
          </DialogTitle>
          <DialogDescription asChild>
            <div className="space-y-2 pt-1">
              <p>
                <strong className="text-foreground">{sourceName}</strong> is limited to{" "}
                <strong className="text-amber-400">
                  {maxConnections} connection{maxConnections > 1 ? "s" : ""}
                </strong>{" "}
                and already has{" "}
                <strong className="text-amber-400">
                  {activeDownloads} active download{activeDownloads > 1 ? "s" : ""}
                </strong>
                .
              </p>
              <p>
                Starting playback will use an additional connection and may cause the current
                download to fail.
              </p>
            </div>
          </DialogDescription>
        </DialogHeader>
        <DialogFooter>
          <Button type="button" variant="secondary" onClick={() => onDecision(false)}>
            Cancel
          </Button>
          <Button
            type="button"
            className="border-amber-400/40 bg-amber-400/20 text-amber-400 hover:bg-amber-400/30 hover:text-amber-300"
            onClick={() => onDecision(true)}
          >
            Play anyway
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
