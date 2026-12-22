import { useState } from "react";
import { toast } from "sonner";
import { Database, Sparkles, Square } from "lucide-react";

import { useCancelMaintenance, useMaintenanceStatus, useRunMaintenance } from "@/api/hooks/settings";
import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Progress } from "@/components/ui/progress";
import { formatBytes } from "@/lib/format";

const PHASE_LABELS: Record<string, string> = {
  idle: "Ready",
  preflight: "Checking database",
  cleanup: "Removing obsolete source data",
  vacuum: "Compacting SQLite database",
  fts_rebuild: "Rebuilding search index",
  optimize: "Optimizing database statistics",
  complete: "Optimization complete",
  cancelled: "Optimization stopped",
  interrupted: "Optimization interrupted",
};

const STATUS_LABELS: Record<string, string> = {
  idle: "Ready",
  running: "Running",
  stop_requested: "Stopping safely",
  succeeded: "Successful",
  failed: "Failed",
  cancelled: "Cancelled",
  interrupted: "Interrupted",
};

export function DatabaseMaintenanceCard() {
  const status = useMaintenanceStatus();
  const runMaintenance = useRunMaintenance();
  const cancelMaintenance = useCancelMaintenance();
  const [confirmRun, setConfirmRun] = useState(false);
  const [confirmCancel, setConfirmCancel] = useState(false);

  const data = status.data;
  const state = data?.status ?? "idle";
  const active = state === "running" || state === "stop_requested";
  const percent = Math.max(0, Math.min(100, Number(data?.percent ?? 0)));
  const indeterminate = Boolean(data?.indeterminate);

  const startRun = () => {
    runMaintenance.mutate(undefined, {
      onSuccess: (result) => {
        const record = result as { status?: string; message?: string };
        if (record.status === "busy" || record.status === "already_running") {
          toast.error(record.message || "Database maintenance is already running");
          return;
        }
        toast.success("Database maintenance started");
      },
      onError: (error) => {
        toast.error(error instanceof Error ? error.message : "Failed to start database maintenance");
      },
    });
  };

  const currentSize = formatBytes(
    data?.database_size_current || data?.database_size_after || data?.database_size_before,
  );
  const beforeSize = formatBytes(data?.database_size_before);
  const afterSize = formatBytes(data?.database_size_after);
  const sizeChange =
    data?.database_size_after && data?.database_size_before
      ? `Database size: ${beforeSize} -> ${afterSize}`
      : `Database size: ${currentSize}`;
  const showDetails = Boolean(
    data?.finished_at || state === "failed" || state === "cancelled" || state === "interrupted",
  );
  const detailParts = [
    sizeChange,
    `Streams removed: ${Number(data?.rows_removed ?? 0).toLocaleString()}`,
    `Categories removed: ${Number(data?.categories_removed ?? 0).toLocaleString()}`,
    `FTS documents before: ${Number(data?.fts_documents_before ?? 0).toLocaleString()}`,
    `FTS orphans after: ${Number(data?.fts_orphans_after ?? 0).toLocaleString()}`,
  ];

  const detailText = active
    ? state === "stop_requested"
      ? "A safe stop was requested. The current SQLite phase will finish before stopping."
      : indeterminate
        ? "This phase may take a while on a large database."
        : "Database maintenance is running."
    : STATUS_LABELS[state] ?? "Ready";

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Sparkles className="size-5 text-primary" aria-hidden />
          Database Cleanup / Optimization
        </CardTitle>
        <p className="text-sm text-muted-foreground">
          Removes obsolete source data, rebuilds the search index, and compacts the SQLite database. This may
          temporarily pause database writes.
        </p>
      </CardHeader>
      <CardContent className="space-y-3">
        {active && (
          <div className="space-y-1.5 rounded-lg border border-border bg-muted/30 p-3">
            <div className="flex items-center justify-between text-sm">
              <span className="text-primary">{PHASE_LABELS[data?.phase ?? ""] ?? "Processing database"}</span>
              <span className="text-emerald-400">{indeterminate ? "Working..." : `${percent}%`}</span>
            </div>
            <Progress
              value={indeterminate ? 100 : percent}
              className={indeterminate ? "h-2 animate-pulse" : "h-2"}
              aria-label="Database maintenance progress"
            />
            <p className="text-xs text-muted-foreground">{detailText}</p>
          </div>
        )}

        {data?.last_error && (
          <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-sm text-red-400">
            {data.last_error}
          </div>
        )}

        {showDetails && (
          <p className="rounded-lg border border-border bg-muted/20 px-3 py-2 text-xs text-muted-foreground">
            {detailParts.join(" • ")}
          </p>
        )}

        <p className="text-xs text-muted-foreground">
          A full optimization can require temporary free space roughly twice the database size.
        </p>

        <div className="flex flex-wrap items-center gap-3">
          <span className="flex items-center gap-1.5 text-sm text-muted-foreground">
            <Database className="size-4" aria-hidden />
            Database: <span className="text-foreground">{currentSize}</span>
          </span>
          <Button size="sm" variant="secondary" disabled={active || runMaintenance.isPending} onClick={() => setConfirmRun(true)}>
            🧹 {active ? "Optimizing..." : "Optimize Database"}
          </Button>
          {state === "running" && (
            <Button size="sm" variant="destructive" onClick={() => setConfirmCancel(true)}>
              <Square className="size-3.5" aria-hidden /> Stop After Current Phase
            </Button>
          )}
        </div>
      </CardContent>

      <ConfirmDialog
        open={confirmRun}
        onOpenChange={setConfirmRun}
        title="Run database cleanup and optimization?"
        description={`The current database is ${currentSize}. This may take several minutes and temporarily block database writes.`}
        confirmLabel="Optimize Database"
        onConfirm={() => {
          startRun();
          setConfirmRun(false);
        }}
      />
      <ConfirmDialog
        open={confirmCancel}
        onOpenChange={setConfirmCancel}
        title="Stop database maintenance?"
        description="Maintenance stops after the current safe phase."
        confirmLabel="Stop"
        destructive
        onConfirm={() => {
          cancelMaintenance.mutate(undefined, {
            onError: (error) => {
              toast.error(error instanceof Error ? error.message : "Failed to stop database maintenance");
            },
          });
          setConfirmCancel(false);
        }}
      />
    </Card>
  );
}
