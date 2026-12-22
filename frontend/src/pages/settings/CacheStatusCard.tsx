import { useState } from "react";
import { toast } from "sonner";
import {
  AlertTriangle,
  CheckCircle2,
  Clapperboard,
  Database,
  Loader2,
  Monitor,
  RefreshCw,
  Trash2,
  Tv,
  XCircle,
} from "lucide-react";

import { useClearCache, useSubscriptionInfos, useCacheStatusPanel } from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import type { CacheStatusResponse, RefreshProgress, RefreshSourceResult, SourceUserInfo } from "@/api/types";
import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Progress } from "@/components/ui/progress";
import { cn } from "@/lib/utils";
import { describeExpiry, formatRelativeTime } from "@/lib/format";

const STATUS_META: Record<string, { label: string; className: string }> = {
  running: { label: "Refreshing", className: "bg-sky-500/15 text-sky-400 border-sky-500/30" },
  success: { label: "Successful", className: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30" },
  partial: { label: "Warnings", className: "bg-amber-500/15 text-amber-400 border-amber-500/30" },
  failed: { label: "Failed", className: "bg-red-500/15 text-red-400 border-red-500/30" },
  cancelled: { label: "Cancelled", className: "bg-muted text-muted-foreground border-border" },
  pending: { label: "Pending", className: "bg-muted text-muted-foreground border-border" },
  idle: { label: "Idle", className: "bg-muted text-muted-foreground border-border" },
};

const COUNT_LABELS: Record<string, string> = {
  live_categories: "Live cats",
  vod_categories: "VOD cats",
  series_categories: "Series cats",
  live_streams: "Live",
  vod_streams: "VOD",
  series: "Series",
};

function statusMeta(status: string | undefined): { label: string; className: string } {
  return STATUS_META[status ?? "idle"] ?? STATUS_META.idle;
}

function StatusPill({ status }: { status: string | undefined }) {
  const meta = statusMeta(status);
  return (
    <span
      className={cn(
        "inline-flex items-center rounded-full border px-2 py-0.5 text-xs font-medium",
        meta.className,
      )}
    >
      {meta.label}
    </span>
  );
}

function formatDurationMs(value: number | null | undefined): string {
  if (value === null || value === undefined) return "";
  if (value >= 1000) return `${(value / 1000).toFixed(value >= 10000 ? 0 : 1)}s`;
  return `${value}ms`;
}

/** Expiry badge shown next to a source name in the refresh details. */
function ExpiryBadge({ userInfo }: { userInfo: SourceUserInfo | undefined }) {
  if (!userInfo) return null;
  const info = describeExpiry(userInfo.exp_date);
  if (!info) return null;
  if (info.kind === "unlimited") {
    return (
      <span className="ml-2 text-xs text-emerald-400" title="No expiration">
        unlimited
      </span>
    );
  }
  const color = info.expired ? "text-red-400" : info.urgent ? "text-amber-400" : "text-emerald-400";
  return (
    <span className={cn("ml-2 text-xs", color)} title={`Expires ${info.expiresAt?.toLocaleString()}`}>
      {info.remaining}
    </span>
  );
}

function buildSummaryText(progress: RefreshProgress): string {
  const summary = progress.summary ?? {};
  const totalSources = summary.total_sources ?? progress.total_sources ?? 0;
  const parts: string[] = [];
  const contentParts: string[] = [];
  const lead =
    {
      running: "Refresh is running.",
      success: "Refresh completed successfully.",
      partial: "Refresh completed with warnings.",
      failed: "Refresh failed.",
      cancelled: "Refresh was cancelled.",
    }[progress.status ?? ""] ?? "";

  if (progress.in_progress) {
    if (progress.phase === "categories") {
      parts.push("Updating configured browse categories");
    } else {
      const totalSteps = summary.total_steps ?? totalSources * 6;
      parts.push(`${summary.processed_steps ?? 0}/${totalSteps || 0} steps finished`);
    }
    if (totalSources && progress.phase !== "categories") {
      parts.push(`source ${Math.min(progress.current_source ?? 0, totalSources)} of ${totalSources}`);
    }
  } else if (totalSources) {
    parts.push(`${summary.successful_sources ?? 0} successful`);
    if (summary.partial_sources) parts.push(`${summary.partial_sources} with warnings`);
    if (summary.failed_sources) parts.push(`${summary.failed_sources} failed`);
  }

  if (summary.live_streams) contentParts.push(`${summary.live_streams} live`);
  if (summary.vod_streams) contentParts.push(`${summary.vod_streams} vod`);
  if (summary.series) contentParts.push(`${summary.series} series`);
  if (summary.preserved_steps) {
    contentParts.push(`${summary.preserved_steps} stale step${summary.preserved_steps === 1 ? "" : "s"} kept`);
  }

  return [lead, parts.join(" • "), contentParts.join(" • ")].filter(Boolean).join(" ");
}

function SourceResultDetails({
  source,
  userInfo,
}: {
  source: RefreshSourceResult;
  userInfo: SourceUserInfo | undefined;
}) {
  const meta = statusMeta(source.status);
  const counts = Object.entries(source.counts ?? {}).filter(([, value]) => Number(value) > 0);
  const errors = source.errors ?? [];
  const steps = source.steps ?? [];
  const openByDefault = ["running", "failed", "partial"].includes(source.status ?? "");
  const metaParts: string[] = [];
  if (source.last_refresh) metaParts.push(`Last source refresh ${formatRelativeTime(source.last_refresh)}`);
  if (errors.length) metaParts.push(`${errors.length} issue${errors.length === 1 ? "" : "s"}`);

  return (
    <details open={openByDefault} className="rounded-lg border border-border bg-muted/30 px-3 py-2">
      <summary className="cursor-pointer select-none">
        <div className="flex items-center justify-between gap-2">
          <div className="min-w-0">
            <div className="truncate text-sm font-medium">
              {source.source_name ?? source.source_id ?? "Unknown source"}
              <ExpiryBadge userInfo={userInfo} />
            </div>
            <div className="text-xs text-muted-foreground">
              {metaParts.join(" • ") || "Awaiting refresh"}
            </div>
          </div>
          <span
            className={cn(
              "shrink-0 rounded-full border px-2 py-0.5 text-xs font-medium",
              meta.className,
            )}
          >
            {meta.label}
          </span>
        </div>
        {counts.length > 0 && (
          <div className="mt-1.5 flex flex-wrap gap-1.5">
            {counts.map(([key, value]) => (
              <Badge key={key} variant="secondary" className="text-xs">
                {COUNT_LABELS[key] ?? key}: {Number(value)}
              </Badge>
            ))}
          </div>
        )}
      </summary>
      <div className="mt-2 space-y-2 border-t border-border/60 pt-2">
        {errors.length > 0 && (
          <div className="space-y-1.5">
            {errors.map((error, index) => {
              const reason = error.status_code
                ? `HTTP ${error.status_code}`
                : error.message || error.type || "Unknown error";
              return (
                <div key={index} className="rounded border border-red-500/30 bg-red-500/10 px-2 py-1.5 text-xs">
                  <span className="font-medium">
                    {error.label ?? error.key ?? "Step"}: {reason}
                  </span>
                  <div className="text-muted-foreground">
                    {error.preserved_existing
                      ? "Previous cached data kept for this step."
                      : "No cached fallback was available for this step."}
                  </div>
                </div>
              );
            })}
          </div>
        )}
        <div className="space-y-1">
          {steps.map((step, index) => {
            const stepMeta = statusMeta(step.status);
            const bits: string[] = [];
            if (step.status === "success" || step.status === "failed") {
              bits.push(`${Number(step.count ?? 0)} item${Number(step.count ?? 0) === 1 ? "" : "s"}`);
            }
            const duration = formatDurationMs(step.duration_ms);
            if (duration) bits.push(duration);
            if (step.preserved_existing) bits.push("kept previous data");
            const stepReason = step.error
              ? step.error.status_code
                ? `HTTP ${step.error.status_code}`
                : step.error.message || step.error.type || "Unknown error"
              : "";
            return (
              <div key={index} className="flex items-center justify-between gap-2 rounded px-2 py-1 text-xs">
                <span className="truncate">{step.label ?? step.key ?? "Step"}</span>
                <span className="flex shrink-0 items-center gap-2">
                  {stepReason && <span className="text-red-400">{stepReason}</span>}
                  <span className="text-muted-foreground">{bits.join(" • ") || stepMeta.label}</span>
                </span>
              </div>
            );
          })}
        </div>
      </div>
    </details>
  );
}

function StatChip({ icon, value, label }: { icon: React.ReactNode; value: string; label: string }) {
  return (
    <div className="flex items-center gap-2 rounded-lg border border-border bg-muted/30 px-3 py-1.5" title={label}>
      <span className="text-muted-foreground">{icon}</span>
      <span className="text-lg leading-none font-bold text-primary tabular-nums">{value}</span>
      <span className="text-xs text-muted-foreground">{label}</span>
    </div>
  );
}

interface OverallStatus {
  icon: React.ReactNode;
  label: string;
  title: string;
  className: string;
}

/** Condensed cache-state pill: refreshing → last outcome → freshness. */
function overallStatus({
  active,
  triggered,
  outcome,
  cacheValid,
}: {
  active: boolean;
  triggered: boolean;
  outcome: string;
  cacheValid: boolean;
}): OverallStatus {
  if (active) {
    return {
      icon: <Loader2 className="size-3.5 animate-spin" aria-hidden />,
      label: "Refreshing",
      title: "Refresh in progress…",
      className: STATUS_META.running.className,
    };
  }
  if (triggered) {
    return {
      icon: <Loader2 className="size-3.5 animate-spin" aria-hidden />,
      label: "Starting…",
      title: "Waiting for refresh to start…",
      className: STATUS_META.running.className,
    };
  }
  if (outcome === "partial") {
    return {
      icon: <AlertTriangle className="size-3.5" aria-hidden />,
      label: "Warnings",
      title: "Last refresh completed with warnings",
      className: STATUS_META.partial.className,
    };
  }
  if (outcome === "failed") {
    return {
      icon: <XCircle className="size-3.5" aria-hidden />,
      label: "Failed",
      title: "Last refresh failed",
      className: STATUS_META.failed.className,
    };
  }
  if (cacheValid) {
    return {
      icon: <CheckCircle2 className="size-3.5" aria-hidden />,
      label: "Fresh",
      title: "Cache is fresh",
      className: STATUS_META.success.className,
    };
  }
  return {
    icon: <AlertTriangle className="size-3.5" aria-hidden />,
    label: "Stale",
    title: "Cache is stale — auto-refresh pending",
    className: STATUS_META.idle.className,
  };
}

export function CacheStatusCard() {
  const panel = useCacheStatusPanel();
  const { query, triggered, requestRefresh, refreshError, cancelRefresh, cancelError } = panel;
  const clearCache = useClearCache();
  const [confirmingClear, setConfirmingClear] = useState(false);
  const [confirmingCancel, setConfirmingCancel] = useState(false);
  const sources = useSources();
  const subscriptions = useSubscriptionInfos(sources.data?.sources ?? []);

  const data: CacheStatusResponse | undefined = query.data;
  const progress: RefreshProgress = data?.refresh_progress ?? {};
  const active = Boolean(data?.refresh_in_progress || progress.in_progress);
  const outcome = data?.last_refresh_outcome ?? progress.status ?? "idle";
  const sourceResults = progress.source_results ?? [];

  const shouldShowFeedback = Boolean(
    progress.in_progress || progress.last_error || sourceResults.length || progress.finished_at,
  );
  const feedbackStatus = progress.in_progress ? "running" : progress.status ?? "idle";

  const status = overallStatus({
    active,
    triggered,
    outcome,
    cacheValid: Boolean(data?.cache_valid),
  });

  const percent = Math.min(progress.percent ?? 0, 100);
  const progressContext =
    progress.phase === "categories"
      ? "Updating configured browse categories"
      : progress.phase === "waiting"
        ? "Waiting for downloads to finish"
        : `Source ${progress.current_source ?? 0} of ${progress.total_sources ?? 0}`;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Database className="size-5 text-primary" aria-hidden />
          Cache Status
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-3">
        <div className="flex flex-wrap items-center gap-2">
          <StatChip
            icon={<Tv className="size-4" aria-hidden />}
            value={String(data?.counts.live_streams ?? 0)}
            label="Live Streams"
          />
          <StatChip
            icon={<Clapperboard className="size-4" aria-hidden />}
            value={String(data?.counts.vod_streams ?? 0)}
            label="Movies"
          />
          <StatChip
            icon={<Monitor className="size-4" aria-hidden />}
            value={String(data?.counts.series ?? 0)}
            label="Series"
          />
          <span
            className={cn(
              "inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 text-xs font-medium",
              status.className,
            )}
            title={status.title}
          >
            {status.icon}
            {status.label}
          </span>
          <div className="ml-auto flex flex-wrap items-center gap-2">
            <Button size="sm" variant="secondary" disabled={active || triggered} onClick={requestRefresh}>
              <RefreshCw className="size-4" aria-hidden />
              {active ? "Refreshing..." : "Refresh Now"}
            </Button>
            {(active || triggered) && (
              <Button size="sm" variant="destructive" onClick={() => setConfirmingCancel(true)}>
                Cancel
              </Button>
            )}
            <Button
              size="sm"
              variant="destructive"
              disabled={clearCache.isPending}
              onClick={() => setConfirmingClear(true)}
            >
              <Trash2 className="size-4" aria-hidden />
              Clear Cache
            </Button>
          </div>
        </div>
        <p className="text-xs text-muted-foreground">
          Last refresh: <span className="text-foreground">{formatRelativeTime(data?.last_refresh)}</span>
          {" · "}TTL: <span className="text-foreground">{data?.ttl_seconds ?? 3600}s</span>
        </p>

        {(active || triggered) && (
          <div className="space-y-1.5 rounded-lg border border-border bg-muted/30 p-3">
            <div className="flex items-center justify-between text-sm">
              <span className="text-primary">
                {progress.in_progress ? progress.current_step || "Processing..." : "Starting..."}
              </span>
              <span className="text-emerald-400">{percent}%</span>
            </div>
            <Progress value={percent} className="h-2" aria-label="Cache refresh progress" />
            <div className="text-xs text-muted-foreground">{progressContext}</div>
          </div>
        )}

        {(refreshError || cancelError) && (
          <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-sm text-red-400">
            {refreshError ?? cancelError}
          </div>
        )}

        {shouldShowFeedback && (
          <div className="space-y-2 rounded-lg border border-border bg-muted/20 p-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <span className="text-sm font-medium">
                  {progress.in_progress ? "Refresh in progress" : "Last refresh"}
                </span>
                <StatusPill status={feedbackStatus} />
              </div>
              <span className="text-xs text-muted-foreground">
                {progress.in_progress
                  ? `Started ${formatRelativeTime(progress.started_at)}`
                  : progress.finished_at
                    ? `Finished ${formatRelativeTime(progress.finished_at)}`
                    : ""}
              </span>
            </div>
            <p className="text-sm text-muted-foreground">{buildSummaryText(progress)}</p>
            {progress.last_error &&
              (progress.status === "failed" || progress.status === "partial" || progress.in_progress) && (
                <p className="text-sm text-red-400">{progress.last_error}</p>
              )}
            {sourceResults.length > 0 && (
              <div className="space-y-1.5">
                {sourceResults.map((source, index) => (
                  <SourceResultDetails
                    key={source.source_id ?? index}
                    source={source}
                    userInfo={subscriptions.data?.[source.source_id ?? ""]?.user_info as SourceUserInfo | undefined}
                  />
                ))}
              </div>
            )}
          </div>
        )}

      </CardContent>

      <ConfirmDialog
        open={confirmingCancel}
        onOpenChange={setConfirmingCancel}
        title="Cancel the current refresh?"
        description="Use this if the refresh appears stuck."
        confirmLabel="Cancel refresh"
        destructive
        onConfirm={cancelRefresh}
      />
      <ConfirmDialog
        open={confirmingClear}
        onOpenChange={setConfirmingClear}
        title="Clear all cached data?"
        description="This will remove all cached streams and categories. A refresh will be needed to fetch data again."
        confirmLabel="Clear cache"
        destructive
        onConfirm={() =>
          clearCache.mutate(undefined, {
            onSuccess: () => {
              toast.success("Cache cleared successfully");
              setConfirmingClear(false);
            },
            onError: (error) => {
              toast.error(error instanceof Error ? error.message : "Failed to clear cache");
              setConfirmingClear(false);
            },
          })
        }
      />
    </Card>
  );
}