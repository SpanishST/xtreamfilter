import { Download, Pause } from "lucide-react";

import type { CartStatus } from "@/api/types";
import { Progress } from "@/components/ui/progress";
import { episodeLabel, formatBytes, formatDuration, formatSpeed } from "@/lib/format";

/** "Currently downloading" progress card, shown while the queue is running. */
export function CurrentDownload({ status }: { status: CartStatus | undefined }) {
  const current = status?.current;
  if (!status?.is_running || !current) return null;

  let name = current.name || "";
  if (current.series_name) {
    name = `${current.series_name} ${episodeLabel(current.season ?? 1, current.episode_num ?? 0)}`;
    if (current.name) name += ` — ${current.name}`;
  }

  const etaSpeed = current.eta_speed || current.speed;
  let eta = "";
  if (etaSpeed > 0 && current.total_bytes > 0) {
    const remaining = current.total_bytes - current.bytes_downloaded;
    eta = `ETA ${formatDuration(Math.max(0, remaining / etaSpeed))}`;
  } else if (current.total_bytes > 0) {
    eta = "ETA --:--";
  }

  return (
    <section className="space-y-2.5 rounded-lg border border-primary/25 bg-card/60 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="flex items-center gap-2 text-sm font-semibold">
          <Download className="size-4 text-primary" aria-hidden />
          Currently Downloading
        </h2>
        <span className="min-w-0 truncate text-sm text-muted-foreground">{name}</span>
      </div>

      <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground">
        <span>{formatSpeed(current.speed)}</span>
        <span>
          {formatBytes(current.bytes_downloaded)}
          {current.total_bytes ? ` / ${formatBytes(current.total_bytes)}` : ""}
        </span>
        <span>{current.progress}%</span>
        {eta && <span className="text-primary">{eta}</span>}
      </div>

      <Progress value={current.progress} className="h-2" aria-label={`Download progress: ${current.progress}%`} />

      {current.paused && (
        <p className="flex items-center gap-2 text-sm text-amber-300">
          <Pause className="size-4 animate-pulse" aria-hidden />
          Paused — simulating player buffering ({Math.ceil(current.pause_remaining || 0)}s remaining)
        </p>
      )}
      {status.queue_paused && (
        <p className="text-sm text-amber-300">⏸ Queue paused — resume when you are ready</p>
      )}
    </section>
  );
}