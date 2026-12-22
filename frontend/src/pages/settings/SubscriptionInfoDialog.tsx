import { useQuery } from "@tanstack/react-query";
import { Loader2 } from "lucide-react";

import { apiGet } from "@/api/client";
import type { SourceInfoResponse } from "@/api/types";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { cn } from "@/lib/utils";
import { describeExpiry, parseUnixTimestamp } from "@/lib/format";

function Row({ label, value, color }: { label: string; value: React.ReactNode; color?: string }) {
  return (
    <div className="flex justify-between gap-3 border-b border-border/40 py-2 text-sm">
      <span className="text-muted-foreground">{label}</span>
      <span className={cn("text-right break-words", color)} style={color ? { color } : undefined}>
        {value}
      </span>
    </div>
  );
}

interface SubscriptionInfoDialogProps {
  sourceId: string;
  sourceName: string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/** Subscription details for one source — fetched on demand, refetchable. */
export function SubscriptionInfoDialog({ sourceId, sourceName, open, onOpenChange }: SubscriptionInfoDialogProps) {
  const info = useQuery({
    queryKey: ["subscription-info", sourceId],
    queryFn: () => apiGet<SourceInfoResponse>(`/api/sources/${sourceId}/info`),
    enabled: open,
    retry: false,
  });

  const data = info.data;
  const failed = info.isError || (data && data.status === "error");
  const ui = (data?.user_info ?? {}) as Record<string, unknown>;
  const srv = (data?.server_info ?? {}) as Record<string, unknown>;

  const expiry = describeExpiry(ui.exp_date);
  let expStr = "—";
  let remainingStr = "";
  let expColor: string | undefined;
  if (expiry && expiry.kind === "limited") {
    expStr = expiry.expiresAt ? expiry.expiresAt.toLocaleString() : "—";
    remainingStr = ` (${expiry.remaining})`;
    expColor = expiry.expired ? "#ef4444" : expiry.urgent ? "#f59e0b" : "#22c55e";
  } else if (expiry && expiry.kind === "unlimited") {
    expStr = "Never (unlimited)";
    expColor = "#22c55e";
  }
  const createdDate = parseUnixTimestamp(ui.created_at);
  const status = String(ui.status || "—");
  const statusLower = status.toLowerCase();
  const statusColor =
    statusLower === "active" ? "#22c55e" : statusLower === "expired" || statusLower === "banned" || statusLower === "disabled" ? "#ef4444" : "#f59e0b";
  const trial = Boolean(ui.is_trial) && String(ui.is_trial) !== "0";
  const formats = Array.isArray(ui.allowed_output_formats) && ui.allowed_output_formats.length
    ? (ui.allowed_output_formats as string[]).join(", ")
    : "—";

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>📊 Subscription — {data?.source_name || sourceName || sourceId}</DialogTitle>
        </DialogHeader>

        {info.isPending && (
          <div className="flex items-center justify-center gap-2 py-8 text-muted-foreground">
            <Loader2 className="size-4 animate-spin" aria-hidden />
            Fetching subscription details from provider…
          </div>
        )}

        {failed && (
          <div className="space-y-4">
            <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-sm text-red-400">
              ❌ {String(data?.message ?? "Failed to fetch subscription info")}
            </div>
            <div className="flex justify-end gap-2">
              <Button variant="secondary" onClick={() => void info.refetch()}>
                🔄 Retry
              </Button>
              <Button variant="secondary" onClick={() => onOpenChange(false)}>
                Close
              </Button>
            </div>
          </div>
        )}

        {data && data.status !== "error" && (
          <div className="max-h-[70vh] space-y-4 overflow-y-auto pr-1">
            <div>
              <h4 className="mb-2 text-sm font-semibold text-primary">Account</h4>
              <Row label="Username" value={<code>{String(ui.username || "—")}</code>} />
              <Row
                label="Status"
                color={statusColor}
                value={
                  <span>
                    <strong>{status}</strong>
                    {trial && <span className="ml-1 text-amber-400">(trial)</span>}
                  </span>
                }
              />
              <Row label="Expires" color={expColor} value={`${expStr}${remainingStr}`} />
              <Row label="Created" value={createdDate ? createdDate.toLocaleString() : "—"} />
              <Row label="Connections" value={`${String(ui.active_cons ?? "?")} / ${String(ui.max_connections ?? "?")}`} />
              <Row label="Allowed formats" value={formats} />
              {ui.message ? <Row label="Message" value={String(ui.message)} /> : null}
            </div>

            <div>
              <h4 className="mb-2 text-sm font-semibold text-primary">Server</h4>
              <Row
                label="URL"
                value={
                  <code>
                    {String(srv.url || "—")}
                    {srv.port ? `:${String(srv.port)}` : ""}
                  </code>
                }
              />
              {srv.https_port ? <Row label="HTTPS port" value={String(srv.https_port)} /> : null}
              {srv.server_protocol ? <Row label="Protocol" value={String(srv.server_protocol)} /> : null}
              {srv.timezone ? <Row label="Timezone" value={String(srv.timezone)} /> : null}
              {srv.time_now ? <Row label="Server time" value={String(srv.time_now)} /> : null}
              {srv.timestamp_now ? <Row label="Timestamp" value={String(srv.timestamp_now)} /> : null}
            </div>

            <details className="mt-2">
              <summary className="cursor-pointer text-sm text-muted-foreground">Raw response</summary>
              <pre className="mt-2 max-h-60 overflow-auto rounded-md bg-black/40 p-2.5 text-xs text-muted-foreground">
                {JSON.stringify({ user_info: ui, server_info: srv }, null, 2)}
              </pre>
            </details>

            <div className="flex justify-end gap-2">
              <Button variant="secondary" onClick={() => void info.refetch()}>
                🔄 Refresh
              </Button>
              <Button variant="secondary" onClick={() => onOpenChange(false)}>
                Close
              </Button>
            </div>
          </div>
        )}
      </DialogContent>
    </Dialog>
  );
}
