import { useState } from "react";
import { toast } from "sonner";
import { Copy, Link2, RefreshCw } from "lucide-react";

import {
  useProxyStatus,
  useRefreshInterval,
  useSetProxy,
  useSetRefreshInterval,
} from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import { CollapsibleCard } from "@/components/common/CollapsibleCard";
import { Button } from "@/components/ui/button";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";

const REFRESH_INTERVALS = [300, 600, 900, 1800, 3600, 7200, 14400, 21600, 43200, 86400];

function intervalLabel(seconds: number): string {
  if (seconds < 3600) return `${seconds / 60} minutes`;
  if (seconds < 86400) return `${seconds / 3600} hour${seconds === 3600 ? "" : "s"}`;
  return `${seconds / 86400} hours`;
}

function CopyButton({ value, label }: { value: string; label: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <Button
      size="icon"
      variant="secondary"
      className="size-8 shrink-0"
      title={`Copy ${label}`}
      aria-label={`Copy ${label}`}
      onClick={() => {
        void navigator.clipboard.writeText(value).then(() => {
          setCopied(true);
          toast.success(`${label} copied`);
          setTimeout(() => setCopied(false), 2000);
        });
      }}
    >
      <Copy className="size-3.5" aria-hidden />
      <span className="sr-only">{copied ? "Copied" : "Copy"}</span>
    </Button>
  );
}

function UrlRow({ label, url }: { label: string; url: string }) {
  return (
    <div className="flex items-center gap-2">
      {label && <span className="w-24 shrink-0 text-xs text-muted-foreground">{label}</span>}
      <code className="flex-1 overflow-x-auto whitespace-nowrap rounded-md bg-black/30 px-3 py-2 text-xs">
        {url}
      </code>
      <CopyButton value={url} label={label || "URL"} />
    </div>
  );
}

interface ConnectionUrlsCardProps {
  onOpenTelegram: () => void;
  onOpenJellyfin: () => void;
  onOpenWebhooks: () => void;
}

export function ConnectionUrlsCard({ onOpenTelegram, onOpenJellyfin, onOpenWebhooks }: ConnectionUrlsCardProps) {
  const baseUrl = window.location.origin;
  const sources = useSources();
  const proxy = useProxyStatus();
  const setProxy = useSetProxy();
  const refreshInterval = useRefreshInterval();
  const setRefreshInterval = useSetRefreshInterval();

  const mergedApiUrl = `${baseUrl}/merged/player_api.php?username=USER&password=PASS`;
  const mergedM3uUrl = `${baseUrl}/playlist.m3u`;
  const mergedEpgUrl = `${baseUrl}/merged/xmltv.php`;
  const sourcesWithRoutes = (sources.data?.sources ?? []).filter((source) => source.route);
  const proxyEnabled = proxy.data?.proxy_enabled !== false;
  const intervalValue = String(refreshInterval.data?.refresh_interval || 3600);

  return (
    <CollapsibleCard
      icon={<Link2 className="size-5 text-primary" aria-hidden />}
      title="Connection URLs"
      description="Use these URLs to connect your IPTV app. The merged endpoint combines all sources with unique IDs."
    >
      <div className="space-y-4">
        <div className="space-y-2 rounded-lg border border-primary/30 bg-primary/10 p-3">
          <div className="flex items-center gap-2">
            <span className="rounded bg-primary px-2 py-0.5 text-xs font-bold text-primary-foreground">
              RECOMMENDED
            </span>
            <strong className="text-primary">Merged API (All Sources)</strong>
          </div>
          <p className="text-xs text-muted-foreground">
            Combines all sources into one unified playlist with no ID conflicts.
          </p>
          <UrlRow url={mergedApiUrl} label="API" />
          <UrlRow url={mergedM3uUrl} label="M3U Playlist" />
          <UrlRow url={mergedEpgUrl} label="EPG/XMLTV" />
        </div>

        <div className="space-y-2 rounded-lg border border-border bg-muted/20 p-3">
          <strong className="text-sm">Per-Source Routes</strong>
          <p className="text-xs text-muted-foreground">Access individual sources directly (uses original IDs).</p>
          {sourcesWithRoutes.length === 0 ? (
            <p className="text-xs italic text-muted-foreground/70">
              Configure a route for each source to see URLs here.
            </p>
          ) : (
            sourcesWithRoutes.map((source) => (
              <UrlRow
                key={source.id}
                url={`${baseUrl}/${source.route}/player_api.php`}
                label={source.name || source.route || source.id}
              />
            ))
          )}
        </div>

        <div className="flex flex-wrap items-center gap-3 rounded-lg bg-muted/20 px-3 py-2.5">
          <span className="text-sm text-muted-foreground">Stream Proxying:</span>
          <div className="flex items-center gap-2">
            <Switch
              id="proxy-enabled"
              checked={proxyEnabled}
              disabled={proxy.isPending || setProxy.isPending}
              onCheckedChange={(checked) => setProxy.mutate(checked)}
            />
            <span className={proxyEnabled ? "text-sm text-emerald-400" : "text-sm text-red-400"}>
              {proxyEnabled ? "Enabled" : "Disabled"}
            </span>
          </div>
          <span className="text-xs text-muted-foreground/70">
            (When enabled, all streams pass through this server)
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3 rounded-lg bg-muted/20 px-3 py-2.5">
          <span className="text-sm text-muted-foreground">📱 Telegram:</span>
          <Button size="sm" variant="secondary" onClick={onOpenTelegram}>
            Configure
          </Button>
          <span className="text-xs text-muted-foreground/70">
            (Notifications and interactive bot — shared token)
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3 rounded-lg bg-muted/20 px-3 py-2.5">
          <span className="text-sm text-muted-foreground">🎞️ Jellyfin Refresh:</span>
          <Button size="sm" variant="secondary" onClick={onOpenJellyfin}>
            Configure
          </Button>
          <span className="text-xs text-muted-foreground/70">
            (Trigger a Jellyfin library scan after successful downloads)
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3 rounded-lg bg-muted/20 px-3 py-2.5">
          <span className="text-sm text-muted-foreground">🔗 Webhooks:</span>
          <Button size="sm" variant="secondary" onClick={onOpenWebhooks}>
            Configure
          </Button>
          <span className="text-xs text-muted-foreground/70">
            (Send app events to one or more HTTP endpoints)
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3 rounded-lg bg-muted/20 px-3 py-2.5">
          <span className="flex items-center gap-1.5 text-sm text-muted-foreground">
            <RefreshCw className="size-4" aria-hidden />
            Auto-Refresh Interval:
          </span>
          <Select
            value={intervalValue}
            disabled={refreshInterval.isLoading || setRefreshInterval.isPending}
            onValueChange={(value) => setRefreshInterval.mutate(Number(value))}
          >
            <SelectTrigger className="w-40" aria-label="Auto-refresh interval">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {REFRESH_INTERVALS.map((seconds) => (
                <SelectItem key={seconds} value={String(seconds)}>
                  {intervalLabel(seconds)}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <span className="text-xs text-muted-foreground/70">
            (How often the cache is automatically refreshed)
          </span>
        </div>
      </div>
    </CollapsibleCard>
  );
}