import { Link } from "react-router-dom";
import { toast } from "sonner";

import { useDownloadPath, useDownloadSchedule } from "@/api/hooks/options";
import {
  useCacheStatusPanel,
  useCancelMaintenance,
  useClearCache,
  useJellyfinConfig,
  useMaintenanceStatus,
  useProxyStatus,
  useRefreshInterval,
  useRunMaintenance,
  useSaveSetup,
  useSetProxy,
  useSetRefreshInterval,
  useSetup,
  useTelegramConfig,
  useWebhooks,
} from "@/api/hooks/settings";
import type { ContentType } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { PageHeader } from "@/components/common/PageHeader";
import { Row, SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { CONTENT_TYPES } from "@/lib/contentTypes";
import { errorText, formatBytes, plural } from "@/lib/format";
import { openDays } from "@/lib/schedule";

import { AccountSection } from "./AccountSection";

const REFRESH_INTERVALS = [300, 600, 900, 1800, 3600, 7200, 14400, 21600, 43200, 86400];

function intervalLabel(seconds: number): string {
  if (seconds < 3600) return `Every ${Math.round(seconds / 60)} minutes`;
  return seconds === 3600 ? "Every hour" : `Every ${Math.round((seconds / 3600) * 10) / 10} hours`;
}

const COUNT_KEYS = { live: "live_streams", vod: "vod_streams", series: "series" } as const;

const PHASES: Record<string, string> = {
  preflight: "Checking the database",
  cleanup: "Removing old data",
  vacuum: "Compacting the database",
  fts_rebuild: "Rebuilding search",
  optimize: "Updating statistics",
};

const failed = (fallback: string) => (error: unknown) => toast.error(errorText(error, fallback));

function MaintenanceRow() {
  const { data } = useMaintenanceStatus();
  const run = useRunMaintenance();
  const cancel = useCancelMaintenance();
  const running = data?.status === "running" || data?.status === "stop_requested";
  const size = data?.database_size_current || data?.database_size_after || data?.database_size_before || 0;

  let sub = "Removes old data and rebuilds search. Needs free space of about twice the database size.";
  if (data?.status === "stop_requested") sub = "Stopping once the current step is done.";
  else if (running) {
    sub = `${PHASES[data?.phase ?? ""] ?? "Working"}${data?.indeterminate ? "." : `, ${Math.round(data?.percent ?? 0)}%.`} This can take a while.`;
  } else if (data?.status === "failed") sub = `The last run failed. ${data.last_error ?? ""}`;
  else if (data?.status === "succeeded" && data.finished_at) {
    sub = `Last run went from ${formatBytes(data.database_size_before)} to ${formatBytes(data.database_size_after)}.`;
  }

  return (
    <Row
      title="Optimise the database"
      sub={
        <>
          {size > 0 && `Now ${formatBytes(size)}. `}
          <span role="status">{sub}</span>
        </>
      }
    >
      {running ? (
        <Button
          variant="outline"
          disabled={cancel.isPending || data?.status === "stop_requested"}
          onClick={() => cancel.mutate(undefined, { onError: failed("The optimisation could not be stopped.") })}
        >
          Stop
        </Button>
      ) : (
        <Button
          variant="outline"
          disabled={run.isPending}
          onClick={() => run.mutate(undefined, { onError: failed("The optimisation could not start.") })}
        >
          Optimise
        </Button>
      )}
    </Row>
  );
}

export default function SettingsPage() {
  const cache = useCacheStatusPanel();
  const titles = cache.query.data?.titles;
  const interval = useRefreshInterval();
  const setInterval = useSetRefreshInterval();
  const setup = useSetup();
  const saveSetup = useSaveSetup();
  const proxy = useProxyStatus();
  const setProxy = useSetProxy();
  const path = useDownloadPath();
  const schedule = useDownloadSchedule();
  const telegram = useTelegramConfig();
  const jellyfin = useJellyfinConfig();
  const webhooks = useWebhooks();
  const clearCache = useClearCache();

  const seconds = interval.data?.refresh_interval ?? 3600;
  const intervals = REFRESH_INTERVALS.includes(seconds)
    ? REFRESH_INTERVALS
    : [...REFRESH_INTERVALS, seconds].sort((a, b) => a - b);
  const total = titles ? titles.live_streams + titles.vod_streams + titles.series : 0;

  const toggleType = (type: ContentType, on: boolean) => {
    saveSetup.mutate({ content_types: { [type]: on } }, { onError: failed("The setting could not be saved.") });
  };

  const endpoints = webhooks.data?.endpoints ?? [];
  const receiving = endpoints.filter((endpoint) => endpoint.enabled !== false).length;
  let events = "Sends events to your own HTTP endpoints";
  if (receiving > 0) events = `Sends events to ${plural(receiving, "address", "addresses")}`;
  else if (endpoints.length > 0) events = `Off. ${plural(endpoints.length, "address", "addresses")} saved`;
  const integrations = [
    {
      tab: "telegram",
      title: "Telegram",
      sub: "Alerts, search and downloads from a chat",
      on: Boolean(telegram.data?.enabled || telegram.data?.interactive_enabled),
    },
    {
      tab: "jellyfin",
      title: "Jellyfin",
      sub: "Scans your library after each download",
      on: Boolean(jellyfin.data?.enabled),
    },
    {
      tab: "webhooks",
      title: "Webhooks",
      sub: events,
      on: receiving > 0,
      saved: endpoints.length > 0,
    },
  ];

  const days = openDays(schedule.data);
  let when = ", as soon as they are added";
  if (schedule.data?.enabled) when = days > 0 ? `, on a schedule ${plural(days, "day")} a week` : ", on a schedule that never opens";

  return (
    <>
      <PageHeader title="Settings" sub="Switches and lists save as soon as you change them." />

      <SettingsColumns>
        <SettingsSection title="Catalogue" sub="How often titles are fetched, and which ones your players receive.">
          <Row title="Automatic refresh" sub="Checks every source for new titles">
            <NativeSelect
              aria-label="Automatic refresh"
              className="min-w-[190px]"
              value={seconds}
              disabled={!interval.data || setInterval.isPending}
              onChange={(event) =>
                setInterval.mutate(Number(event.target.value), { onError: failed("The setting could not be saved.") })
              }
            >
              {intervals.map((value) => (
                <option key={value} value={value}>
                  {intervalLabel(value)}
                </option>
              ))}
            </NativeSelect>
          </Row>
          {(["live", "vod", "series"] as const).map((type) => (
            <SwitchRow
              key={type}
              title={CONTENT_TYPES[type].label}
              sub={
                setup.data?.content_types[type] === false
                  ? "Not sent to your players"
                  : plural(titles?.[COUNT_KEYS[type]] ?? 0, CONTENT_TYPES[type].one, CONTENT_TYPES[type].many)
              }
              checked={setup.data?.content_types[type] ?? true}
              disabled={!setup.data || saveSetup.isPending}
              onChange={(on) => toggleType(type, on)}
            />
          ))}
        </SettingsSection>

        <SettingsSection title="Streaming" sub="How video reaches your players.">
          <SwitchRow
            title="Send streams through this server"
            sub="Players never contact the source directly"
            checked={proxy.data?.proxy_enabled !== false}
            disabled={!proxy.data || setProxy.isPending}
            onChange={(on) => setProxy.mutate(on, { onError: failed("The setting could not be saved.") })}
          />
        </SettingsSection>

        <SettingsSection title="Downloads" sub="Where files go, and when they are fetched.">
          <Row
            title="Folders, schedule and speed"
            sub={path.data ? `Saves to ${path.data.download_path}${schedule.data ? when : ""}` : undefined}
          >
            <Button variant="outline" asChild>
              <Link to="/settings/downloads">Open</Link>
            </Button>
          </Row>
        </SettingsSection>

        <SettingsSection title="Integrations" sub="Connect other tools to downloads and alerts.">
          {integrations.map(({ saved = false, ...item }) => (
            <Row key={item.tab} title={item.title} sub={item.on ? `On. ${item.sub}` : item.sub}>
              <Button variant="outline" asChild>
                <Link
                  to={`/settings/integrations?tab=${item.tab}`}
                  aria-label={`${item.on || saved ? "Change" : "Set up"} ${item.title}`}
                >
                  {item.on || saved ? "Change" : "Set up"}
                </Link>
              </Button>
            </Row>
          ))}
        </SettingsSection>

        <AccountSection />

        <SettingsSection title="Maintenance" sub="Both actions can slow the app down while they run.">
          <MaintenanceRow />
          <Row title="Clear the cache" sub="Empties the catalogue until the next refresh finishes">
            <ConfirmInline
              label="Clear cache"
              confirmLabel={`Clear ${plural(total, "title")}`}
              busy={clearCache.isPending}
              onConfirm={() =>
                clearCache.mutate(undefined, {
                  onSuccess: () => toast.success("Cache cleared. Refresh from the overview to fill it again."),
                  onError: failed("The cache could not be cleared."),
                })
              }
            />
          </Row>
        </SettingsSection>
      </SettingsColumns>
    </>
  );
}
