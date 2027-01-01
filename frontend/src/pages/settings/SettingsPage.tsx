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
  useTmdbConfig,
  useWebhooks,
} from "@/api/hooks/settings";
import type { ContentType } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { PageHeader } from "@/components/common/PageHeader";
import { Row, SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { phrase, t, tn, type PlainText } from "@/i18n";
import { serverText } from "@/i18n/server";
import { CONTENT_TYPES } from "@/lib/contentTypes";
import { errorText, formatBytes, formatPercent } from "@/lib/format";
import { openDays } from "@/lib/schedule";

import { AccountSection } from "./AccountSection";

const REFRESH_INTERVALS = [300, 600, 900, 1800, 3600, 7200, 14400, 21600, 43200, 86400];

function intervalLabel(seconds: number): string {
  if (seconds < 3600) return tn(Math.round(seconds / 60), "Every {n} minute", "Every {n} minutes");
  if (seconds === 3600) return t("Every hour");
  return tn(Math.round((seconds / 3600) * 10) / 10, "Every {n} hour", "Every {n} hours");
}

const COUNT_KEYS = { live: "live_streams", vod: "vod_streams", series: "series" } as const;

const PHASES: Record<string, PlainText> = {
  preflight: phrase("Checking the database"),
  cleanup: phrase("Removing old data"),
  vacuum: phrase("Compacting the database"),
  fts_rebuild: phrase("Rebuilding search"),
  optimize: phrase("Updating statistics"),
};

const failed = (fallback: string) => (error: unknown) => toast.error(errorText(error, fallback));

function MaintenanceRow() {
  const { data } = useMaintenanceStatus();
  const run = useRunMaintenance();
  const cancel = useCancelMaintenance();
  const running = data?.status === "running" || data?.status === "stop_requested";
  const size = data?.database_size_current || data?.database_size_after || data?.database_size_before || 0;

  let sub = t("Removes old data and rebuilds search. Needs free space of about twice the database size.");
  if (data?.status === "stop_requested") sub = t("Stopping once the current step is done.");
  else if (running) {
    const phase = t(PHASES[data?.phase ?? ""] ?? phrase("Working||busy"));
    const percent = data?.indeterminate ? "" : `, ${formatPercent(Math.round(data?.percent ?? 0))}`;
    sub = `${phase}${percent}. ${t("This can take a while.")}`;
  } else if (data?.status === "failed") sub = `${t("The last run failed.")} ${serverText(data.last_error ?? "")}`;
  else if (data?.status === "succeeded" && data.finished_at) {
    sub = t("Last run went from {before} to {after}.", {
      before: formatBytes(data.database_size_before),
      after: formatBytes(data.database_size_after),
    });
  }

  return (
    <Row
      title={t("Optimise the database")}
      sub={
        <>
          {size > 0 && `${t("Now {size}.", { size: formatBytes(size) })} `}
          <span role="status">{sub}</span>
        </>
      }
    >
      {running ? (
        <Button
          variant="outline"
          disabled={cancel.isPending || data?.status === "stop_requested"}
          onClick={() => cancel.mutate(undefined, { onError: failed(t("The optimisation could not be stopped.")) })}
        >
          {t("Stop")}
        </Button>
      ) : (
        <Button
          variant="outline"
          disabled={run.isPending}
          onClick={() => run.mutate(undefined, { onError: failed(t("The optimisation could not start.")) })}
        >
          {t("Optimise")}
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
  const tmdb = useTmdbConfig();
  const webhooks = useWebhooks();
  const clearCache = useClearCache();

  const seconds = interval.data?.refresh_interval ?? 3600;
  const intervals = REFRESH_INTERVALS.includes(seconds)
    ? REFRESH_INTERVALS
    : [...REFRESH_INTERVALS, seconds].sort((a, b) => a - b);
  const total = titles ? titles.live_streams + titles.vod_streams + titles.series : 0;

  const toggleType = (type: ContentType, on: boolean) => {
    saveSetup.mutate({ content_types: { [type]: on } }, { onError: failed(t("The setting could not be saved.")) });
  };

  const endpoints = webhooks.data?.endpoints ?? [];
  const receiving = endpoints.filter((endpoint) => endpoint.enabled !== false).length;
  let events = t("Sends events to your own HTTP endpoints");
  if (receiving > 0) events = tn(receiving, "Sends events to {n} address", "Sends events to {n} addresses");
  else if (endpoints.length > 0) events = tn(endpoints.length, "Off. {n} address saved", "Off. {n} addresses saved");
  const integrations = [
    {
      tab: "telegram",
      title: "Telegram",
      sub: t("Alerts, search and downloads from a chat"),
      on: Boolean(telegram.data?.enabled || telegram.data?.interactive_enabled),
    },
    {
      tab: "jellyfin",
      title: "Jellyfin",
      sub: t("Scans your library after each download"),
      on: Boolean(jellyfin.data?.enabled),
    },
    {
      tab: "tmdb",
      title: "TMDB",
      sub: t("Plots and casts in your language"),
      on: Boolean(tmdb.data?.enabled),
      saved: Boolean(tmdb.data?.api_key_masked),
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
  const folder = path.data?.download_path;
  let saving: string | undefined;
  if (folder && !schedule.data) saving = t("Saves to {folder}", { folder });
  else if (folder && !schedule.data?.enabled) saving = t("Saves to {folder}, as soon as they are added", { folder });
  else if (folder && days === 0) saving = t("Saves to {folder}, on a schedule that never opens", { folder });
  else if (folder) {
    saving = tn(days, "Saves to {folder}, on a schedule {n} day a week", "Saves to {folder}, on a schedule {n} days a week", {
      folder,
    });
  }

  return (
    <>
      <PageHeader title={t("Settings")} sub={t("Switches and lists save as soon as you change them.")} />

      <SettingsColumns>
        <SettingsSection title={t("Catalogue")} sub={t("How often titles are fetched, and which ones your players receive.")}>
          <Row title={t("Automatic refresh")} sub={t("Checks every source for new titles")}>
            <NativeSelect
              aria-label={t("Automatic refresh")}
              className="min-w-[190px]"
              value={seconds}
              disabled={!interval.data || setInterval.isPending}
              onChange={(event) =>
                setInterval.mutate(Number(event.target.value), { onError: failed(t("The setting could not be saved.")) })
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
                  ? t("Not sent to your players")
                  : CONTENT_TYPES[type].count(titles?.[COUNT_KEYS[type]] ?? 0)
              }
              checked={setup.data?.content_types[type] ?? true}
              disabled={!setup.data || saveSetup.isPending}
              onChange={(on) => toggleType(type, on)}
            />
          ))}
        </SettingsSection>

        <SettingsSection title={t("Streaming")} sub={t("How video reaches your players.")}>
          <SwitchRow
            title={t("Send streams through this server")}
            sub={t("Players never contact the source directly")}
            checked={proxy.data?.proxy_enabled !== false}
            disabled={!proxy.data || setProxy.isPending}
            onChange={(on) => setProxy.mutate(on, { onError: failed(t("The setting could not be saved.")) })}
          />
        </SettingsSection>

        <SettingsSection title={t("Downloads")} sub={t("Where files go, and when they are fetched.")}>
          <Row
            title={t("Folders, schedule and speed")}
            sub={saving}
          >
            <Button variant="outline" asChild>
              <Link to="/settings/downloads">{t("Open")}</Link>
            </Button>
          </Row>
        </SettingsSection>

        <SettingsSection title={t("Integrations")} sub={t("Connect other tools to downloads and alerts.")}>
          {integrations.map(({ saved = false, ...item }) => (
            <Row key={item.tab} title={item.title} sub={item.on ? `${t("On.")} ${item.sub}` : item.sub}>
              <Button variant="outline" asChild>
                <Link
                  to={`/settings/integrations?tab=${item.tab}`}
                  aria-label={
                    item.on || saved
                      ? t("Change {name}", { name: item.title })
                      : t("Set up {name}", { name: item.title })
                  }
                >
                  {item.on || saved ? t("Change") : t("Set up")}
                </Link>
              </Button>
            </Row>
          ))}
        </SettingsSection>

        <AccountSection />

        <SettingsSection title={t("Maintenance")} sub={t("Both actions can slow the app down while they run.")}>
          <MaintenanceRow />
          <Row title={t("Clear the cache")} sub={t("Empties the catalogue until the next refresh finishes")}>
            <ConfirmInline
              label={t("Clear cache")}
              confirmLabel={tn(total, "Clear {n} title", "Clear {n} titles")}
              busy={clearCache.isPending}
              onConfirm={() =>
                clearCache.mutate(undefined, {
                  onSuccess: () => toast.success(t("Cache cleared. Refresh from the overview to fill it again.")),
                  onError: failed(t("The cache could not be cleared.")),
                })
              }
            />
          </Row>
        </SettingsSection>
      </SettingsColumns>
    </>
  );
}
