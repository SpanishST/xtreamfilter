import { useState } from "react";
import { FolderOpen } from "lucide-react";
import { Link } from "react-router-dom";
import { toast } from "sonner";

import {
  useDownloadDestinations,
  useDownloadPath,
  useDownloadSchedule,
  useDownloadTempPath,
  useDownloadThrottle,
  useNotificationSettings,
  usePlayerProfiles,
  useSaveDownloadDestinations,
  useSaveDownloadPath,
  useSaveDownloadSchedule,
  useSaveDownloadTempPath,
  useSaveDownloadThrottle,
  useSaveNotificationSettings,
  useTestPath,
} from "@/api/hooks/options";
import type { NotificationSettings, ThrottleSettings } from "@/api/types";
import { PageHeader } from "@/components/common/PageHeader";
import { Row, SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Loading, Problem } from "@/components/common/states";
import { FolderPanel } from "@/components/panels/FolderPanel";
import { Button } from "@/components/ui/button";
import { Input, NativeSelect } from "@/components/ui/input";
import { phrase, rich, t } from "@/i18n";
import { serverText } from "@/i18n/server";
import { errorText } from "@/lib/format";
import { useNote } from "@/lib/useNote";
import { cn } from "@/lib/utils";

import { ScheduleSection } from "./ScheduleSection";

/** Path field with a write test. Only "Save" or Enter changes the folder in use. */
function PathRow({
  title,
  sub,
  saveLabel,
  value,
  onSave,
}: {
  title: string;
  sub: string;
  saveLabel: string;
  value: string;
  onSave: (path: string) => Promise<void>;
}) {
  const [draft, setDraft] = useState(value);
  const [shown, setShown] = useState(value);
  const [saving, setSaving] = useState(false);
  const test = useTestPath();
  if (shown !== value) {
    // Saved, here or elsewhere. The result of the test stays on screen.
    setShown(value);
    setDraft(value);
  }
  const path = draft.trim();
  const changed = path !== value;
  const save = async () => {
    if (!path || !changed) return setDraft(value);
    setSaving(true);
    await onSave(path);
    setSaving(false);
  };
  let result = changed ? t("Not saved yet") : sub;
  if (test.isPending) result = t("Trying to write a file");
  else if (test.isError) result = errorText(test.error, t("This folder cannot be used."));
  else if (test.data) result = `${serverText(test.data.message ?? "Writable")}${changed ? `. ${t("Not saved yet")}` : ""}`;
  return (
    <Row
      title={title}
      sub={
        <span
          role="status"
          className={cn("break-words", test.isError && "text-destructive", test.isSuccess && "text-success")}
        >
          {result}
        </span>
      }
    >
      <span className="flex min-w-0 flex-[1_1_300px] gap-2 md:max-w-[380px]">
        <Input
          aria-label={title}
          value={draft}
          onChange={(event) => {
            setDraft(event.target.value);
            test.reset();
          }}
          onKeyDown={(event) => {
            if (event.key === "Enter") void save();
            else if (event.key === "Escape") setDraft(value);
          }}
        />
        <Button variant="outline" disabled={test.isPending || !path} onClick={() => test.mutate(path)}>
          {t("Test")}
        </Button>
        {changed && path && (
          <Button aria-label={saveLabel} disabled={saving} onClick={() => void save()}>
            {t("Save")}
          </Button>
        )}
      </span>
    </Row>
  );
}

function NumberRow({
  title,
  sub,
  unit,
  value,
  onSave,
}: {
  title: string;
  sub?: string;
  unit: string;
  value: number;
  onSave: (value: number) => void;
}) {
  const [draft, setDraft] = useState(String(value));
  const commit = () => {
    const next = Math.max(0, Number.parseInt(draft, 10) || 0);
    setDraft(String(next));
    if (next !== value) onSave(next);
  };
  return (
    <Row title={title} sub={sub}>
      <label className="flex items-center gap-2.5 text-muted-foreground">
        <Input
          type="number"
          min={0}
          className="w-24"
          aria-label={t("{setting}, in {unit}", { setting: title, unit })}
          value={draft}
          onChange={(event) => setDraft(event.target.value)}
          onBlur={commit}
          onKeyDown={(event) => event.key === "Enter" && commit()}
        />
        <span className="min-w-[72px]">{unit}</span>
      </label>
    </Row>
  );
}

export default function DownloadSettingsPage() {
  const path = useDownloadPath();
  const temp = useDownloadTempPath();
  const destinations = useDownloadDestinations();
  const schedule = useDownloadSchedule();
  const throttle = useDownloadThrottle();
  const profiles = usePlayerProfiles();
  const notifications = useNotificationSettings();
  const savePath = useSaveDownloadPath();
  const saveTemp = useSaveDownloadTempPath();
  const saveDestinations = useSaveDownloadDestinations();
  const saveSchedule = useSaveDownloadSchedule();
  const saveThrottle = useSaveDownloadThrottle();
  const saveNotifications = useSaveNotificationSettings();
  const [picking, setPicking] = useState<"movie" | "series" | null>(null);
  const [note, say] = useNote();

  /** Report each save on its own: two can be under way at once. */
  const report = (saving: Promise<unknown>) =>
    saving.then(
      () => say(t("Saved")),
      (error: unknown) => void toast.error(errorText(error, t("The setting could not be saved."))),
    );

  const queries = [path, temp, destinations, schedule, throttle, notifications];
  const broken = queries.find((query) => query.isError);
  const header = (
    <PageHeader
      back={{ to: "/settings", label: t("Settings") }}
      title={t("Download settings")}
      sub={t("Where files go, when they download, and how fast.")}
    >
      <span role="status" className="text-success">
        {note}
      </span>
    </PageHeader>
  );
  if (broken) {
    return (
      <>
        {header}
        <Problem error={broken.error} onRetry={() => queries.forEach((query) => void query.refetch())} />
      </>
    );
  }
  if (!path.data || !temp.data || !destinations.data || !schedule.data || !throttle.data || !notifications.data) {
    return (
      <>
        {header}
        <Loading />
      </>
    );
  }

  const folders = destinations.data;
  const limits = throttle.data;
  const messages = notifications.data;
  // Only what changes is sent: two quick changes must not undo each other.
  const setLimit = (patch: Partial<ThrottleSettings>) => void report(saveThrottle.mutateAsync(patch));
  const setMessage = (patch: Partial<Omit<NotificationSettings, "telegram_configured">>) =>
    void report(saveNotifications.mutateAsync(patch));

  return (
    <>
      {header}
      <SettingsColumns>
        <SettingsSection title={t("Folders")} sub={t("Files download to the temporary folder first, then move into place.")}>
          <PathRow
            title={t("Download folder")}
            sub={t("Everything is saved under this folder")}
            saveLabel={t("Save download folder")}
            value={path.data.download_path}
            onSave={(value) => report(savePath.mutateAsync(value))}
          />
          <PathRow
            title={t("Temporary folder")}
            sub={t("Unfinished files stay here")}
            saveLabel={t("Save temporary folder")}
            value={temp.data.download_temp_path}
            onSave={(value) => report(saveTemp.mutateAsync(value))}
          />
          {(["movie", "series"] as const).map((kind) => (
            <Row
              key={kind}
              title={kind === "movie" ? t("Movies go to") : t("Series go to")}
              sub={folders[kind] || t("Straight into the download folder")}
            >
              <Button
                variant="outline"
                aria-label={kind === "movie" ? t("Change where movies go") : t("Change where series go")}
                onClick={() => setPicking(kind)}
              >
                <FolderOpen aria-hidden />
                {t("Change")}
              </Button>
            </Row>
          ))}
        </SettingsSection>

        <ScheduleSection schedule={schedule.data} onSave={(patch) => void report(saveSchedule.mutateAsync(patch))} />

        <SettingsSection
          title={t("Staying unnoticed")}
          sub={t("Makes downloads look like someone watching, so a source is less likely to block you.")}
        >
          <Row
            title={t("Present yourself as")}
            sub={
              <span className="break-words">
                {profiles.data?.[limits.player_profile]
                  ? t("Sent as {name}", { name: profiles.data[limits.player_profile].user_agent })
                  : t("The player your source sees")}
              </span>
            }
          >
            <NativeSelect
              aria-label={t("Present yourself as")}
              className="min-w-[230px]"
              value={limits.player_profile}
              onChange={(event) => setLimit({ player_profile: event.target.value })}
            >
              {Object.entries(profiles.data ?? { [limits.player_profile]: { name: limits.player_profile } }).map(
                ([key, profile]) => (
                  <option key={key} value={key}>
                    {profile.name}
                  </option>
                ),
              )}
            </NativeSelect>
          </Row>
          <NumberRow
            title={t("Speed limit")}
            sub={t("0 means no limit")}
            unit={`${t("KB")}/s`}
            value={limits.bandwidth_limit}
            onSave={(value) => setLimit({ bandwidth_limit: value })}
          />
          <NumberRow
            title={t("Pause every")}
            sub={t("Like a player filling its buffer. 0 turns it off.")}
            unit={t("seconds")}
            value={limits.pause_interval}
            onSave={(value) => setLimit({ pause_interval: value })}
          />
          <NumberRow
            title={t("Pause for")}
            unit={t("seconds")}
            value={limits.pause_duration}
            onSave={(value) => setLimit({ pause_duration: value })}
          />
          <NumberRow
            title={t("Reconnect every")}
            sub={t("Avoids slowdowns on long transfers. 0 turns it off.")}
            unit={t("seconds")}
            value={limits.burst_reconnect}
            onSave={(value) => setLimit({ burst_reconnect: value })}
          />
        </SettingsSection>

        <SettingsSection
          title={t("Telegram messages")}
          sub={rich(
            messages.telegram_configured
              ? phrase("Sent by the bot you set up in {page}.")
              : phrase("Nothing is sent until alerts are on in {page}."),
            {
              page: (
                <Link to="/settings/integrations?tab=telegram" className="text-foreground underline underline-offset-2">
                  {t("Integrations")}
                </Link>
              ),
            },
          )}
        >
          <SwitchRow
            title={t("After each file")}
            checked={messages.notify_file}
            onChange={(notify_file) => setMessage({ notify_file })}
          />
          <SwitchRow
            title={t("When the queue is finished")}
            sub={t("With a summary of what was downloaded")}
            checked={messages.notify_queue}
            onChange={(notify_queue) => setMessage({ notify_queue })}
          />
          <SwitchRow
            title={t("Then clear finished files from the cart")}
            sub={t("Works without Telegram too")}
            checked={messages.clear_on_queue_complete}
            onChange={(clear_on_queue_complete) => setMessage({ clear_on_queue_complete })}
          />
        </SettingsSection>
      </SettingsColumns>

      {picking && (
        <FolderPanel
          title={picking === "movie" ? t("Where movies go") : t("Where series go")}
          initialPath={folders[picking]}
          busy={saveDestinations.isPending}
          onClose={() => setPicking(null)}
          onSelect={(value) =>
            saveDestinations.mutate(
              picking === "movie" ? { movie_destination: value } : { series_destination: value },
              {
                onSuccess: () => {
                  say(t("Saved"));
                  setPicking(null);
                },
                onError: (error) => toast.error(errorText(error, t("The setting could not be saved."))),
              },
            )
          }
        />
      )}
    </>
  );
}
