import { useState, type ReactNode } from "react";
import { toast } from "sonner";
import { Beaker, Loader2, Save } from "lucide-react";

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
import { ApiError } from "@/api/client";
import type {
  CartStatus,
  DaySchedule,
  DownloadSchedule,
  ThrottleSettings,
} from "@/api/types";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { useSyncedForm } from "@/lib/useSyncedForm";
import { FolderPickerDialog } from "./FolderPickerDialog";

function errorMessage(error: unknown, fallback: string): string {
  return error instanceof ApiError ? error.message : fallback;
}

function SectionTitle({ children }: { children: ReactNode }) {
  return <h2 className="text-sm font-semibold tracking-wide uppercase text-muted-foreground">{children}</h2>;
}

// ---- Storage -----------------------------------------------------------------

function StorageSection() {
  const downloadPath = useDownloadPath();
  const tempPath = useDownloadTempPath();
  const destinations = useDownloadDestinations();

  const [pathValue, setPathValue] = useState("");
  const [tempValue, setTempValue] = useState("");
  const [movieDest, setMovieDest] = useState("");
  const [seriesDest, setSeriesDest] = useState("");
  const [pickerTarget, setPickerTarget] = useState<"movie" | "series" | null>(null);

  useSyncedForm(downloadPath.data, (value) => setPathValue(value.download_path || "/downloads"));
  useSyncedForm(tempPath.data, (value) => setTempValue(value.download_temp_path || "/downloads/.tmp"));
  useSyncedForm(destinations.data, (value) => {
    setMovieDest(value.movie || "");
    setSeriesDest(value.series || "");
  });

  const savePath = useSaveDownloadPath();
  const saveTempPath = useSaveDownloadTempPath();
  const saveDestinations = useSaveDownloadDestinations();
  const testPath = useTestPath();

  const saveAndTest = async (value: string, save: () => Promise<unknown>, label: string) => {
    const trimmed = value.trim();
    if (!trimmed) {
      toast.error("Path cannot be empty");
      return;
    }
    try {
      await save();
      toast.success(`${label} saved`);
    } catch (error) {
      toast.error(errorMessage(error, `Failed to save ${label.toLowerCase()}`));
    }
  };

  const test = async (value: string) => {
    const trimmed = value.trim();
    if (!trimmed) {
      toast.error("Path cannot be empty");
      return;
    }
    try {
      const result = await testPath.mutateAsync(trimmed);
      if (result.writable) {
        toast.success(`${trimmed} — ${result.message ?? "Writable"}`);
      } else {
        toast.error(`${trimmed} — ${result.error ?? result.message ?? "Not writable"}`);
      }
    } catch (error) {
      toast.error(errorMessage(error, "Error testing path"));
    }
  };

  const saveDestinationDefaults = async () => {
    try {
      const result = await saveDestinations.mutateAsync({
        movie_destination: movieDest,
        series_destination: seriesDest,
      });
      setMovieDest(result.movie || "");
      setSeriesDest(result.series || "");
      toast.success("Download destinations saved");
    } catch (error) {
      toast.error(errorMessage(error, "Failed to save destinations"));
    }
  };

  return (
    <section className="space-y-3">
      <SectionTitle>Storage</SectionTitle>
      <div className="grid gap-4 md:grid-cols-2">
        <div className="space-y-1.5">
          <Label htmlFor="cart-download-path">Download Path</Label>
          <div className="flex gap-2">
            <Input
              id="cart-download-path"
              value={pathValue}
              placeholder="/downloads"
              onChange={(event) => setPathValue(event.target.value)}
            />
            <Button
              size="sm"
              className="shrink-0"
              onClick={() => void saveAndTest(pathValue, () => savePath.mutateAsync(pathValue), "Download path")}
              disabled={savePath.isPending}
            >
              {savePath.isPending ? <Loader2 className="animate-spin" aria-hidden /> : null}
              Save
            </Button>
            <Button
              size="sm"
              variant="secondary"
              className="shrink-0"
              onClick={() => void test(pathValue)}
              title="Test write access"
            >
              <Beaker aria-hidden />
              Test
            </Button>
          </div>
        </div>
        <div className="space-y-1.5">
          <Label htmlFor="cart-temp-path">
            Temp Path <span className="font-normal text-muted-foreground">(download here first, then move)</span>
          </Label>
          <div className="flex gap-2">
            <Input
              id="cart-temp-path"
              value={tempValue}
              placeholder="/downloads/.tmp"
              onChange={(event) => setTempValue(event.target.value)}
            />
            <Button
              size="sm"
              className="shrink-0"
              onClick={() => void saveAndTest(tempValue, () => saveTempPath.mutateAsync(tempValue), "Temp path")}
              disabled={saveTempPath.isPending}
            >
              {saveTempPath.isPending ? <Loader2 className="animate-spin" aria-hidden /> : null}
              Save
            </Button>
            <Button
              size="sm"
              variant="secondary"
              className="shrink-0"
              onClick={() => void test(tempValue)}
              title="Test write access"
            >
              <Beaker aria-hidden />
              Test
            </Button>
          </div>
        </div>
      </div>

      <div className="grid items-end gap-4 md:grid-cols-2">
        <div className="space-y-1.5">
          <Label htmlFor="cart-movie-destination">
            Movies Destination <span className="font-normal text-muted-foreground">(relative to Download Path)</span>
          </Label>
          <div className="flex gap-2">
            <Input
              id="cart-movie-destination"
              value={movieDest}
              placeholder="Films"
              readOnly
              className="cursor-pointer"
              onClick={() => setPickerTarget("movie")}
            />
            <Button size="sm" variant="secondary" className="shrink-0" onClick={() => setPickerTarget("movie")}>
              Choose
            </Button>
          </div>
        </div>
        <div className="space-y-1.5">
          <Label htmlFor="cart-series-destination">
            Series Destination <span className="font-normal text-muted-foreground">(relative to Download Path)</span>
          </Label>
          <div className="flex gap-2">
            <Input
              id="cart-series-destination"
              value={seriesDest}
              placeholder="Series"
              readOnly
              className="cursor-pointer"
              onClick={() => setPickerTarget("series")}
            />
            <Button size="sm" variant="secondary" className="shrink-0" onClick={() => setPickerTarget("series")}>
              Choose
            </Button>
          </div>
        </div>
      </div>
      <div className="flex justify-end">
        <Button size="sm" onClick={saveDestinationDefaults} disabled={saveDestinations.isPending}>
          <Save aria-hidden />
          Save Destinations
        </Button>
      </div>

      {pickerTarget !== null && (
        <FolderPickerDialog
          open
          onOpenChange={(open) => {
            if (!open) setPickerTarget(null);
          }}
          initialPath={pickerTarget === "movie" ? movieDest : seriesDest}
          title="Choose Default Destination"
          onSelect={(path) => {
            if (pickerTarget === "movie") setMovieDest(path);
            else setSeriesDest(path);
          }}
        />
      )}
    </section>
  );
}

// ---- Anti-ban throttle --------------------------------------------------------

function ThrottleSection() {
  const profiles = usePlayerProfiles();
  const throttle = useDownloadThrottle();
  const saveThrottle = useSaveDownloadThrottle();

  const [form, setForm] = useState<ThrottleSettings>({
    bandwidth_limit: 0,
    pause_interval: 0,
    pause_duration: 0,
    player_profile: "tivimate",
    burst_reconnect: 0,
  });

  useSyncedForm(throttle.data, (value) =>
    setForm({
      bandwidth_limit: value.bandwidth_limit || 0,
      pause_interval: value.pause_interval || 0,
      pause_duration: value.pause_duration || 0,
      player_profile: value.player_profile || "tivimate",
      burst_reconnect: value.burst_reconnect || 0,
    }),
  );

  const setNumber = (key: keyof ThrottleSettings, value: string) =>
    setForm((previous) => ({ ...previous, [key]: Math.max(0, Number.parseInt(value, 10) || 0) }));

  const profileInfo = profiles.data?.[form.player_profile];

  const save = async () => {
    try {
      await saveThrottle.mutateAsync(form);
      toast.success("Throttle settings saved (applies to next file)");
    } catch (error) {
      toast.error(errorMessage(error, "Failed to save throttle settings"));
    }
  };

  const numberField = (
    id: string,
    label: ReactNode,
    value: number,
    onValue: (raw: string) => void,
    placeholder: string,
  ) => (
    <div className="space-y-1.5">
      <Label htmlFor={id}>{label}</Label>
      <div className="flex items-center gap-2">
        <Input
          id={id}
          type="number"
          min={0}
          value={String(value)}
          placeholder={placeholder}
          onChange={(event) => onValue(event.target.value)}
          className="max-w-28"
        />
      </div>
    </div>
  );

  return (
    <section className="space-y-3">
      <SectionTitle>Anti-Ban Throttle</SectionTitle>
      <div className="grid gap-4 md:grid-cols-3 lg:grid-cols-5">
        <div className="space-y-1.5">
          <Label>Player Profile</Label>
          <Select
            value={form.player_profile}
            onValueChange={(value) => setForm((previous) => ({ ...previous, player_profile: value }))}
          >
            <SelectTrigger aria-label="Player profile" className="w-full min-w-40">
              <SelectValue placeholder="Select profile" />
            </SelectTrigger>
            <SelectContent>
              {Object.entries(profiles.data ?? {}).map(([key, profile]) => (
                <SelectItem key={key} value={key}>
                  {profile.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        {numberField(
          "throttle-bandwidth",
          <>Bandwidth Limit <span className="font-normal text-muted-foreground">(KB/s, 0 = unlimited)</span></>,
          form.bandwidth_limit,
          (raw) => setNumber("bandwidth_limit", raw),
          "0",
        )}
        {numberField(
          "throttle-pause-interval",
          <>Pause Every <span className="font-normal text-muted-foreground">(seconds, 0 = off)</span></>,
          form.pause_interval,
          (raw) => setNumber("pause_interval", raw),
          "0",
        )}
        {numberField(
          "throttle-pause-duration",
          <>Pause Duration <span className="font-normal text-muted-foreground">(seconds)</span></>,
          form.pause_duration,
          (raw) => setNumber("pause_duration", raw),
          "0",
        )}
        {numberField(
          "throttle-burst",
          <>CDN Burst Reconnect <span className="font-normal text-muted-foreground">(seconds, 0 = off)</span></>,
          form.burst_reconnect,
          (raw) => setNumber("burst_reconnect", raw),
          "0",
        )}
      </div>
      {profileInfo && (
        <p className="font-mono text-xs text-muted-foreground">User-Agent: {profileInfo.user_agent}</p>
      )}
      <div className="flex justify-end">
        <Button size="sm" onClick={save} disabled={saveThrottle.isPending}>
          <Save aria-hidden />
          Save Throttle
        </Button>
      </div>
    </section>
  );
}

// ---- Telegram notifications ---------------------------------------------------

function NotificationSection() {
  const notifications = useNotificationSettings();
  const save = useSaveNotificationSettings();

  const [form, setForm] = useState({ notify_file: false, notify_queue: false, clear_on_queue_complete: false });
  useSyncedForm(notifications.data, (value) =>
    setForm({
      notify_file: value.notify_file,
      notify_queue: value.notify_queue,
      clear_on_queue_complete: value.clear_on_queue_complete,
    }),
  );

  if (!notifications.data?.telegram_configured) return null;

  const update = (key: keyof typeof form, checked: boolean) => {
    const next = { ...form, [key]: checked };
    setForm(next);
    save.mutate(next, {
      onSuccess: () => toast.success("Notification settings saved"),
      onError: (error) => toast.error(errorMessage(error, "Failed to save notification settings")),
    });
  };

  const row = (key: keyof typeof form, label: string) => (
    <label className="flex cursor-pointer items-center gap-2 text-sm">
      <Checkbox
        checked={form[key]}
        onCheckedChange={(checked) => update(key, checked === true)}
      />
      {label}
    </label>
  );

  return (
    <section className="space-y-3">
      <SectionTitle>Telegram Notifications</SectionTitle>
      <div className="flex flex-col gap-2">
        {row("notify_file", "Notify when each file finishes downloading")}
        {row("notify_queue", "Notify when the entire queue finishes (with recap)")}
        {row("clear_on_queue_complete", "Clear finished from queue after notification sent")}
      </div>
    </section>
  );
}

// ---- Download schedule --------------------------------------------------------

const DAYS = [
  "monday",
  "tuesday",
  "wednesday",
  "thursday",
  "friday",
  "saturday",
  "sunday",
] as const;

const DAY_LABELS: Record<(typeof DAYS)[number], string> = {
  monday: "Monday",
  tuesday: "Tuesday",
  wednesday: "Wednesday",
  thursday: "Thursday",
  friday: "Friday",
  saturday: "Saturday",
  sunday: "Sunday",
};

function ScheduleSection() {
  const schedule = useDownloadSchedule();
  const save = useSaveDownloadSchedule();
  const [expanded, setExpanded] = useState(false);

  const [enabled, setEnabled] = useState(false);
  const [days, setDays] = useState<Record<string, DaySchedule>>({});

  useSyncedForm(schedule.data, (value) => {
    setEnabled(Boolean(value.enabled));
    const next: Record<string, DaySchedule> = {};
    for (const day of DAYS) {
      const cfg = value[day];
      next[day] = {
        enabled: Boolean(cfg?.enabled),
        start: cfg?.start || "01:00",
        end: cfg?.end || "07:00",
      };
    }
    setDays(next);
  });

  const persist = (payload: DownloadSchedule) => {
    save.mutate(payload, {
      onSuccess: () => toast.success("Schedule saved"),
      onError: (error) => toast.error(errorMessage(error, "Failed to save schedule")),
    });
  };

  const buildPayload = (nextEnabled: boolean, nextDays: Record<string, DaySchedule>): DownloadSchedule => {
    const payload: DownloadSchedule = { enabled: nextEnabled };
    for (const day of DAYS) {
      payload[day] = nextDays[day] ?? { enabled: false, start: "01:00", end: "07:00" };
    }
    return payload;
  };

  const toggleEnabled = (checked: boolean) => {
    setEnabled(checked);
    persist(buildPayload(checked, days));
  };

  const updateDay = (day: string, patch: Partial<DaySchedule>) => {
    const nextDays = {
      ...days,
      [day]: { ...(days[day] ?? { enabled: false, start: "01:00", end: "07:00" }), ...patch },
    };
    setDays(nextDays);
    persist(buildPayload(enabled, nextDays));
  };

  const applyFirstToAll = () => {
    const first = days.monday ?? { enabled: false, start: "01:00", end: "07:00" };
    const nextDays: Record<string, DaySchedule> = {};
    for (const day of DAYS) nextDays[day] = { ...first };
    setDays(nextDays);
    persist(buildPayload(enabled, nextDays));
  };

  return (
    <section className="space-y-3">
      <SectionTitle>Download Schedule</SectionTitle>
      <div className="flex flex-wrap items-center gap-3">
        <label className="flex cursor-pointer items-center gap-2 text-sm">
          <Switch checked={enabled} onCheckedChange={toggleEnabled} aria-label="Enable download time slots" />
          Enable download time slots
        </label>
        <span className="text-xs text-muted-foreground">
          (downloads auto-start only during allowed windows — “Start Downloads” always works)
        </span>
      </div>

      {enabled && (
        <div className="space-y-2">
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={() => setExpanded((value) => !value)}
              className="text-sm text-primary hover:underline"
            >
              {expanded ? "▼ Hide details" : "▶ Show details"}
            </button>
            {expanded && (
              <Button size="sm" variant="secondary" onClick={applyFirstToAll}>
                Apply first row to all days
              </Button>
            )}
          </div>
          {expanded && (
            <div className="max-w-xl space-y-1.5">
              {DAYS.map((day) => {
                const cfg = days[day] ?? { enabled: false, start: "01:00", end: "07:00" };
                return (
                  <div key={day} className="grid grid-cols-[7rem_2.5rem_7rem_1.5rem_7rem] items-center gap-2">
                    <span className={cfg.enabled ? "text-sm" : "text-sm text-muted-foreground"}>
                      {DAY_LABELS[day]}
                    </span>
                    <Switch
                      checked={cfg.enabled}
                      onCheckedChange={(checked) => updateDay(day, { enabled: checked })}
                      aria-label={`Enable ${DAY_LABELS[day]}`}
                    />
                    <Input
                      type="time"
                      value={cfg.start}
                      disabled={!cfg.enabled}
                      aria-label={`${DAY_LABELS[day]} start time`}
                      onChange={(event) => updateDay(day, { start: event.target.value })}
                      className="h-8"
                    />
                    <span className="text-center text-muted-foreground" aria-hidden>→</span>
                    <Input
                      type="time"
                      value={cfg.end}
                      disabled={!cfg.enabled}
                      aria-label={`${DAY_LABELS[day]} end time`}
                      onChange={(event) => updateDay(day, { end: event.target.value })}
                      className="h-8"
                    />
                  </div>
                );
              })}
            </div>
          )}
        </div>
      )}
    </section>
  );
}

// ---- Page-level settings bar --------------------------------------------------

interface CartSettingsProps {
  status: CartStatus | undefined;
}

/** Storage, throttle, notification and schedule settings shown above the cart. */
export function CartSettings({ status }: CartSettingsProps) {
  return (
    <div className="space-y-6 rounded-lg border bg-card/40 p-4">
      <StorageSection />
      <ThrottleSection />
      <NotificationSection />
      <ScheduleSection />

      {status?.schedule_enabled && (
        <p
          className={
            status.in_download_window
              ? "rounded-md border border-emerald-500/30 bg-emerald-500/10 px-3 py-2 text-sm text-emerald-300"
              : "rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-sm text-amber-300"
          }
        >
          {status.in_download_window
            ? "In download window — auto-downloads active"
            : "Outside download window — queued items will wait for the next slot"}
        </p>
      )}
    </div>
  );
}