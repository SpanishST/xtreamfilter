import { Copy } from "lucide-react";

import type { DownloadSchedule, SchedulePatch } from "@/api/types";
import { SettingsSection, SwitchRow } from "@/components/common/Section";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { plural } from "@/lib/format";
import { activeDays, dayOf, DAYS, isOvernight, openSpans } from "@/lib/schedule";
import { cn } from "@/lib/utils";

const DAY_MINUTES = 24 * 60;

/** The day from 00:00 to 24:00, with the open hours filled in. */
function DayBand({ spans }: { spans: [number, number][] }) {
  return (
    <span aria-hidden className="relative hidden h-4 flex-1 overflow-hidden rounded-[5px] bg-secondary sm:block">
      {spans.map(([from, to]) => (
        <span
          key={`${from}-${to}`}
          className="absolute inset-y-0 bg-vod"
          style={{ left: `${(from / DAY_MINUTES) * 100}%`, width: `${((to - from) / DAY_MINUTES) * 100}%` }}
        />
      ))}
    </span>
  );
}

export function ScheduleSection({
  schedule,
  onSave,
}: {
  schedule: DownloadSchedule;
  /** Only what changes: two quick changes must not undo each other. */
  onSave: (patch: SchedulePatch) => void;
}) {
  /** With no day ticked nothing would ever download, so start with all of them. */
  const everyDay = () => Object.fromEntries(DAYS.map((day) => [day, { enabled: true }]));
  return (
    <SettingsSection
      title="Schedule"
      sub="Automatic downloads only start inside these hours. “Start downloads” works at any time."
    >
      <SwitchRow
        title="Download at set times"
        sub={schedule.enabled ? `${plural(activeDays(schedule), "day")} a week` : "Off: files download as soon as they are added"}
        checked={schedule.enabled ?? false}
        onChange={(enabled) => onSave({ enabled, ...(enabled && activeDays(schedule) === 0 ? everyDay() : {}) })}
      />
      {schedule.enabled && (
        <div className="flex flex-col gap-3 border-t pt-4 pb-5.5">
          <Button
            variant="outline"
            className="self-end"
            onClick={() => onSave(Object.fromEntries(DAYS.map((day) => [day, dayOf(schedule, "monday")])))}
          >
            <Copy aria-hidden />
            Copy Monday to every day
          </Button>
          {DAYS.some((name) => isOvernight(dayOf(schedule, name))) && (
            <p className="text-sm text-muted-foreground">
              Hours that end before they start run into the next morning.
            </p>
          )}
          {DAYS.map((name) => {
            const day = dayOf(schedule, name);
            const label = name.charAt(0).toUpperCase() + name.slice(1);
            return (
              <div key={name} className="flex flex-wrap items-center gap-x-3.5 gap-y-2">
                <label className="flex min-h-11 w-[158px] cursor-pointer items-center gap-3">
                  <Switch
                    checked={day.enabled}
                    onCheckedChange={(enabled) => onSave({ [name]: { enabled } })}
                    aria-label={label}
                  />
                  <span className={cn(!day.enabled && "text-muted-foreground")}>{label}</span>
                </label>
                <DayBand spans={openSpans(schedule, name)} />
                <span className="flex items-center gap-2 text-muted-foreground">
                  {(["start", "end"] as const).map((edge, index) => (
                    <span key={edge} className="flex items-center gap-2">
                      {index === 1 && "to"}
                      <Input
                        // Remount when the saved value changes ("Copy Monday").
                        key={day[edge]}
                        type="time"
                        className="w-[112px]"
                        aria-label={`${label}, ${edge === "start" ? "from" : "to"}`}
                        disabled={!day.enabled}
                        defaultValue={day[edge]}
                        onBlur={(event) => {
                          const { value } = event.target;
                          if (value && value !== day[edge]) onSave({ [name]: { [edge]: value } });
                        }}
                      />
                    </span>
                  ))}
                </span>
              </div>
            );
          })}
        </div>
      )}
    </SettingsSection>
  );
}
