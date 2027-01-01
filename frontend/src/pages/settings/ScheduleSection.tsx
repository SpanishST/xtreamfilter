import { Copy } from "lucide-react";

import { useCartStatus } from "@/api/hooks/system";
import type { DownloadSchedule, SchedulePatch } from "@/api/types";
import { SettingsSection, SwitchRow } from "@/components/common/Section";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { t, tn } from "@/i18n";
import { formatSpan, weekdayLabel } from "@/lib/format";
import { clockGap, dayOf, DAYS, isOvernight, neverOpens, openDays, openSpans } from "@/lib/schedule";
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
  const days = openDays(schedule);
  const gap = clockGap(useCartStatus().data);
  const ticked = DAYS.some((day) => dayOf(schedule, day).enabled);
  let sub = t("Off: files download as soon as they are added");
  if (schedule.enabled) {
    sub = days > 0 ? tn(days, "{n} day a week", "{n} days a week") : t("Never opens: nothing downloads on its own");
  }
  return (
    <SettingsSection
      title={t("Schedule")}
      sub={t("Automatic downloads only start inside these hours. “Start downloads” works at any time.")}
    >
      <SwitchRow
        title={t("Download at set times")}
        sub={sub}
        checked={schedule.enabled ?? false}
        onChange={(enabled) => onSave({ enabled, ...(enabled && !ticked ? everyDay() : {}) })}
      />
      {schedule.enabled && (
        <div className="flex flex-col gap-3 border-t pt-4 pb-5.5">
          <Button
            variant="outline"
            className="self-end"
            onClick={() => onSave(Object.fromEntries(DAYS.map((day) => [day, dayOf(schedule, "monday")])))}
          >
            <Copy aria-hidden />
            {t("Copy Monday to every day")}
          </Button>
          {gap !== 0 && (
            <p className="text-sm text-muted-foreground">
              {gap < 0
                ? t("These are the server's hours: its clock is {span} behind yours.", { span: formatSpan(-gap * 60) })
                : t("These are the server's hours: its clock is {span} ahead of yours.", { span: formatSpan(gap * 60) })}
            </p>
          )}
          {DAYS.some((name) => isOvernight(dayOf(schedule, name))) && (
            <p className="text-sm text-muted-foreground">
              {t("Hours that end before they start run into the next morning.")}
            </p>
          )}
          {DAYS.map((name, position) => {
            const day = dayOf(schedule, name);
            const label = weekdayLabel(position);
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
                      {index === 1 && t("to||hours")}
                      <Input
                        // Remount when the saved value changes ("Copy Monday").
                        key={day[edge]}
                        type="time"
                        className="w-[112px]"
                        aria-label={edge === "start" ? t("{day}, from", { day: label }) : t("{day}, to", { day: label })}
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
                {day.enabled && neverOpens(day) && (
                  <p className="w-full text-sm text-destructive">
                    {t(
                      "These hours never open: they start and end at the same time. For the whole day, use 00:00 to 23:59.",
                    )}
                  </p>
                )}
              </div>
            );
          })}
        </div>
      )}
    </SettingsSection>
  );
}
