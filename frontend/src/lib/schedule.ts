import type { CartStatus, DaySchedule, DownloadSchedule } from "@/api/types";
import { t } from "@/i18n";
import { weekdayName } from "@/lib/format";

export const DAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"] as const;
export type Day = (typeof DAYS)[number];

const DEFAULT_DAY: DaySchedule = { enabled: false, start: "01:00", end: "07:00" };

export function dayOf(schedule: DownloadSchedule | undefined, day: Day): DaySchedule {
  return schedule?.[day] ?? DEFAULT_DAY;
}

/** A day whose hours start and end at the same time never opens. */
export function neverOpens({ start, end }: DaySchedule): boolean {
  return start === end;
}

/** Number of days a week when downloads can start. */
export function openDays(schedule: DownloadSchedule | undefined): number {
  return DAYS.map((day) => dayOf(schedule, day)).filter((day) => day.enabled && !neverOpens(day)).length;
}

export function toMinutes(time: string): number {
  const [hours, minutes] = time.split(":").map(Number);
  return (hours || 0) * 60 + (minutes || 0);
}

/** Hours that end before they start run into the next morning, and belong to the day they start on. */
export function isOvernight({ enabled, start, end }: DaySchedule): boolean {
  return enabled && toMinutes(start) > toMinutes(end);
}

/** The open hours between 00:00 and 24:00 of a day, in minutes, with what the night before left open. */
export function openSpans(schedule: DownloadSchedule | undefined, day: Day): [number, number][] {
  const own = dayOf(schedule, day);
  const before = dayOf(schedule, DAYS[(DAYS.indexOf(day) + 6) % 7]);
  const spans: [number, number][] = [];
  if (isOvernight(before)) spans.push([0, toMinutes(before.end)]);
  if (isOvernight(own)) spans.push([toMinutes(own.start), 24 * 60]);
  else if (own.enabled && !neverOpens(own)) spans.push([toMinutes(own.start), toMinutes(own.end)]);
  return spans;
}

/** Minutes between the server's clock and this device's. The schedule follows the server's. */
export function clockGap(status: CartStatus | undefined): number {
  return status ? status.utc_offset + new Date().getTimezoneOffset() : 0;
}

/** Next opening of the schedule: "tonight at 01:00", "on Monday at 01:00". Null when it is open or never opens. */
export function openingText(status: CartStatus): string | null {
  if (!status.next_opening) return null;
  const { in_days: days, day, time: hour } = status.next_opening;
  const time = clockGap(status) === 0 ? hour : t("{time}, server time", { time: hour });
  if (days === 0) return t("today at {time}", { time });
  if (days === 1) return toMinutes(hour) < 360 ? t("tonight at {time}", { time }) : t("tomorrow at {time}", { time });
  return t("on {day} at {time}", { day: weekdayName(DAYS.indexOf(day as Day)), time });
}
