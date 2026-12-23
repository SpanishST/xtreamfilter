import type { DaySchedule, DownloadSchedule } from "@/api/types";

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

/** Next opening of the schedule: "tonight at 01:00", "on Monday at 01:00". Null when it never opens. */
export function nextOpening(schedule: DownloadSchedule | undefined, now = new Date()): string | null {
  const today = (now.getDay() + 6) % 7;
  const minutes = now.getHours() * 60 + now.getMinutes();
  for (let offset = 0; offset <= 7; offset += 1) {
    const day = DAYS[(today + offset) % 7];
    const hours = dayOf(schedule, day);
    const { enabled, start } = hours;
    if (!enabled || neverOpens(hours)) continue;
    if (offset === 0 && toMinutes(start) <= minutes) continue;
    if (offset === 0) return `today at ${start}`;
    if (offset === 1) return toMinutes(start) < 360 ? `tonight at ${start}` : `tomorrow at ${start}`;
    return `on ${day.charAt(0).toUpperCase()}${day.slice(1)} at ${start}`;
  }
  return null;
}
