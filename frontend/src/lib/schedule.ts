import type { DaySchedule, DownloadSchedule } from "@/api/types";

export const DAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"] as const;
export type Day = (typeof DAYS)[number];

const DEFAULT_DAY: DaySchedule = { enabled: false, start: "01:00", end: "07:00" };

export function dayOf(schedule: DownloadSchedule | undefined, day: Day): DaySchedule {
  return schedule?.[day] ?? DEFAULT_DAY;
}

export function activeDays(schedule: DownloadSchedule | undefined): number {
  return DAYS.filter((day) => dayOf(schedule, day).enabled).length;
}

export function toMinutes(time: string): number {
  const [hours, minutes] = time.split(":").map(Number);
  return (hours || 0) * 60 + (minutes || 0);
}

/** Next opening of the schedule: "tonight at 01:00", "on Monday at 01:00". Null when it never opens. */
export function nextOpening(schedule: DownloadSchedule | undefined, now = new Date()): string | null {
  const today = (now.getDay() + 6) % 7;
  const minutes = now.getHours() * 60 + now.getMinutes();
  for (let offset = 0; offset <= 7; offset += 1) {
    const day = DAYS[(today + offset) % 7];
    const { enabled, start, end } = dayOf(schedule, day);
    if (!enabled || start === end) continue;
    // The server reads overnight hours within one day: 23:00 to 09:00 also opens at midnight.
    const openings = toMinutes(start) > toMinutes(end) ? ["00:00", start] : [start];
    const time = openings.find((opening) => offset > 0 || toMinutes(opening) > minutes);
    if (!time) continue;
    if (offset === 0) return `today at ${time}`;
    if (offset === 1) return toMinutes(time) < 360 ? `tonight at ${time}` : `tomorrow at ${time}`;
    return `on ${day.charAt(0).toUpperCase()}${day.slice(1)} at ${time}`;
  }
  return null;
}
