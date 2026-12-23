import type { RefreshSourceResult } from "@/api/types";
import { dayKey, formatClock, formatDate } from "@/lib/format";

/** "14:52", "yesterday, 22:56" or "12 Dec, 22:56" */
export function whenRefreshed(value?: string | null): string {
  if (!value) return "";
  const today = dayKey(Date.now());
  if (dayKey(value) === today) return formatClock(value);
  if (dayKey(value) === dayKey(Date.now() - 86_400_000)) return `yesterday, ${formatClock(value)}`;
  return `${formatDate(value)}, ${formatClock(value)}`;
}

/** Plain-language reason for the first failed step of a source. */
export function failureReason(result?: RefreshSourceResult): string {
  const error = result?.errors?.[0];
  if (!error) return "The last refresh failed";
  if (error.type?.includes("timeout")) return "The server took too long to answer";
  if (error.status_code === 401 || error.status_code === 403) return "The server refused the account";
  if (error.status_code) return `The server answered with error ${error.status_code}`;
  return error.message || "The server could not be reached";
}
