import { useState } from "react";

/**
 * Resets form state when async query data arrives or changes, without an
 * effect — the render-phase state adjustment pattern from the React docs.
 * TanStack Query's structural sharing keeps the data identity stable while
 * the server value is unchanged, so `reset` only runs on real changes.
 */
export function useSyncedForm<T>(data: T | undefined, reset: (value: T) => void): void {
  const [lastSynced, setLastSynced] = useState<T | undefined>(undefined);
  if (data !== undefined && data !== lastSynced) {
    setLastSynced(data);
    reset(data);
  }
}