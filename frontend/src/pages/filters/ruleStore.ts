import { useSyncExternalStore } from "react";

import type { SourceFilters } from "@/api/types";

/** Rules on their way to the server, by source. */
type Drafts = Record<string, SourceFilters>;
type Send = (sourceId: string, filters: SourceFilters) => Promise<unknown>;

interface State {
  drafts: Drafts;
  saving: boolean;
  failed: boolean;
}

// Kept outside the page: leaving it neither stops a save nor loses a rule.
let state: State = { drafts: {}, saving: false, failed: false };
const listeners = new Set<() => void>();

function set(patch: Partial<State>): void {
  state = { ...state, ...patch };
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export const useRuleStore = (): State => useSyncExternalStore(subscribe, () => state);
export const draftOf = (sourceId: string): SourceFilters | undefined => state.drafts[sourceId];

/** Send what waits, one save at a time. A rule changed meanwhile goes with the next one. */
export async function saveRules(send: Send): Promise<void> {
  if (state.saving) return;
  set({ saving: true, failed: false });
  try {
    for (;;) {
      const [entry] = Object.entries(state.drafts);
      if (!entry) break;
      const [id, draft] = entry;
      await send(id, draft);
      if (state.drafts[id] === draft) {
        set({ drafts: Object.fromEntries(Object.entries(state.drafts).filter(([key]) => key !== id)) });
      }
    }
    set({ saving: false });
  } catch (error) {
    set({ saving: false, failed: true });
    throw error;
  }
}

export function changeRules(sourceId: string, filters: SourceFilters): void {
  set({ drafts: { ...state.drafts, [sourceId]: filters } });
}

/** Go back to the rules of the server. */
export function dropDrafts(): void {
  set({ drafts: {}, failed: false });
}
