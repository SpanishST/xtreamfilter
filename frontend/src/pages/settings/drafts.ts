import { useSyncExternalStore } from "react";

type Fields = Record<string, unknown>;

/** Fields changed and not saved yet, by form. Kept outside the page: leaving a tab loses nothing. */
let drafts: Record<string, Fields> = {};
const listeners = new Set<() => void>();

const warn = (event: BeforeUnloadEvent) => event.preventDefault();
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

function store(key: string, fields: Fields): void {
  const { [key]: _previous, ...others } = drafts;
  drafts = Object.keys(fields).length > 0 ? { ...others, [key]: fields } : others;
  if (Object.keys(drafts).length > 0) window.addEventListener("beforeunload", warn);
  else window.removeEventListener("beforeunload", warn);
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

/** The fields of the draft that differ from others. */
function changedFrom(key: string, others: Fields): Fields {
  return Object.fromEntries(Object.entries(drafts[key] ?? {}).filter(([name, value]) => !same(value, others[name])));
}

/** Names of the forms with something to save. */
export const useDraftKeys = (): string[] => Object.keys(useSyncExternalStore(subscribe, () => drafts));

export const discardDraft = (key: string): void => store(key, {});

/** A form that starts from the saved values and keeps what was typed until it is saved. */
export function useDraft<T extends object>(key: string, saved: T) {
  const draft = useSyncExternalStore(subscribe, () => drafts[key]);
  return {
    form: { ...saved, ...draft } as T,
    dirty: draft !== undefined,
    set: (patch: Partial<T>) => {
      store(key, { ...drafts[key], ...patch });
      store(key, changedFrom(key, saved as Fields));
    },
    /** Forget what was sent. A field changed since then still has to be saved. */
    settle: (sent: T) => store(key, changedFrom(key, sent as Fields)),
  };
}
