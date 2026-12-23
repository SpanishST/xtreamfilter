import { useSyncExternalStore } from "react";

export type Theme = "dark" | "light";

/** Also read by the script of index.html. */
const KEY = "theme";
const listeners = new Set<() => void>();

const current = (): Theme => (document.documentElement.classList.contains("light") ? "light" : "dark");

function show(theme: Theme) {
  document.documentElement.classList.remove("dark", "light");
  document.documentElement.classList.add(theme);
  listeners.forEach((listener) => listener());
}

/** Kept in this browser. */
export function setTheme(theme: Theme) {
  try {
    localStorage.setItem(KEY, theme);
  } catch {
    // Storage is blocked: the choice lasts until the page is closed.
  }
  show(theme);
}

// Follow the choice made in another tab.
window.addEventListener("storage", (event) => {
  if (event.key === KEY) show(event.newValue === "light" ? "light" : "dark");
});

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => void listeners.delete(listener);
}

export function useTheme(): Theme {
  return useSyncExternalStore(subscribe, current);
}
