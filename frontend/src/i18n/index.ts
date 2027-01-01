/**
 * Texts of the interface in seven languages.
 *
 * The English text is the key: `t("Saved")`. The other languages come from one
 * JSON file each, loaded when they are needed. `tests/test_translations.py`
 * checks that these files and the code stay in step.
 */
import { createElement, Fragment, useSyncExternalStore, type ReactNode } from "react";

import type french from "./fr.json";

/** Every text, in English. What follows "||" tells two meanings apart, and is not shown. */
export type Text = keyof typeof french;

/** A text for each key; for a count, the singular and the plural. */
type Dictionary = Record<Text, string | string[]>;

/** "from" and "to" in "{from} to {to}". */
type Names<K> = K extends `${string}{${infer Name}}${infer Rest}` ? Name | Names<Rest> : never;

/** The texts with nothing to fill in. */
export type PlainText = { [K in Text]: [Names<K>] extends [never] ? K : never }[Text];

type Filling<Name extends string, Value> = [Name] extends [never] ? [] : [Record<Name, Value>];

/** In their own words, so that everyone finds theirs. */
export const LANGUAGES = {
  en: "English",
  fr: "Français",
  es: "Español",
  gl: "Galego",
  de: "Deutsch",
  it: "Italiano",
  pt: "Português",
} as const;

export type Language = keyof typeof LANGUAGES;

/** How each language writes dates and numbers. Browsers do not know Galician: see `lib/format.ts`. */
const LOCALES: Record<Language, { dates: string; numbers: string }> = {
  en: { dates: "en-GB", numbers: "en-US" },
  fr: { dates: "fr-FR", numbers: "fr-FR" },
  es: { dates: "es-ES", numbers: "es-ES" },
  gl: { dates: "es-ES", numbers: "es-ES" },
  de: { dates: "de-DE", numbers: "de-DE" },
  it: { dates: "it-IT", numbers: "it-IT" },
  pt: { dates: "pt-PT", numbers: "pt-PT" },
};

const DICTIONARIES: Record<Exclude<Language, "en">, () => Promise<{ default: Dictionary }>> = {
  fr: () => import("./fr.json"),
  es: () => import("./es.json"),
  gl: () => import("./gl.json"),
  de: () => import("./de.json"),
  it: () => import("./it.json"),
  pt: () => import("./pt.json"),
};

const KEY = "language";
const listeners = new Set<() => void>();

let language: Language = "en";
let texts: Partial<Dictionary> = {};
/** The last one asked for: a slower one must not replace it. */
let wanted: Language = "en";

const isLanguage = (value: string | null): value is Language => value !== null && Object.hasOwn(LANGUAGES, value);

/** The language chosen in this browser, or the first of its own that is offered. */
function preferred(): Language {
  try {
    const chosen = localStorage.getItem(KEY);
    if (isLanguage(chosen)) return chosen;
  } catch {
    // Storage is blocked.
  }
  return navigator.languages.map((tag) => tag.toLowerCase().split("-")[0]).find(isLanguage) ?? "en";
}

async function show(next: Language): Promise<void> {
  wanted = next;
  const loaded = next === "en" ? {} : (await DICTIONARIES[next]()).default;
  if (wanted !== next) return;
  language = next;
  texts = loaded;
  document.documentElement.lang = next;
  listeners.forEach((listener) => listener());
}

/** Before the first page. When the texts cannot be fetched, the page is in English. */
export const startLanguage = (): Promise<void> => show(preferred()).catch(() => {});

/** Kept in this browser. */
export async function setLanguage(next: Language): Promise<void> {
  await show(next);
  try {
    localStorage.setItem(KEY, next);
  } catch {
    // The choice lasts until the page is closed.
  }
}

// Follow the choice made in another tab.
window.addEventListener("storage", (event) => {
  if (event.key === KEY) void startLanguage();
});

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => void listeners.delete(listener);
}

/** The pages are drawn again when it changes: see `Root.tsx`. */
export const useLanguage = (): Language => useSyncExternalStore(subscribe, () => language);

export const currentLanguage = (): Language => language;

export const locales = () => LOCALES[language];

const write = (value: string | number) =>
  typeof value === "number" ? value.toLocaleString(locales().numbers) : value;

const fill = (text: string, values: Record<string, string | number> = {}) =>
  text.replace(/\{(\w+)\}/g, (hole, name: string) => (name in values ? write(values[name]) : hole));

function find(text: Text): string {
  const found = texts[text] ?? text.split("||")[0];
  return typeof found === "string" ? found : found[1];
}

/** The text in the language of the page. Numbers are written its way: pass a string to keep a number as it is. */
export function t<K extends Text>(text: K, ...[values]: Filling<Names<K>, string | number>): string {
  return fill(find(text), values);
}

/** A text that depends on a count, which it shows as {n}: `tn(files, "{n} file", "{n} files")`. */
export function tn<K extends Text>(
  count: number,
  one: string,
  many: K,
  ...[values]: Filling<Exclude<Names<K>, "n">, string | number>
): string {
  const forms = texts[many] ?? [one, many];
  const rule = new Intl.PluralRules(language).select(count);
  return fill(typeof forms === "string" ? forms : forms[rule === "one" ? 0 : 1], { ...values, n: count });
}

/** A text with links or emphasis in it: `rich("See {page}.", { page: <Link …/> })`. */
export function rich<K extends Text>(text: K, values: Record<Names<K>, ReactNode>): ReactNode[] {
  return find(text)
    .split(/\{(\w+)\}/)
    .map((part, index) =>
      createElement(Fragment, { key: index }, index % 2 ? (values as Record<string, ReactNode>)[part] : part),
    );
}

/** Marks a text kept in a constant, to be given to `t` when it is shown. */
export const phrase = <K extends Text>(text: K): K => text;
