import type { GroupFilterRule } from "@/api/types";

/** Same normalisation as `filter_service._normalise_filter_value` on the server. */
function normalise(value: string, caseSensitive: boolean): string {
  const text = caseSensitive ? value : value.toLowerCase().normalize("NFD").replace(/\p{Mn}/gu, "");
  return text.replace(/\s+/g, " ").trim();
}

export function matchesRule(value: string, rule: GroupFilterRule): boolean {
  const match = rule.match ?? "contains";
  if (match === "all") return true;
  if (!rule.value) return false;
  const caseSensitive = rule.case_sensitive ?? false;
  if (match === "regex") {
    try {
      return new RegExp(rule.value, caseSensitive ? "" : "i").test(value);
    } catch {
      return false;
    }
  }
  const text = normalise(value, caseSensitive);
  const pattern = normalise(rule.value, caseSensitive);
  if (!pattern) return false;
  switch (match) {
    case "exact":
      return text === pattern;
    case "starts_with":
      return text.startsWith(pattern);
    case "ends_with":
      return text.endsWith(pattern);
    case "contains":
      return text.includes(pattern);
    case "not_contains":
      return !text.includes(pattern);
    default:
      return false;
  }
}

/**
 * Keep rules choose what stays (none = everything), then hide rules remove from
 * it. "Hide every group" is only where a selection starts from: once a keep
 * rule exists, that rule chooses what comes back.
 */
export function isKept(value: string, rules?: GroupFilterRule[]): boolean {
  if (!rules || rules.length === 0) return true;
  const keep = rules.filter((rule) => rule.type === "include");
  if (keep.length > 0 && !keep.some((rule) => matchesRule(value, rule))) return false;
  return !rules.some(
    (rule) => rule.type === "exclude" && !(keep.length > 0 && isHideAll(rule)) && matchesRule(value, rule),
  );
}

const isExact = (rule: GroupFilterRule, type: string, name: string) =>
  rule.type === type && rule.match === "exact" && matchesRule(name, rule);

const HIDE_ALL: GroupFilterRule = { type: "exclude", match: "all", value: "*", case_sensitive: false };

export function isHideAll(rule: GroupFilterRule): boolean {
  return rule.type === "exclude" && rule.match === "all";
}

/** Start from nothing: every group is hidden until it is switched on. */
export function hideEverything(rules: GroupFilterRule[]): GroupFilterRule[] {
  return [{ ...HIDE_ALL }, ...rules.filter((rule) => !isHideAll(rule))];
}

/** The hide rule that a per-group switch cannot override, if any. */
export function blockingRule(name: string, rules: GroupFilterRule[]): GroupFilterRule | null {
  return (
    rules.find(
      (rule) =>
        rule.type === "exclude" &&
        !isHideAll(rule) &&
        !isExact(rule, "exclude", name) &&
        matchesRule(name, rule),
    ) ?? null
  );
}

/** Rules after switching one group on or off. */
export function toggleGroup(name: string, keep: boolean, rules: GroupFilterRule[]): GroupFilterRule[] {
  const exact = (type: string): GroupFilterRule => ({
    type,
    match: "exact",
    value: name,
    case_sensitive: false,
  });
  if (keep) {
    const next = rules.filter((rule) => !isExact(rule, "exclude", name));
    return isKept(name, next) ? next : [...next, exact("include")];
  }
  const keeps = rules.filter((rule) => rule.type === "include");
  if (keeps.length > 0 && keeps.every((rule) => isExact(rule, "include", name))) {
    // Removing the last picked group must not mean "keep everything".
    return hideEverything(rules.filter((rule) => rule.type !== "include"));
  }
  const next = rules.filter((rule) => !isExact(rule, "include", name));
  return isKept(name, next) ? [...next, exact("exclude")] : next;
}
