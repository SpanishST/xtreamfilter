import type { GroupFilterRule } from "@/api/types";

export type RuleTarget = "groups" | "channels";

export const MATCH_OPTIONS = [
  { value: "contains", label: "contains", phrase: "containing" },
  { value: "not_contains", label: "does not contain", phrase: "not containing" },
  { value: "starts_with", label: "starts with", phrase: "starting with" },
  { value: "ends_with", label: "ends with", phrase: "ending with" },
  { value: "exact", label: "is exactly", phrase: "named" },
  { value: "regex", label: "matches the pattern", phrase: "matching" },
];

/** ["groups starting with", "AR|"], or ["every group", ""] */
export function describeRule(rule: GroupFilterRule, target: RuleTarget): [string, string] {
  const noun = target === "groups" ? "group" : "title";
  if (rule.match === "all") return [`every ${noun}`, ""];
  if (rule.match === "exact") return [`the ${noun}`, rule.value ?? ""];
  const phrase = MATCH_OPTIONS.find((option) => option.value === (rule.match ?? "contains"))?.phrase ?? "matching";
  return [`${noun}s ${phrase}`, rule.value ?? ""];
}

export function describeRuleText(rule: GroupFilterRule, target: RuleTarget): string {
  return describeRule(rule, target).filter(Boolean).join(" ");
}
