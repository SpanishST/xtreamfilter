import type { ReactNode } from "react";

import type { GroupFilterRule } from "@/api/types";
import { phrase, rich, t } from "@/i18n";

export type RuleTarget = "groups" | "channels";

export const MATCH_OPTIONS = [
  { value: "contains", label: phrase("contains") },
  { value: "not_contains", label: phrase("does not contain") },
  { value: "starts_with", label: phrase("starts with") },
  { value: "ends_with", label: phrase("ends with") },
  { value: "exact", label: phrase("is exactly") },
  { value: "regex", label: phrase("matches the pattern") },
];

/** What a rule looks at, by the way it matches. A pattern stands for the ways added later. */
const RULE_TEXTS = {
  groups: {
    all: phrase("every group"),
    contains: phrase("groups containing {text}"),
    not_contains: phrase("groups not containing {text}"),
    starts_with: phrase("groups starting with {text}"),
    ends_with: phrase("groups ending with {text}"),
    exact: phrase("the group {text}"),
    regex: phrase("groups matching {text}"),
  },
  channels: {
    all: phrase("every title"),
    contains: phrase("titles containing {text}"),
    not_contains: phrase("titles not containing {text}"),
    starts_with: phrase("titles starting with {text}"),
    ends_with: phrase("titles ending with {text}"),
    exact: phrase("the title {text}"),
    regex: phrase("titles matching {text}"),
  },
};

type Match = keyof typeof RULE_TEXTS.groups;

function textOf(rule: GroupFilterRule, target: RuleTarget) {
  const match = rule.match ?? "contains";
  return RULE_TEXTS[target][match in RULE_TEXTS[target] ? (match as Match) : "regex"];
}

/** "groups starting with AR|", or "every group" */
export function describeRuleText(rule: GroupFilterRule, target: RuleTarget): string {
  return t(textOf(rule, target), { text: rule.value ?? "" });
}

/** The same, with the text of the rule shown by *mark*. */
export function describeRule(rule: GroupFilterRule, target: RuleTarget, mark: (text: string) => ReactNode): ReactNode {
  return rich(textOf(rule, target), { text: mark(rule.value ?? "") });
}
