import { X } from "lucide-react";

import type { GroupFilterRule, SourceFilterCategory } from "@/api/types";
import { Button } from "@/components/ui/button";
import { matchesRule } from "@/lib/filterRules";
import { plural } from "@/lib/format";
import { cn } from "@/lib/utils";

import { describeRule, describeRuleText, type RuleTarget } from "./ruleText";

interface RuleListProps {
  filters: SourceFilterCategory;
  groupNames: string[];
  onRemove: (target: RuleTarget, rule: GroupFilterRule) => void;
}

/** Rules in the order the server applies them: keep first, then hide. */
export function RuleList({ filters, groupNames, onRemove }: RuleListProps) {
  const entries = (["groups", "channels"] as const).flatMap((target) =>
    (filters[target] ?? []).map((rule) => ({ rule, target })),
  );
  const ordered = [
    ...entries.filter(({ rule }) => rule.type === "include"),
    ...entries.filter(({ rule }) => rule.type !== "include"),
  ];

  if (ordered.length === 0) {
    return <p className="border-y py-4 text-muted-foreground">No rules. Everything is sent to your players.</p>;
  }
  return (
    <ul className="border-b">
      {ordered.map(({ rule, target }, index) => {
        const [phrase, value] = describeRule(rule, target);
        const keep = rule.type === "include";
        const matches = groupNames.filter((name) => matchesRule(name, rule)).length;
        return (
          <li
            key={`${target}-${rule.type}-${rule.match}-${rule.value}-${index}`}
            className="flex min-h-[68px] items-center gap-4 border-t py-2"
          >
            <span className={cn("w-12 shrink-0 font-semibold", keep ? "text-success" : "text-destructive")}>
              {keep ? "Keep" : "Hide"}
            </span>
            <span className="min-w-0 flex-1">
              <span className="block break-words">
                {phrase} {value && <strong className="font-semibold">{value}</strong>}
              </span>
              <span className="block text-sm text-muted-foreground">
                {target === "channels" ? "Checked title by title" : `Matches ${plural(matches, "group")}`}
                {rule.case_sensitive && ", with exact capitals"}
              </span>
            </span>
            <Button
              variant="ghost"
              size="icon"
              aria-label={`Remove rule: ${keep ? "keep" : "hide"} ${describeRuleText(rule, target)}`}
              onClick={() => onRemove(target, rule)}
            >
              <X aria-hidden />
            </Button>
          </li>
        );
      })}
    </ul>
  );
}
