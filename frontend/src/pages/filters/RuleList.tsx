import { X } from "lucide-react";

import type { GroupFilterRule, SourceFilterCategory } from "@/api/types";
import { Button } from "@/components/ui/button";
import { t, tn } from "@/i18n";
import { isHideAll, matchesRule } from "@/lib/filterRules";
import { cn } from "@/lib/utils";

import { describeRule, describeRuleText, type RuleTarget } from "./ruleText";

interface RuleListProps {
  filters: SourceFilterCategory;
  groupNames: string[];
  /** False when the source or the type is turned off: players receive nothing, with or without rules. */
  sent: boolean;
  onRemove: (target: RuleTarget, rule: GroupFilterRule) => void;
}

/** Rules in the order the server applies them: hide everything, then keep, then hide. */
export function RuleList({ filters, groupNames, sent, onRemove }: RuleListProps) {
  const entries = (["groups", "channels"] as const).flatMap((target) =>
    (filters[target] ?? []).map((rule) => ({ rule, target })),
  );
  const start = entries.filter(({ rule }) => isHideAll(rule));
  const ordered = [
    ...start,
    ...entries.filter(({ rule }) => rule.type === "include"),
    ...entries.filter((entry) => entry.rule.type !== "include" && !start.includes(entry)),
  ];
  const picks = (target: RuleTarget) => (filters[target] ?? []).some((rule) => rule.type === "include");

  if (ordered.length === 0) {
    return (
      <p className="border-y py-4 text-muted-foreground">
        {sent ? t("No rules. Everything is sent to your players.") : t("No rules yet.")}
      </p>
    );
  }
  return (
    <ul className="border-b">
      {ordered.map(({ rule, target }, index) => {
        const what = describeRuleText(rule, target);
        const keep = rule.type === "include";
        const matches = groupNames.filter((name) => matchesRule(name, rule)).length;
        let scope =
          target === "channels" ? t("Checked title by title") : tn(matches, "Matches {n} group", "Matches {n} groups");
        if (isHideAll(rule) && target === "channels") {
          scope = picks(target) ? t("Except the titles your “Keep” rules choose") : t("Until you keep some titles");
        } else if (isHideAll(rule)) {
          scope = picks(target) ? t("Except the groups your “Keep” rules choose") : t("Until you keep some groups");
        }
        if (rule.case_sensitive) scope = t("{scope}, with exact capitals", { scope });
        return (
          <li
            key={`${target}-${rule.type}-${rule.match}-${rule.value}-${index}`}
            className="flex min-h-[68px] items-center gap-4 border-t py-2"
          >
            <span className={cn("min-w-12 shrink-0 font-semibold", keep ? "text-success" : "text-destructive")}>
              {keep ? t("Keep") : t("Hide")}
            </span>
            <span className="min-w-0 flex-1">
              <span className="block break-words">
                {describeRule(rule, target, (text) => <strong className="font-semibold">{text}</strong>)}
              </span>
              <span className="block text-sm text-muted-foreground">{scope}</span>
            </span>
            <Button
              variant="ghost"
              size="icon"
              aria-label={keep ? t("Remove rule: keep {what}", { what }) : t("Remove rule: hide {what}", { what })}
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
