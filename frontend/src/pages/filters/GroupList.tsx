import { useMemo, useState } from "react";

import type { BrowseGroupFacet, GroupFilterRule } from "@/api/types";
import { Field } from "@/components/common/fields";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import type { ContentTypeInfo } from "@/lib/contentTypes";
import { blockingRule, isKept, toggleGroup } from "@/lib/filterRules";
import { formatCount } from "@/lib/format";
import { cn } from "@/lib/utils";

import { describeRuleText } from "./ruleText";

/** Large providers have over a thousand groups; the rest renders on request. */
const FIRST_ROWS = 150;

interface GroupListProps {
  type: ContentTypeInfo;
  groups: BrowseGroupFacet[];
  rules: GroupFilterRule[];
  hasTitleRules: boolean;
  onChange: (rules: GroupFilterRule[]) => void;
}

export function GroupList({ type, groups, rules, hasTitleRules, onChange }: GroupListProps) {
  const [query, setQuery] = useState("");
  const [showAll, setShowAll] = useState(false);

  const rows = useMemo(
    () => groups.map((group) => ({ ...group, kept: isKept(group.name, rules) })),
    [groups, rules],
  );
  const total = rows.reduce((sum, row) => sum + row.count, 0);
  const kept = rows.filter((row) => row.kept);
  const keptCount = kept.reduce((sum, row) => sum + row.count, 0);
  const wanted = query.trim().toLowerCase();
  const found = wanted ? rows.filter((row) => row.name.toLowerCase().includes(wanted)) : rows;
  const visible = showAll ? found : found.slice(0, FIRST_ROWS);

  return (
    <section aria-label="Groups" className="flex flex-col gap-4.5">
      <div>
        <p aria-live="polite" className="flex flex-wrap items-baseline gap-x-3">
          <strong className="text-[27px] leading-tight font-semibold tracking-[-0.02em] tabular-nums md:text-[34px]">
            {formatCount(keptCount)} {keptCount === 1 ? type.one : type.many} kept
          </strong>
          <span className="text-muted-foreground tabular-nums md:text-base">
            of {formatCount(total)}, in {formatCount(kept.length)} of {formatCount(rows.length)} groups
          </span>
        </p>
        <div aria-hidden className="mt-3.5 h-5 overflow-hidden rounded-md bg-secondary">
          <div
            className={cn("h-full transition-[width]", type.dot)}
            style={{ width: `${total > 0 ? (keptCount / total) * 100 : 0}%` }}
          />
        </div>
        {hasTitleRules && (
          <p className="mt-2 text-sm text-muted-foreground">
            Rules on titles are not counted here: they can hide some more.
          </p>
        )}
      </div>
      <Field label="Find a group">
        {(id) => (
          <Input
            id={id}
            type="search"
            placeholder="Type part of a name"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
        )}
      </Field>
      {found.length === 0 ? (
        <p className="border-t py-4 text-muted-foreground">No group has this name.</p>
      ) : (
        <ul className="border-b wide:grid wide:grid-cols-2 wide:gap-x-12">
          {visible.map((row) => {
            const blocker = row.kept ? null : blockingRule(row.name, rules);
            return (
              <li key={row.name} className="border-t">
                <label
                  className={cn(
                    "flex min-h-[52px] items-center justify-between gap-3.5 py-1",
                    blocker ? "cursor-not-allowed" : "cursor-pointer",
                    !row.kept && "text-muted-foreground",
                  )}
                >
                  <span className="min-w-0 flex-1">
                    <span className="block break-words">{row.name}</span>
                    {blocker && (
                      <span className="block text-sm">Hidden by the rule on {describeRuleText(blocker, "groups")}</span>
                    )}
                  </span>
                  <span className="shrink-0 text-sm text-muted-foreground tabular-nums">
                    {row.kept || blocker ? "" : "Hidden, "}
                    {formatCount(row.count)}
                  </span>
                  <Switch
                    aria-label={`Keep ${row.name}`}
                    checked={row.kept}
                    disabled={blocker !== null}
                    onCheckedChange={(keep) => onChange(toggleGroup(row.name, keep, rules))}
                  />
                </label>
              </li>
            );
          })}
        </ul>
      )}
      {visible.length < found.length && (
        <Button variant="outline" className="self-start" onClick={() => setShowAll(true)}>
          Show all {formatCount(found.length)} groups
        </Button>
      )}
    </section>
  );
}
