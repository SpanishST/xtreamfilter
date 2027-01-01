import { useMemo, useState } from "react";

import type { BrowseGroupFacet, ContentType, GroupFilterRule } from "@/api/types";
import { Field } from "@/components/common/fields";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { phrase, t, tn } from "@/i18n";
import type { ContentTypeInfo } from "@/lib/contentTypes";
import { blockingRule, isKept, matchesRule } from "@/lib/filterRules";
import { formatCount } from "@/lib/format";
import { cn } from "@/lib/utils";

import { describeRuleText } from "./ruleText";

/** Large providers have over a thousand groups; the rest renders on request. */
const FIRST_ROWS = 150;

/** "12 channels kept" */
const KEPT: Record<ContentType, (n: number) => string> = {
  live: (n) => tn(n, "{n} channel kept", "{n} channels kept"),
  vod: (n) => tn(n, "{n} movie kept", "{n} movies kept"),
  series: (n) => tn(n, "{n} series kept", "{n} series kept"),
};

const NOTHING_KEPT = {
  live: phrase("Your rules hide everything: players get no channels from this source."),
  vod: phrase("Your rules hide everything: players get no movies from this source."),
  series: phrase("Your rules hide everything: players get no series from this source."),
};

interface GroupListProps {
  type: ContentTypeInfo;
  groups: BrowseGroupFacet[];
  rules: GroupFilterRule[];
  hasTitleRules: boolean;
  /** What the server really keeps, title rules included; missing until it answers. */
  totals?: { total: number; kept: number };
  /** The totals are about to change. */
  updating: boolean;
  onToggle: (name: string, keep: boolean) => void;
}

export function GroupList({ type, groups, rules, hasTitleRules, totals, updating, onToggle }: GroupListProps) {
  const [query, setQuery] = useState("");
  const [showAll, setShowAll] = useState(false);

  const rows = useMemo(
    () => groups.map((group) => ({ ...group, kept: isKept(group.name, rules) })),
    [groups, rules],
  );
  const total = totals?.total ?? rows.reduce((sum, row) => sum + row.count, 0);
  const kept = rows.filter((row) => row.kept);
  const keptCount = totals?.kept ?? kept.reduce((sum, row) => sum + row.count, 0);
  const wanted = query.trim();
  const found = wanted ? rows.filter((row) => matchesRule(row.name, { match: "contains", value: wanted })) : rows;
  const visible = showAll ? found : found.slice(0, FIRST_ROWS);

  return (
    <section aria-label={t("Groups")} className="flex flex-col gap-4.5">
      <div>
        <p aria-live="polite" className="flex flex-wrap items-baseline gap-x-3">
          <strong
            aria-busy={updating}
            className={cn(
              "text-[27px] leading-tight font-semibold tracking-[-0.02em] tabular-nums transition-opacity md:text-[34px]",
              updating && "opacity-50",
            )}
          >
            {KEPT[type.value](keptCount)}
          </strong>
          <span className="text-muted-foreground tabular-nums md:text-base">
            {t("of {total}, in {kept} of {groups} groups", { total, kept: kept.length, groups: rows.length })}
          </span>
        </p>
        <div aria-hidden className="mt-3.5 h-5 overflow-hidden rounded-md bg-secondary">
          <div
            className={cn("h-full transition-[width]", type.dot)}
            style={{ width: `${total > 0 ? (keptCount / total) * 100 : 0}%` }}
          />
        </div>
        {keptCount === 0 && total > 0 && !updating && (
          <p role="alert" className="mt-2 text-destructive">
            {t(NOTHING_KEPT[type.value])}
          </p>
        )}
        {hasTitleRules && (
          <p className="mt-2 text-sm text-muted-foreground">
            {t("Your rules on titles are counted here, but not in the number of each group.")}
          </p>
        )}
      </div>
      <Field label={t("Find a group")}>
        {(id) => (
          <Input
            id={id}
            type="search"
            placeholder={t("Type part of a name")}
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
        )}
      </Field>
      {found.length === 0 ? (
        <p className="border-t py-4 text-muted-foreground">{t("No group has this name.")}</p>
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
                      <span className="block text-sm">
                        {t("Hidden by the rule on {what}", { what: describeRuleText(blocker, "groups") })}
                      </span>
                    )}
                  </span>
                  <span className="shrink-0 text-sm text-muted-foreground tabular-nums">
                    {row.kept || blocker ? formatCount(row.count) : t("Hidden, {n}", { n: row.count })}
                  </span>
                  <Switch
                    aria-label={t("Keep {name}", { name: row.name })}
                    checked={row.kept}
                    disabled={blocker !== null}
                    onCheckedChange={(keep) => onToggle(row.name, keep)}
                  />
                </label>
              </li>
            );
          })}
        </ul>
      )}
      {visible.length < found.length && (
        <Button variant="outline" className="self-start" onClick={() => setShowAll(true)}>
          {t("Show all {n} groups", { n: found.length })}
        </Button>
      )}
    </section>
  );
}
