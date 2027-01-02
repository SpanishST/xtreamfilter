import { useEffect, useMemo, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import { toast } from "sonner";

import { useBrowseGroups, useKeptTotals } from "@/api/hooks/browse";
import { useSaveSourceFilters, useSetup, useSourceFilters } from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import type { ContentType, GroupFilterRule, SourceFilterCategory, SourceFilters } from "@/api/types";
import { CategoryUpdate } from "@/components/common/CategoryUpdate";
import { PageHeader } from "@/components/common/PageHeader";
import { Segmented } from "@/components/common/Segmented";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { phrase, rich, t } from "@/i18n";
import { CONTENT_TYPES } from "@/lib/contentTypes";
import { hideEverything, isHideAll, toggleGroup } from "@/lib/filterRules";
import { errorText } from "@/lib/format";

import { AddRuleForm } from "./AddRuleForm";
import { GroupList } from "./GroupList";
import { RuleList } from "./RuleList";
import type { RuleTarget } from "./ruleText";
import { changeRules, draftOf, dropDrafts, saveRules, useRuleStore } from "./ruleStore";

const TYPES = Object.values(CONTENT_TYPES);

const NO_GROUPS = {
  live: phrase("This source sent no channels, or has not been refreshed yet. Rules still apply when they arrive."),
  vod: phrase("This source sent no movies, or has not been refreshed yet. Rules still apply when they arrive."),
  series: phrase("This source sent no series, or has not been refreshed yet. Rules still apply when they arrive."),
};

function category(filters: SourceFilters | undefined, type: ContentType): SourceFilterCategory {
  return { groups: filters?.[type]?.groups ?? [], channels: filters?.[type]?.channels ?? [] };
}

export default function FiltersPage() {
  const [params, setParams] = useSearchParams();
  const sourcesQuery = useSources();
  const sources = sourcesQuery.data?.sources ?? [];
  const sourceId = sources.find((source) => source.id === params.get("source"))?.id ??
    (sources.find((source) => source.enabled !== false) ?? sources[0])?.id ??
    "";
  const off = sources.find((source) => source.id === sourceId)?.enabled === false;
  const requested = params.get("type") ?? "";
  const type: ContentType = requested in CONTENT_TYPES ? (requested as ContentType) : "live";

  const saved = useSourceFilters(sourceId || null);
  const groups = useBrowseGroups(type, sourceId);
  const save = useSaveSourceFilters();
  const setup = useSetup();
  const totals = useKeptTotals(type, sourceId);
  const queryClient = useQueryClient();
  const { drafts, saving, failed } = useRuleStore();
  const [changed, setChanged] = useState(false);

  const dirty = Object.keys(drafts).length > 0;
  useEffect(() => {
    if (!dirty) return;
    const warn = (event: BeforeUnloadEvent) => event.preventDefault();
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);

  const groupRows = useMemo(() => groups.data?.groups ?? [], [groups.data]);
  const groupNames = useMemo(() => groupRows.map((group) => group.name), [groupRows]);

  if (sourcesQuery.isError) return <Problem error={sourcesQuery.error} onRetry={() => void sourcesQuery.refetch()} />;
  if (!sourcesQuery.data) return <Loading />;
  if (!sourceId) {
    return (
      <>
        <PageHeader title={t("Filters")} sub={t("Choose what each source sends to your players.")} />
        <Empty title={t("No source yet")} sub={t("Filters apply to the groups of a source.")}>
          <Button asChild>
            <Link to="/">{t("Add your first source")}</Link>
          </Button>
        </Empty>
      </>
    );
  }

  const filters = drafts[sourceId] ?? saved.data;
  const current = category(filters, type);

  const select = (key: string, value: string) => {
    const next = new URLSearchParams(params);
    next.set(key, value);
    setParams(next, { replace: true });
  };

  const store = () => {
    setChanged(true);
    saveRules((id, rules) => save.mutateAsync({ sourceId: id, filters: rules })).catch((error: unknown) =>
      toast.error(errorText(error, t("The rules could not be saved."))),
    );
  };
  /** Save new rules for the source and type on screen, from the latest ones. */
  const change = (update: (rules: SourceFilterCategory) => Partial<SourceFilterCategory>) => {
    const latest = draftOf(sourceId) ?? queryClient.getQueryData<SourceFilters>(["source-filters", sourceId]) ?? filters;
    const rules = category(latest, type);
    changeRules(sourceId, {
      live: category(latest, "live"),
      vod: category(latest, "vod"),
      series: category(latest, "series"),
      [type]: { ...rules, ...update(rules) },
    });
    store();
  };
  const removeRule = (target: RuleTarget, rule: GroupFilterRule) => {
    change((rules) => ({ [target]: rules[target].filter((item) => item !== rule) }));
    toast(t("Rule removed"), {
      action: { label: t("Undo"), onClick: () => change((rules) => ({ [target]: [...rules[target], rule] })) },
    });
  };
  const startFromNothing = () => {
    change((rules) => ({ groups: hideEverything(rules.groups) }));
    toast(t("Every group is hidden"), {
      action: {
        label: t("Undo"),
        onClick: () => change((rules) => ({ groups: rules.groups.filter((rule) => !isHideAll(rule)) })),
      },
    });
  };

  let note = t("Rules save as soon as you change them");
  if (failed) note = t("Not saved");
  else if (dirty || saving) note = t("Saving");
  else if (changed) note = t("Saved. Your players get the new list on their next update.");

  return (
    <>
      <PageHeader title={t("Filters")} sub={t("Choose what each source sends to your players.")}>
        <span role="status" className={failed ? "text-destructive" : "text-muted-foreground"}>
          {note}
        </span>
        {failed && (
          <>
            <Button variant="outline" onClick={dropDrafts}>
              {t("Discard")}
            </Button>
            <Button onClick={store}>{t("Try again")}</Button>
          </>
        )}
      </PageHeader>

      <div className="flex flex-wrap justify-between gap-x-6 gap-y-3 border-b pb-5">
        <Segmented
          label={t("Source")}
          value={sourceId}
          onChange={(value) => select("source", value)}
          options={sources.map((source) => ({
            value: source.id,
            label: source.enabled === false ? t("{name} (off)", { name: source.name }) : source.name,
          }))}
        />
        <Segmented
          label={t("Content type")}
          value={type}
          onChange={(value) => select("type", value)}
          options={TYPES}
        />
      </div>

      {off && (
        <p role="note" className="text-muted-foreground">
          {rich(
            "This source is turned off: it is not refreshed and your players receive nothing from it. Turn it on in {page}.",
            {
              page: (
                <Link to="/" className="text-foreground underline underline-offset-4">
                  {t("Overview")}
                </Link>
              ),
            },
          )}
        </p>
      )}
      {setup.data?.content_types[type] === false && (
        <p role="note" className="text-muted-foreground">
          {rich("{type} is turned off in {page}: your players receive none of it, whatever the rules.", {
            type: CONTENT_TYPES[type].label,
            page: (
              <Link to="/settings" className="text-foreground underline underline-offset-4">
                {t("Settings")}
              </Link>
            ),
          })}
        </p>
      )}

      {saved.isError ? (
        <Problem error={saved.error} onRetry={() => void saved.refetch()} />
      ) : !filters ? (
        <Loading />
      ) : (
        <div className="grid items-start gap-x-12 gap-y-10 lg:grid-cols-2 wide:grid-cols-[minmax(0,620px)_1fr] wide:gap-x-16">
          <section aria-label={t("Rules")} className="flex min-w-0 flex-col gap-4.5">
            <div>
              <h2 className="text-xl font-semibold">{t("Rules")}</h2>
              <p className="mt-1 text-muted-foreground">
                {t("“Keep” rules choose what stays. “Hide” rules then remove from it.")}
              </p>
            </div>
            <RuleList
              filters={current}
              groupNames={groupNames}
              sent={!off && setup.data?.content_types[type] !== false}
              onRemove={removeRule}
            />
            <AddRuleForm
              groupNames={groupNames}
              onAdd={(target, rule) => change((rules) => ({ [target]: [...rules[target], rule] }))}
            />
            {!current.groups.some((rule) => isHideAll(rule) || rule.type === "include") && (
              <Button
                variant="outline"
                className="self-start"
                onClick={startFromNothing}
              >
                {t("Hide everything, then pick groups")}
              </Button>
            )}
          </section>
          {groups.isError ? (
            <Problem error={groups.error} onRetry={() => void groups.refetch()} />
          ) : !groups.data ? (
            <Loading label={t("Loading groups")} />
          ) : groupRows.length === 0 ? (
            <Empty
              title={t("No groups yet")}
              sub={
                off
                  ? t("The groups of a source show up once it is turned on and refreshed. Rules still apply when they arrive.")
                  : t(NO_GROUPS[type])
              }
            />
          ) : (
            <GroupList
              key={`${sourceId}-${type}`}
              type={CONTENT_TYPES[type]}
              groups={groupRows}
              rules={current.groups}
              hasTitleRules={current.channels.length > 0}
              totals={totals.data}
              updating={dirty || totals.isFetching}
              onToggle={(name, keep) => change((rules) => ({ groups: toggleGroup(name, keep, rules.groups) }))}
            />
          )}
        </div>
      )}
      {/* Last, and stuck to the bottom: seen from anywhere in a long list, and nothing moves when it comes. */}
      <CategoryUpdate
        saving={saving}
        className="sticky bottom-24 z-10 rounded-xl border bg-card px-5 py-3.5 shadow-lg md:bottom-4"
      />
    </>
  );
}
