import { useEffect, useMemo, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { toast } from "sonner";

import { useBrowseGroups } from "@/api/hooks/browse";
import { useSaveSourceFilters, useSourceFilters } from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import type { ContentType, SourceFilterCategory, SourceFilters } from "@/api/types";
import { PageHeader } from "@/components/common/PageHeader";
import { Segmented } from "@/components/common/Segmented";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { CONTENT_TYPES } from "@/lib/contentTypes";
import { hideEverything, isHideAll } from "@/lib/filterRules";
import { errorText } from "@/lib/format";
import { useNote } from "@/lib/useNote";

import { AddRuleForm } from "./AddRuleForm";
import { GroupList } from "./GroupList";
import { RuleList } from "./RuleList";

type Drafts = Record<string, SourceFilters>;

/** Unsaved rules survive a detour through another page. */
let pendingDrafts: Drafts = {};

const TYPES = Object.values(CONTENT_TYPES);

/** The drafts without the one of a source, once it is saved as it is now. */
const without = (all: Drafts, id: string, saved?: SourceFilters): Drafts =>
  saved && all[id] !== saved ? all : Object.fromEntries(Object.entries(all).filter(([key]) => key !== id));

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
  const requested = params.get("type") ?? "";
  const type: ContentType = requested in CONTENT_TYPES ? (requested as ContentType) : "live";

  const saved = useSourceFilters(sourceId || null);
  const groups = useBrowseGroups(type, sourceId);
  const save = useSaveSourceFilters();
  const [drafts, setDrafts] = useState<Drafts>(pendingDrafts);
  const [note, say] = useNote(4000);
  const [saving, setSaving] = useState(false);

  const dirty = Object.keys(drafts).length > 0;
  useEffect(() => {
    pendingDrafts = drafts;
    if (!dirty) return;
    const warn = (event: BeforeUnloadEvent) => event.preventDefault();
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [drafts, dirty]);

  const groupRows = useMemo(() => groups.data?.groups ?? [], [groups.data]);
  const groupNames = useMemo(() => groupRows.map((group) => group.name), [groupRows]);

  if (sourcesQuery.isError) return <Problem error={sourcesQuery.error} onRetry={() => void sourcesQuery.refetch()} />;
  if (!sourcesQuery.data) return <Loading />;
  if (!sourceId) {
    return (
      <>
        <PageHeader title="Filters" sub="Choose what each source sends to your players." />
        <Empty title="No source yet" sub="Filters apply to the groups of a source.">
          <Button asChild>
            <Link to="/">Add your first source</Link>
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

  const change = (patch: Partial<SourceFilterCategory>) => {
    const next: SourceFilters = {
      live: category(filters, "live"),
      vod: category(filters, "vod"),
      series: category(filters, "series"),
      [type]: { ...current, ...patch },
    };
    setDrafts((all) => {
      // Back to the saved rules: nothing left to save for this source.
      const same = TYPES.every(
        ({ value }) => JSON.stringify(category(saved.data, value)) === JSON.stringify(next[value]),
      );
      // While saving, the saved rules are about to change.
      return same && !saving ? without(all, sourceId) : { ...all, [sourceId]: next };
    });
  };

  const saveAll = async () => {
    setSaving(true);
    try {
      for (const [id, draft] of Object.entries(drafts)) {
        await save.mutateAsync({ sourceId: id, filters: draft });
        // A rule changed meanwhile is still to be saved.
        pendingDrafts = without(pendingDrafts, id, draft);
        setDrafts((all) => without(all, id, draft));
      }
      say("Saved. Your players get the new list on their next update.");
    } catch (error) {
      toast.error(errorText(error, "The rules could not be saved."));
    } finally {
      setSaving(false);
    }
  };

  return (
    <>
      <PageHeader title="Filters" sub="Choose what each source sends to your players.">
        <span role="status" className="text-muted-foreground">
          {dirty ? "Unsaved changes" : note || "All changes saved"}
        </span>
        {dirty && (
          <>
            <Button variant="outline" onClick={() => setDrafts({})} disabled={saving}>
              Discard
            </Button>
            <Button onClick={() => void saveAll()} disabled={saving}>
              {saving ? "Saving" : "Save changes"}
            </Button>
          </>
        )}
      </PageHeader>

      <div className="flex flex-wrap justify-between gap-x-6 gap-y-3 border-b pb-5">
        <Segmented
          label="Source"
          value={sourceId}
          onChange={(value) => select("source", value)}
          options={sources.map((source) => ({ value: source.id, label: source.name }))}
        />
        <Segmented
          label="Content type"
          value={type}
          onChange={(value) => select("type", value)}
          options={TYPES}
        />
      </div>

      {saved.isError ? (
        <Problem error={saved.error} onRetry={() => void saved.refetch()} />
      ) : !filters ? (
        <Loading />
      ) : (
        <div className="grid items-start gap-x-12 gap-y-10 lg:grid-cols-2 wide:grid-cols-[minmax(0,620px)_1fr] wide:gap-x-16">
          <section aria-label="Rules" className="flex min-w-0 flex-col gap-4.5">
            <div>
              <h2 className="text-xl font-semibold">Rules</h2>
              <p className="mt-1 text-muted-foreground">
                “Keep” rules choose what stays. “Hide” rules then remove from it.
              </p>
            </div>
            <RuleList
              filters={current}
              groupNames={groupNames}
              onRemove={(target, rule) => change({ [target]: current[target].filter((item) => item !== rule) })}
            />
            <AddRuleForm
              groupNames={groupNames}
              onAdd={(target, rule) => change({ [target]: [...current[target], rule] })}
            />
            {!current.groups.some(isHideAll) && (
              <Button
                variant="outline"
                className="self-start"
                onClick={() => change({ groups: hideEverything() })}
              >
                Hide everything, then pick groups
              </Button>
            )}
          </section>
          {groups.isError ? (
            <Problem error={groups.error} onRetry={() => void groups.refetch()} />
          ) : !groups.data ? (
            <Loading label="Loading groups" />
          ) : groupRows.length === 0 ? (
            <Empty
              title="No groups yet"
              sub={`This source sent no ${CONTENT_TYPES[type].many}, or has not been refreshed yet. Rules still apply when they arrive.`}
            />
          ) : (
            <GroupList
              key={`${sourceId}-${type}`}
              type={CONTENT_TYPES[type]}
              groups={groupRows}
              rules={current.groups}
              hasTitleRules={current.channels.length > 0}
              onChange={(next) => change({ groups: next })}
            />
          )}
        </div>
      )}
    </>
  );
}
