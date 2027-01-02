import { useMemo, useState } from "react";
import { useQueries } from "@tanstack/react-query";
import { toast } from "sonner";

import { seriesEpisodesQuery, useSeriesFolder, useSeriesMeta } from "@/api/hooks/browse";
import { useCreateSeriesMonitor, useDeleteSeries, useSeriesLookup, useUpdateSeries } from "@/api/hooks/monitor";
import type { MonitorAction, MonitoredSeries, MonitorScope, MonitorSourceRef } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { CheckRow, ChoiceGroup, Field, RadioList, type RadioOption } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { SwitchRow } from "@/components/common/Section";
import { Button } from "@/components/ui/button";
import { Input, NativeSelect } from "@/components/ui/input";
import { t, tn } from "@/i18n";
import { errorText } from "@/lib/format";
import { monitorName, monitorSources, shortName, type Title } from "@/lib/titles";

import { CategoryLimit } from "./CategoryLimit";
import { actionOptions } from "./monitorOptions";
import { useTelegramNote } from "./useTelegramNote";

const scopes = (): RadioOption<MonitorScope>[] => [
  { value: "new_only", title: t("New episodes only"), sub: t("Ignore everything that is already out") },
  { value: "all", title: t("Every episode"), sub: t("Existing and future episodes") },
  { value: "season", title: t("One season"), sub: t("Only episodes of the season you pick") },
];

const refKey = (ref: MonitorSourceRef) => `${ref.source_id}|${ref.series_ref ?? ""}`;

/** Start monitoring a title, or change an existing monitor. */
export function MonitorPanel({ title, entry, onClose }: { title: Title; entry?: MonitoredSeries; onClose: () => void }) {
  const [scope, setScope] = useState<MonitorScope>((entry?.scope as MonitorScope) ?? "new_only");
  const [season, setSeason] = useState(String(entry?.season_filter ?? ""));
  const [action, setAction] = useState<MonitorAction>((entry?.action as MonitorAction) ?? "both");
  const [backfill, setBackfill] = useState(false);
  const [typedName, setTypedName] = useState<string | null>(entry ? monitorName(entry) : null);
  const [categories, setCategories] = useState<string[]>(entry?.custom_category_ids ?? []);

  const create = useCreateSeriesMonitor();
  const update = useUpdateSeries();
  const remove = useDeleteSeries();
  const busy = create.isPending || update.isPending || remove.isPending;

  const saved = useMemo(() => (entry ? monitorSources(entry) : []), [entry]);
  const offered = useMemo<MonitorSourceRef[]>(
    () =>
      title.variants.map((variant) => ({
        source_id: variant.sourceId,
        series_ref: variant.itemId,
        source_name: variant.sourceName,
        category: variant.group,
        series_name: variant.name,
      })),
    [title],
  );
  // An existing monitor may be available on more sources by now.
  const lookup = useSeriesLookup(
    entry
      ? { name: monitorName(entry), tmdbId: entry.tmdb_id ?? undefined, imdbId: entry.imdb_id ?? undefined }
      : null,
  );
  const options = useMemo(() => {
    const found: MonitorSourceRef[] = (lookup.data?.results ?? []).map((result) => ({
      source_id: result.source_id,
      series_ref: String(result.series_ref),
      source_name: result.source_name,
      category: "",
      series_name: result.name,
    }));
    const unique = new Map<string, MonitorSourceRef>();
    for (const ref of [...saved, ...offered, ...found]) if (!unique.has(refKey(ref))) unique.set(refKey(ref), ref);
    return [...unique.values()];
  }, [saved, offered, lookup.data]);

  const [checked, setChecked] = useState<Set<string>>(() => new Set((entry ? saved : offered).map(refKey)));
  const chosen = options.filter((ref) => checked.has(refKey(ref)));

  // The seasons on offer are those of the ticked sources, or of all of them.
  const seasonLists = useQueries({
    queries: (chosen.length > 0 ? chosen : options).map((ref) => ({
      ...seriesEpisodesQuery(ref.source_id, String(ref.series_ref)),
      enabled: scope === "season",
    })),
  });
  const counts = new Map<string, number>();
  for (const list of seasonLists) {
    for (const [number, episodes] of Object.entries(list.data?.seasons ?? {})) {
      counts.set(number, Math.max(counts.get(number) ?? 0, episodes.length));
    }
  }
  if (season && counts.size > 0 && !counts.has(season)) counts.set(season, 0);
  const seasons = [...counts.entries()].sort((a, b) => Number(a[0]) - Number(b[0]));

  const first = title.variants[0];
  const meta = useSeriesMeta(entry || !first ? null : first.sourceId, entry || !first ? null : first.itemId);
  const used = useSeriesFolder(entry || !first ? null : first.sourceId, entry || !first ? null : first.itemId);
  const name = typedName ?? (used.data?.folder || meta.data?.name || title.name);

  const downloads = action !== "notify";
  const telegramNote = useTelegramNote();
  const problem = scope === "season" && !season ? t("Pick a season.") : !name.trim() ? t("Enter a name.") : null;

  const save = () => {
    const picksNow =
      downloads && scope === "season" && backfill
        ? { backfill: "season" as const, backfill_season: season }
        : downloads && scope === "all" && entry?.scope !== "all"
          ? { backfill: "all" as const, backfill_season: null }
          : { backfill: "none" as const, backfill_season: null };
    const common = {
      scope,
      season_filter: scope === "season" ? season : null,
      action,
      canonical_name: name.trim(),
      monitor_sources: chosen,
      custom_category_ids: categories,
      ...picksNow,
    };
    const handlers = {
      onSuccess: (result: { backfill_queued?: number }) => {
        const queued = result.backfill_queued ?? 0;
        const what = entry ? t("Changes saved") : t("Monitoring {name}", { name: shortName(name.trim()) });
        const added = tn(queued, "{n} episode added to the cart", "{n} episodes added to the cart");
        toast.success(queued > 0 ? `${what}. ${added}.` : what);
        onClose();
      },
      onError: (error: unknown) => toast.error(errorText(error, t("The monitoring could not be saved."))),
    };
    if (entry) {
      update.mutate({ id: entry.id, payload: { ...common, source_id: null } }, handlers);
    } else {
      const single = chosen.length === 1 ? chosen[0] : null;
      create.mutate(
        {
          ...common,
          series_name: title.name,
          series_id: single?.series_ref ?? first?.itemId ?? "",
          source_id: single?.source_id ?? null,
          source_name: single?.source_name ?? null,
          source_category: single?.category ?? null,
          cover: title.icon,
          tmdb_id: title.tmdbId ?? meta.data?.tmdb_id ?? null,
          imdb_id: meta.data?.imdb_id ?? null,
        },
        handlers,
      );
    }
  };

  let note = t("Nothing ticked: every source is searched.");
  if (chosen.length === 1) note = t("Only this source is searched.");
  else if (chosen.length > 1) note = t("{n} sources are searched. The first match is used.", { n: chosen.length });

  return (
    <Panel
      onClose={onClose}
      title={
        entry
          ? t("Edit {name}", { name: shortName(monitorName(entry)) })
          : t("Monitor {name}", { name: shortName(title.name) })
      }
      sub={t("XtreamFilter looks for new episodes after every catalogue refresh.")}
      footer={
        <>
          {entry && (
            <ConfirmInline
              className="mr-auto"
              label={t("Stop monitoring")}
              question={t("Files stay on disk.")}
              busy={busy}
              onConfirm={() =>
                remove.mutate(entry.id, {
                  onSuccess: onClose,
                  onError: (error) => toast.error(errorText(error, t("The monitoring could not be stopped."))),
                })
              }
            />
          )}
          <Button variant="outline" onClick={onClose}>
            {t("Cancel")}
          </Button>
          <Button disabled={busy || problem !== null} onClick={save}>
            {entry ? t("Save changes") : t("Start monitoring")}
          </Button>
        </>
      }
    >
      <RadioList<MonitorScope> label={t("Which episodes")} options={scopes()} value={scope} onChange={setScope} />
      {scope === "season" && (
        <Field label={t("Season")} help={seasonLists.some((list) => list.isLoading) ? t("Loading the seasons") : undefined}>
          {(id) =>
            seasons.length > 0 ? (
              <NativeSelect id={id} value={season} onChange={(event) => setSeason(event.target.value)}>
                <option value="">{t("Pick a season")}</option>
                {seasons.map(([number, count]) => (
                  <option key={number} value={number}>
                    {t("Season {season}", { season: number })}
                    {count > 0 && `, ${tn(count, "{n} episode", "{n} episodes")}`}
                  </option>
                ))}
              </NativeSelect>
            ) : (
              <Input
                id={id}
                inputMode="numeric"
                value={season}
                onChange={(event) => setSeason(event.target.value.replace(/\D/g, ""))}
              />
            )
          }
        </Field>
      )}

      <ChoiceGroup label={t("Where to look")} note={lookup.isLoading ? t("Looking for this series on your sources") : note}>
        {options.map((ref) => (
          <CheckRow
            key={refKey(ref)}
            title={ref.source_name || ref.source_id}
            sub={[ref.series_name !== name && ref.series_name, ref.category].filter(Boolean).join(", ") || undefined}
            checked={checked.has(refKey(ref))}
            onChange={(on) =>
              setChecked((previous) => {
                const next = new Set(previous);
                if (on) next.add(refKey(ref));
                else next.delete(refKey(ref));
                return next;
              })
            }
          />
        ))}
      </ChoiceGroup>

      <RadioList<MonitorAction>
        label={t("When one appears")}
        options={actionOptions()}
        value={action}
        onChange={setAction}
        note={action !== "download" && telegramNote}
      />
      {downloads && scope === "season" && (
        <SwitchRow
          className="border-b"
          title={t("Also download what is already out")}
          sub={t("Adds the episodes of this season to the cart now")}
          checked={backfill}
          onChange={setBackfill}
        />
      )}

      <Field label={t("Series name, also used for the folder")} error={name.trim() ? null : t("Enter a name.")}>
        {(id) => <Input id={id} value={name} onChange={(event) => setTypedName(event.target.value)} />}
      </Field>

      <CategoryLimit type="series" value={categories} onChange={setCategories} />
    </Panel>
  );
}
