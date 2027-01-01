import { useState } from "react";
import { toast } from "sonner";

import {
  useAddMovie,
  useDeleteMovie,
  useMovieLookup,
  useUpdateMovie,
  useVodCategories,
} from "@/api/hooks/monitor";
import type { MonitorAction, MonitoredMovie, MovieLookupResult, VodCategory } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { CheckRow, ChoiceGroup, Field, RadioList } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { Poster } from "@/components/common/Poster";
import { SwitchRow } from "@/components/common/Section";
import { Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { t, tn } from "@/i18n";
import { isKept } from "@/lib/filterRules";
import { errorText } from "@/lib/format";
import { movieName } from "@/lib/titles";
import { useDebounced } from "@/lib/useDebounced";

import { CategoryLimit } from "./CategoryLimit";
import { actionOptions } from "./monitorOptions";
import { useTelegramNote } from "./useTelegramNote";

const TMDB_ID = /^(tmdb:)?\d{4,}$/i;

/** Pick groups of one source; shown on request because lists are long. */
function GroupPicker({
  name,
  groups,
  value,
  onChange,
}: {
  name: string;
  groups: VodCategory[];
  value: string[];
  onChange: (value: string[]) => void;
}) {
  const [search, setSearch] = useState("");
  const query = search.trim().toLowerCase();
  const shown = groups.filter((group) => group.category_name.toLowerCase().includes(query));
  return (
    <div className="mb-3 ml-9 rounded-xl bg-background p-3.5">
      <Input
        type="search"
        placeholder={t("Find a group")}
        aria-label={t("Find a group of {name}", { name })}
        value={search}
        onChange={(event) => setSearch(event.target.value)}
      />
      <div className="mt-2 max-h-64 overflow-y-auto">
        {shown.map((group) => {
          const id = String(group.category_id);
          return (
            <CheckRow
              key={id}
              title={group.category_name}
              checked={value.includes(id)}
              onChange={(on) => onChange(on ? [...value, id] : value.filter((item) => item !== id))}
            />
          );
        })}
        {shown.length === 0 && <p className="py-3 text-muted-foreground">{t("No group with this name.")}</p>}
      </div>
    </div>
  );
}

/** Watch for a movie no source has yet, or change such a request. */
export function WaitForMoviePanel({
  movie,
  initialQuery = "",
  onClose,
}: {
  movie?: MonitoredMovie;
  initialQuery?: string;
  onClose: () => void;
}) {
  const [query, setQuery] = useState(initialQuery);
  const [picked, setPicked] = useState<MovieLookupResult | null>(null);
  const [action, setAction] = useState<MonitorAction>((movie?.action as MonitorAction) ?? "both");
  const [sources, setSources] = useState<Set<string>>(
    () => new Set((movie?.monitor_sources ?? []).map((source) => source.source_id)),
  );
  const [groups, setGroups] = useState<Record<string, string[]>>(() =>
    Object.fromEntries(
      (movie?.monitor_sources ?? []).map((source) => [source.source_id, (source.category_filter ?? []).map(String)]),
    ),
  );
  const [choosing, setChoosing] = useState<string | null>(null);
  const [follow, setFollow] = useState(movie ? (movie.use_source_filters ?? false) : true);
  const [fileName, setFileName] = useState(movie?.canonical_name ?? "");
  const [categories, setCategories] = useState<string[]>(movie?.custom_category_ids ?? []);

  const telegramNote = useTelegramNote();
  const settled = useDebounced(query, 300);
  const lookup = useMovieLookup(movie || picked ? "" : settled);
  const catalogue = useVodCategories();
  const add = useAddMovie();
  const update = useUpdateMovie();
  const remove = useDeleteMovie();
  const busy = add.isPending || update.isPending || remove.isPending;

  const all = catalogue.data?.sources ?? [];
  // Sources of this movie that were turned off since: kept unless unticked.
  const absent = (movie?.monitor_sources ?? []).filter(({ source_id }) => !all.some(({ id }) => id === source_id));
  const text = query.trim();
  const results = text.length >= 2 ? (lookup.data?.results ?? []) : [];

  const keptGroups = (id: string) => {
    const rules = all.find((source) => source.id === id)?.vod_group_filters;
    return (catalogue.data?.by_source[id] ?? []).filter((group) => !follow || isKept(group.category_name, rules));
  };

  /** Sources to search, none for every one, or an error text. The server applies the filters at each check. */
  const scopeToSave = () => {
    const ticked = all.filter((source) => sources.has(source.id));
    const kept = absent.filter((source) => sources.has(source.source_id));
    const searched = ticked.length > 0 || kept.length > 0 ? ticked : all;
    const hidden = (id: string) => (catalogue.data?.by_source[id]?.length ?? 0) > 0 && keptGroups(id).length === 0;
    if (searched.length > 0 && searched.every((source) => hidden(source.id))) {
      return t("Your filters hide every movie group on these sources.");
    }
    return [
      ...ticked.map((source) => ({
        source_id: source.id,
        source_name: source.name,
        category_filter: groups[source.id] ?? [],
      })),
      ...kept,
    ];
  };

  const save = () => {
    const scope = scopeToSave();
    if (typeof scope === "string") {
      toast.error(scope);
      return;
    }
    const common = {
      action,
      canonical_name: fileName.trim() || null,
      monitor_sources: scope,
      use_source_filters: follow,
      custom_category_ids: categories,
    };
    const handlers = {
      onSuccess: () => {
        toast.success(movie ? t("Changes saved") : t("Waiting for {name}", { name: picked?.name ?? text }));
        onClose();
      },
      onError: (error: unknown) => toast.error(errorText(error, t("The movie could not be saved."))),
    };
    if (movie) {
      update.mutate({ id: movie.id, payload: common }, handlers);
      return;
    }
    const isId = !picked && TMDB_ID.test(text);
    const id = isId ? text.replace(/^tmdb:/i, "") : (picked?.tmdb_id ?? null);
    add.mutate(
      { ...common, movie_name: isId ? `TMDB:${id}` : (picked?.name ?? text), tmdb_id: id, cover: picked?.cover ?? "" },
      handlers,
    );
  };

  return (
    <Panel
      onClose={onClose}
      title={movie ? t("Edit {name}", { name: movieName(movie) }) : t("Wait for a movie")}
      sub={t("For a film none of your sources has yet.")}
      footer={
        <>
          {movie && (
            <ConfirmInline
              className="mr-auto"
              label={t("Stop monitoring")}
              question={t("Stop waiting for this movie?")}
              busy={busy}
              onConfirm={() =>
                remove.mutate(movie.id, {
                  onSuccess: onClose,
                  onError: (error) => toast.error(errorText(error, t("The monitoring could not be stopped."))),
                })
              }
            />
          )}
          <Button variant="outline" onClick={onClose}>
            {t("Cancel")}
          </Button>
          <Button disabled={busy || !catalogue.data || (!movie && text.length < 2)} onClick={save}>
            {movie ? t("Save changes") : t("Start monitoring")}
          </Button>
        </>
      }
    >
      {!movie && (
        <div>
          <Field label={t("Title or TMDB ID")}>
            {(id) => (
              <Input
                id={id}
                value={query}
                autoComplete="off"
                placeholder={t("The Glass Harbour, or tmdb:12345")}
                onChange={(event) => {
                  setQuery(event.target.value);
                  setPicked(null);
                }}
              />
            )}
          </Field>
          <div aria-live="polite" className="mt-2 text-muted-foreground">
            {picked
              ? `${t("Uses the exact title from your catalogue")}${picked.tmdb_id ? `, TMDB ${picked.tmdb_id}` : ""}.`
              : lookup.isFetching
                ? t("Looking in your catalogue")
                : text.length >= 2 && lookup.data
                  ? results.length > 0
                    ? t("Already in your catalogue. Pick it to use its exact title.")
                    : t("Not in your catalogue yet, so it can be monitored.")
                  : null}
          </div>
          {!picked && results.length > 0 && (
            <ul className="mt-2 max-h-72 overflow-y-auto border-b">
              {results.map((result) => (
                <li key={`${result.source_id}|${result.stream_id}`} className="border-t">
                  <button
                    type="button"
                    className="flex min-h-14 w-full items-center gap-3.5 py-2 text-left hover:bg-accent"
                    onClick={() => {
                      setPicked(result);
                      setQuery(result.name);
                    }}
                  >
                    <Poster src={result.cover} type="vod" className="h-12 w-8 rounded-[5px]" />
                    <span className="min-w-0 flex-1 break-words">{result.name}</span>
                    {result.tmdb_id && (
                      <span className="shrink-0 pr-2 text-sm text-muted-foreground">TMDB {result.tmdb_id}</span>
                    )}
                  </button>
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      <RadioList<MonitorAction>
        label={t("When it appears")}
        options={actionOptions()}
        value={action}
        onChange={setAction}
        note={action !== "download" && telegramNote}
      />

      {catalogue.isError ? (
        <Problem error={catalogue.error} onRetry={() => void catalogue.refetch()} />
      ) : (
        <ChoiceGroup
          label={t("Where to look")}
          note={
            sources.size === 0
              ? t("Nothing ticked: every source is searched.")
              : t("Only ticked sources are searched.")
          }
        >
          {all.map((source) => {
            const ticked = sources.has(source.id);
            const chosen = groups[source.id] ?? [];
            const hasGroups = (catalogue.data?.by_source[source.id]?.length ?? 0) > 0;
            return (
              <div key={source.id} className="border-t">
                <div className="flex items-center gap-3">
                  <div className="min-w-0 flex-1">
                    <CheckRow
                      bordered={false}
                      title={source.name}
                      sub={
                        chosen.length > 0
                          ? tn(chosen.length, "{n} movie group", "{n} movie groups")
                          : follow
                            ? t("Every movie group you have not hidden")
                            : t("All movie groups")
                      }
                      checked={ticked}
                      onChange={(on) => {
                        const next = new Set(sources);
                        if (on) next.add(source.id);
                        else next.delete(source.id);
                        setSources(next);
                        if (!on) setGroups({ ...groups, [source.id]: [] });
                      }}
                    />
                  </div>
                  {ticked && hasGroups && (
                    <Button
                      variant="link"
                      size="inline"
                      aria-expanded={choosing === source.id}
                      aria-label={t("Choose groups of {name}", { name: source.name })}
                      onClick={() => setChoosing(choosing === source.id ? null : source.id)}
                    >
                      {choosing === source.id ? t("Done") : t("Choose groups")}
                    </Button>
                  )}
                </div>
                {ticked && choosing === source.id && (
                  <GroupPicker
                    name={source.name}
                    groups={keptGroups(source.id)}
                    value={chosen}
                    onChange={(next) => setGroups({ ...groups, [source.id]: next })}
                  />
                )}
              </div>
            );
          })}
          {absent.map((source) => (
            <div key={source.source_id} className="border-t">
              <CheckRow
                bordered={false}
                title={source.source_name || source.source_id}
                sub={t("Turned off or removed: not searched for now")}
                checked={sources.has(source.source_id)}
                onChange={(on) => {
                  const next = new Set(sources);
                  if (on) next.add(source.source_id);
                  else next.delete(source.source_id);
                  setSources(next);
                }}
              />
            </div>
          ))}
        </ChoiceGroup>
      )}

      <SwitchRow
        className="border-y"
        title={t("Apply source filters")}
        sub={t("Skips what your rules hide, even if you change them later")}
        checked={follow}
        onChange={setFollow}
      />

      <Field label={t("File name (optional)")}>
        {(id) => (
          <Input
            id={id}
            value={fileName}
            placeholder={t("Uses the title found by default")}
            onChange={(event) => setFileName(event.target.value)}
          />
        )}
      </Field>

      <CategoryLimit type="vod" value={categories} onChange={setCategories} />
    </Panel>
  );
}
