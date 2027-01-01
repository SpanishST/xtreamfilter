import { useState } from "react";
import { useQueries } from "@tanstack/react-query";
import { X } from "lucide-react";
import { toast } from "sonner";

import { seriesEpisodesQuery, useBatchCart } from "@/api/hooks/browse";
import { useCart } from "@/api/hooks/cart";
import type { BatchSelection } from "@/api/types";
import { CheckRow } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { Poster } from "@/components/common/Poster";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { t, tn } from "@/i18n";
import { errorText, joinNames } from "@/lib/format";
import { episodesInCart, shortName, variantText, type Title } from "@/lib/titles";

interface Choice {
  copy: number;
  /** "missing" leaves out what is downloaded or in the cart. */
  scope: "missing" | "all" | "seasons";
  /** Seasons ticked, for "seasons". Only their missing episodes are added. */
  seasons: string[];
}

const DEFAULT: Choice = { copy: 0, scope: "missing", seasons: [] };

export function BulkPanel({
  titles,
  onRemove,
  onDone,
  onClose,
}: {
  titles: Title[];
  onRemove: (key: string) => void;
  onDone: () => void;
  onClose: () => void;
}) {
  const [choices, setChoices] = useState<Record<string, Choice>>({});
  const batch = useBatchCart();
  const cart = useCart();
  const choiceOf = (title: Title) => choices[title.key] ?? DEFAULT;
  const copyOf = (title: Title) => title.variants[choiceOf(title).copy] ?? title.variants[0];
  const change = (title: Title, patch: Partial<Choice>) =>
    setChoices((previous) => ({ ...previous, [title.key]: { ...choiceOf(title), ...patch } }));

  const lists = useQueries({
    queries: titles.map((title) => ({
      ...seriesEpisodesQuery(copyOf(title).sourceId, copyOf(title).itemId),
      enabled: title.type === "series",
    })),
  });

  const rows = titles.map((title, index) => {
    const choice = choiceOf(title);
    const copy = copyOf(title);
    const { waiting, isDownloaded } = episodesInCart(cart.data?.items ?? [], copy.sourceId);
    const seasons = Object.entries(lists[index].data?.seasons ?? {}).map(([number, episodes]) => {
      const free = episodes.map((episode) => ({ id: String(episode.stream_id), done: isDownloaded(episode) }))
        .filter(({ id }) => !waiting.has(id));
      return {
        number,
        total: episodes.length,
        /** All that can be added, and what is not downloaded yet. */
        free: free.map(({ id }) => id),
        missing: free.filter(({ done }) => !done).map(({ id }) => id),
      };
    });
    const missing = seasons.flatMap((season) => season.missing);
    const partly = missing.length < seasons.reduce((sum, season) => sum + season.total, 0);
    let episodes = missing;
    if (choice.scope === "all") episodes = seasons.flatMap((season) => season.free);
    if (choice.scope === "seasons") {
      episodes = seasons.filter(({ number }) => choice.seasons.includes(number)).flatMap((season) => season.missing);
    }
    const files = title.type === "vod" ? 1 : episodes.length;
    return { title, choice, copy, list: lists[index], seasons, missing: missing.length, partly, episodes, files };
  });

  const movies = titles.filter((title) => title.type === "vod").length;
  const series = titles.length - movies;
  const parts: string[] = [];
  if (movies > 0) parts.push(tn(movies, "{n} movie", "{n} movies"));
  if (series > 0) parts.push(tn(series, "{n} series", "{n} series"));
  const total = rows.reduce((sum, row) => sum + row.files, 0);
  const waiting = cart.isLoading || rows.some((row) => row.title.type === "series" && row.list.isLoading);
  const incomplete = rows.some(
    (row) => row.title.type === "series" && row.choice.scope === "seasons" && row.choice.seasons.length === 0,
  );

  const submit = () => {
    const selections = rows.filter((row) => row.files > 0).map(({ title, copy, episodes }): BatchSelection => {
      const base = {
        source_id: copy.sourceId,
        stream_id: copy.itemId,
        name: title.name,
        icon: copy.icon || title.icon,
        group: copy.group,
        container_extension: copy.ext,
      };
      if (title.type === "vod") return { ...base, content_type: "vod" };
      return {
        ...base,
        content_type: "series",
        series_id: copy.itemId,
        series_name: title.name,
        scope: { mode: "episodes", episode_ids: episodes },
      };
    });
    batch.mutate(selections, {
      onSuccess: (result) => {
        const skipped = (result.skipped ?? []).reduce((sum, item) => sum + (item.count ?? 0), 0);
        const errors = result.errors?.length ?? 0;
        const text = [
          tn(result.added, "{n} file added to the cart", "{n} files added to the cart"),
          skipped > 0 && tn(skipped, "{n} already there", "{n} already there"),
          errors > 0 && tn(errors, "{n} title failed", "{n} titles failed"),
        ]
          .filter(Boolean)
          .join(", ");
        if (errors > 0) toast.error(text);
        else toast.success(text);
        onDone();
      },
      onError: (error) => toast.error(errorText(error, t("The selection could not be added."))),
    });
  };

  return (
    <Panel
      onClose={onClose}
      title={t("Review your selection")}
      sub={t("Choose a source where there are several, and which episodes to get.")}
      footer={
        <>
          <span className="mr-auto text-muted-foreground">{joinNames(parts)}</span>
          <Button variant="outline" onClick={onClose}>
            {t("Cancel")}
          </Button>
          <Button disabled={batch.isPending || waiting || incomplete || total === 0} onClick={submit}>
            {waiting ? t("Counting episodes") : tn(total, "Add {n} file", "Add {n} files")}
          </Button>
        </>
      }
    >
      <ul className="border-b">
        {rows.map(({ title, choice, copy, list, seasons, missing, partly, files }) => {
          const name = shortName(title.name);
          const several = title.variants.length > 1;
          let sub = t("Series");
          if (title.type === "vod") sub = title.downloaded ? t("Movie, already downloaded") : t("Movie");
          else if (list.data) {
            sub = missing === 0 && files === 0 ? t("Nothing left to add") : tn(files, "{n} episode", "{n} episodes");
          }
          if (!several) sub = t("{what}, from {source}", { what: sub, source: copy.sourceName });
          return (
            <li key={title.key} className="flex gap-4 border-t py-4">
              <Poster src={title.icon} type={title.type} className="h-21 w-14 rounded-md" />
              <div className="min-w-0 flex-1">
                <div className="flex items-start justify-between gap-2">
                  <div className="min-w-0">
                    <div className="font-semibold break-words">{name}</div>
                    <div className="text-sm text-muted-foreground">{sub}</div>
                  </div>
                  <Button
                    variant="ghost"
                    size="icon"
                    className="-mt-2"
                    aria-label={t("Remove {name}", { name })}
                    onClick={() => onRemove(title.key)}
                  >
                    <X aria-hidden />
                  </Button>
                </div>
                {(several || title.type === "series") && (
                  <div className="mt-1.5 flex flex-wrap gap-2.5">
                    {several && (
                      <NativeSelect
                        aria-label={t("Source of {name}", { name })}
                        className="flex-[1_1_160px]"
                        value={choice.copy}
                        onChange={(event) =>
                          change(title, { copy: Number(event.target.value), seasons: [] })
                        }
                      >
                        {title.variants.map((variant, index) => (
                          <option key={index} value={index}>
                            {[variant.sourceName, variantText(variant, title)].filter(Boolean).join(", ")}
                          </option>
                        ))}
                      </NativeSelect>
                    )}
                    {title.type === "series" && (
                      <NativeSelect
                        aria-label={t("Episodes of {name}", { name })}
                        className="flex-[1_1_160px]"
                        value={!partly && choice.scope === "all" ? "missing" : choice.scope}
                        onChange={(event) => change(title, { scope: event.target.value as Choice["scope"], seasons: [] })}
                      >
                        <option value="missing">
                          {!partly
                            ? t("Every episode")
                            : missing > 0
                              ? tn(missing, "The {n} missing", "The {n} missing")
                              : t("None missing")}
                        </option>
                        {partly && <option value="all">{t("Every episode")}</option>}
                        <option value="seasons">{t("Some seasons")}</option>
                      </NativeSelect>
                    )}
                  </div>
                )}
                {choice.scope === "seasons" && (
                  <div className="mt-2 flex flex-wrap gap-x-4.5">
                    {seasons.map(({ number, total: size, missing: left }) => (
                      <CheckRow
                        key={number}
                        bordered={false}
                        title={
                          left.length < size
                            ? tn(left.length, "Season {season} ({n} missing)", "Season {season} ({n} missing)", {
                                season: number,
                              })
                            : `${t("Season {season}", { season: number })} (${size})`
                        }
                        checked={choice.seasons.includes(number)}
                        disabled={left.length === 0}
                        onChange={(on) =>
                          change(title, {
                            seasons: on
                              ? [...choice.seasons, number]
                              : choice.seasons.filter((item) => item !== number),
                          })
                        }
                      />
                    ))}
                  </div>
                )}
                {title.type === "series" && list.isError && (
                  <p role="alert" className="mt-2 text-destructive">
                    {t("This source did not send its episode list. Pick another one or remove the series.")}
                  </p>
                )}
              </div>
            </li>
          );
        })}
      </ul>
    </Panel>
  );
}
