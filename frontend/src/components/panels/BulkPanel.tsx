import { useState } from "react";
import { useQueries } from "@tanstack/react-query";
import { X } from "lucide-react";
import { toast } from "sonner";

import { seriesEpisodesQuery, useBatchCart } from "@/api/hooks/browse";
import type { BatchSelection } from "@/api/types";
import { CheckRow } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { Poster } from "@/components/common/Poster";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { errorText, plural } from "@/lib/format";
import { shortName, variantText, type Title } from "@/lib/titles";

interface Choice {
  copy: number;
  /** null means every episode. */
  seasons: string[] | null;
}

const DEFAULT: Choice = { copy: 0, seasons: null };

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
    const seasons = Object.entries(lists[index].data?.seasons ?? {});
    const files =
      title.type === "vod"
        ? 1
        : seasons
            .filter(([number]) => choice.seasons === null || choice.seasons.includes(number))
            .reduce((sum, [, episodes]) => sum + episodes.length, 0);
    return { title, choice, copy: copyOf(title), list: lists[index], seasons, files };
  });

  const movies = titles.filter((title) => title.type === "vod").length;
  const series = titles.length - movies;
  const summary = [movies > 0 && plural(movies, "movie"), series > 0 && plural(series, "series", "series")]
    .filter(Boolean)
    .join(" and ");
  const total = rows.reduce((sum, row) => sum + row.files, 0);
  const waiting = rows.some((row) => row.title.type === "series" && row.list.isLoading);
  const incomplete = rows.some((row) => row.title.type === "series" && row.choice.seasons?.length === 0);

  const submit = () => {
    const selections = rows.map(({ title, choice, copy }): BatchSelection => {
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
        scope: choice.seasons ? { mode: "seasons", seasons: choice.seasons } : { mode: "all" },
      };
    });
    batch.mutate(selections, {
      onSuccess: (result) => {
        const skipped = (result.skipped ?? []).reduce((sum, item) => sum + (item.count ?? 0), 0);
        const errors = result.errors?.length ?? 0;
        const text = [
          `${plural(result.added, "file")} added to the cart`,
          skipped > 0 && `${skipped} already there`,
          errors > 0 && `${plural(errors, "title")} failed`,
        ]
          .filter(Boolean)
          .join(", ");
        if (errors > 0) toast.error(text);
        else toast.success(text);
        onDone();
      },
      onError: (error) => toast.error(errorText(error, "The selection could not be added.")),
    });
  };

  return (
    <Panel
      onClose={onClose}
      title="Review your selection"
      sub="Choose a source where there are several, and which episodes to get."
      footer={
        <>
          <span className="mr-auto text-muted-foreground">{summary}</span>
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button disabled={batch.isPending || waiting || incomplete || total === 0} onClick={submit}>
            {waiting ? "Counting episodes" : `Add ${plural(total, "file")}`}
          </Button>
        </>
      }
    >
      <ul className="border-b">
        {rows.map(({ title, choice, copy, list, seasons, files }) => {
          const name = shortName(title.name);
          const several = title.variants.length > 1;
          let sub = title.type === "vod" ? "Movie" : list.isLoading ? "Series" : plural(files, "episode");
          if (!several) sub += `, from ${copy.sourceName}`;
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
                    aria-label={`Remove ${name}`}
                    onClick={() => onRemove(title.key)}
                  >
                    <X aria-hidden />
                  </Button>
                </div>
                {(several || title.type === "series") && (
                  <div className="mt-1.5 flex flex-wrap gap-2.5">
                    {several && (
                      <NativeSelect
                        aria-label={`Source of ${name}`}
                        className="flex-[1_1_160px]"
                        value={choice.copy}
                        onChange={(event) =>
                          change(title, { copy: Number(event.target.value), seasons: choice.seasons && [] })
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
                        aria-label={`Episodes of ${name}`}
                        className="flex-[1_1_160px]"
                        value={choice.seasons ? "seasons" : "all"}
                        onChange={(event) => change(title, { seasons: event.target.value === "all" ? null : [] })}
                      >
                        <option value="all">Every episode</option>
                        <option value="seasons">Some seasons</option>
                      </NativeSelect>
                    )}
                  </div>
                )}
                {choice.seasons && (
                  <div className="mt-2 flex flex-wrap gap-x-4.5">
                    {seasons.map(([number, episodes]) => (
                      <CheckRow
                        key={number}
                        bordered={false}
                        title={`Season ${number} (${episodes.length})`}
                        checked={choice.seasons?.includes(number) ?? false}
                        onChange={(on) =>
                          change(title, {
                            seasons: on
                              ? [...(choice.seasons ?? []), number]
                              : (choice.seasons ?? []).filter((item) => item !== number),
                          })
                        }
                      />
                    ))}
                  </div>
                )}
                {title.type === "series" && list.isError && (
                  <p role="alert" className="mt-2 text-destructive">
                    This source did not send its episode list. Pick another one or remove the series.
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
