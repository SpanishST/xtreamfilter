import { useState } from "react";
import { Binoculars, ChevronDown, ExternalLink, Play } from "lucide-react";
import { toast } from "sonner";

import {
  useBatchCart,
  useSeasonDetails,
  useSeriesEpisodesForCart,
  useSeriesFolder,
  useTitleDetails,
} from "@/api/hooks/browse";
import { useCart } from "@/api/hooks/cart";
import { useMonitoredSeries } from "@/api/hooks/monitor";
import type { SeriesEpisode } from "@/api/types";
import { Field } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { Poster } from "@/components/common/Poster";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input, NativeSelect } from "@/components/ui/input";
import { phrase, t, tn } from "@/i18n";
import { errorText, formatDate, formatRating, formatSpan } from "@/lib/format";
import {
  episodesInCart,
  findMonitor,
  monitorName,
  playTarget,
  shortName,
  tmdbUrl,
  variantText,
  type PlayTarget,
  type Title,
} from "@/lib/titles";
import { cn } from "@/lib/utils";

import { TitleCategories } from "./TitleCategories";
import { TitleDetails, TrailerLink } from "./TitleDetails";

type EpisodeState = "downloaded" | "cart" | "new" | "";

const STATE_TEXT = { downloaded: phrase("Downloaded"), cart: phrase("In the cart"), new: phrase("New") };

export function EpisodesPanel({
  title,
  onPlay,
  onMonitor,
  onClose,
}: {
  title: Title;
  onPlay: (target: PlayTarget) => void;
  onMonitor: () => void;
  onClose: () => void;
}) {
  const [choice, setChoice] = useState(0);
  const [typedFolder, setTypedFolder] = useState<string | null>(null);
  const [typedSeason, setTypedSeason] = useState<string | null>(null);
  const [picked, setPicked] = useState<Set<string>>(new Set());
  /** Episodes with their text shown. */
  const [unfolded, setUnfolded] = useState<Set<string>>(new Set());

  const variant = title.variants[choice] ?? title.variants[0];
  const episodes = useSeriesEpisodesForCart(variant.sourceId, variant.itemId);
  const details = useTitleDetails(title);
  const cart = useCart();
  const batch = useBatchCart();
  const monitored = useMonitoredSeries();
  const monitor = findMonitor(monitored.data?.series ?? [], title);

  const used = useSeriesFolder(variant.sourceId, variant.itemId);
  const folder = typedFolder ?? (monitor ? monitorName(monitor) : (used.data?.folder ?? title.name));
  const seasons = Object.entries(episodes.data?.seasons ?? {});
  const all = seasons.flatMap(([, list]) => list);

  const { waiting, isDownloaded } = episodesInCart(cart.data?.items ?? [], variant.sourceId);
  const known = new Set((monitor?.known_episodes ?? []).map((item) => `${item.season}|${item.episode_num}`));
  const stateOf = (season: string, episode: SeriesEpisode): EpisodeState => {
    if (isDownloaded(episode)) return "downloaded";
    if (waiting.has(String(episode.stream_id))) return "cart";
    // Without a reference list, nothing can be called new.
    return known.size > 0 && !known.has(`${season}|${episode.episode_num}`) ? "new" : "";
  };

  // Open on the season with something to get.
  const firstWith = (state: EpisodeState) =>
    seasons.find(([number, list]) => list.some((episode) => stateOf(number, episode) === state))?.[0];
  const season = typedSeason ?? firstWith("new") ?? firstWith("") ?? seasons[seasons.length - 1]?.[0] ?? "";
  const shown = episodes.data?.seasons[season] ?? [];
  const selectable = shown.filter((episode) => !waiting.has(String(episode.stream_id)));
  const wholeSeason = selectable.length > 0 && selectable.every((episode) => picked.has(String(episode.stream_id)));
  const downloaded = all.filter(isDownloaded).length;

  const texts = useSeasonDetails(details.data?.from_tmdb ? details.data.tmdb_id : null, season).data?.episodes ?? {};
  // A source that has more episodes than TMDB numbers them its own way.
  const sameNumbers = shown.every((episode) => String(episode.episode_num) in texts);
  const aboutOf = ({ about, episode_num: number }: SeriesEpisode) => {
    const text = sameNumbers ? texts[String(number)] : undefined;
    const plot = text?.plot || about?.plot || "";
    const released = formatDate(text?.released || about?.released);
    const minutes = text?.minutes || about?.minutes;
    return { plot, facts: [released, minutes ? formatSpan(minutes * 60) : ""].filter(Boolean).join(", ") };
  };

  const missing = all
    .filter((episode) => !isDownloaded(episode) && !waiting.has(String(episode.stream_id)))
    .map((episode) => String(episode.stream_id));
  const partly = missing.length < all.length;
  let addLabel = t("Add every episode");
  if (picked.size > 0) addLabel = tn(picked.size, "Add {n} episode", "Add {n} episodes");
  else if (partly && missing.length === 0) addLabel = t("Nothing left to add");
  else if (partly) addLabel = tn(missing.length, "Add the {n} missing", "Add the {n} missing");

  const unfold = (id: string) =>
    setUnfolded((previous) => {
      const next = new Set(previous);
      if (!next.delete(id)) next.add(id);
      return next;
    });

  const pick = (ids: string[], on: boolean) =>
    setPicked((previous) => {
      const next = new Set(previous);
      for (const id of ids) {
        if (on) next.add(id);
        else next.delete(id);
      }
      return next;
    });

  const submit = () => {
    const name = folder.trim() || title.name;
    batch.mutate(
      [
        {
          content_type: "series",
          source_id: variant.sourceId,
          stream_id: variant.itemId,
          series_id: variant.itemId,
          name,
          series_name: name,
          // The typed folder always wins. Without one, the server uses the folder this series already has.
          monitor_canonical: monitor || typedFolder !== null ? name : null,
          icon: variant.icon || title.icon,
          group: variant.group,
          scope: 
            picked.size > 0 || partly
              ? { mode: "episodes", episode_ids: picked.size > 0 ? [...picked] : missing }
              : { mode: "all" },
        },
      ],
      {
        onSuccess: (result) => {
          if (result.errors?.length) {
            toast.error(t("The source did not send its episode list. Try again."));
            return;
          }
          setPicked(new Set());
          toast.success(
            result.added > 0
              ? tn(result.added, "{n} episode added to the cart", "{n} episodes added to the cart")
              : t("Already in the cart"),
          );
        },
        onError: (error) => toast.error(errorText(error, t("The episodes could not be added."))),
      },
    );
  };

  const facts = [
    [t("Series"), title.year].filter(Boolean).join(", ") + ".",
    title.rating && t("Rated {rating}.", { rating: formatRating(title.rating) }),
  ];
  const link = tmdbUrl(title);

  return (
    <Panel
      wide
      onClose={onClose}
      title={shortName(title.name)}
      backdrop={details.data?.backdrop}
      media={<Poster src={title.icon} type="series" className="h-[126px] w-21 rounded-lg @2xl:h-45 @2xl:w-30" />}
      sub={
        <>
          <p>{facts.filter(Boolean).join(" ")}</p>
          {episodes.data && (
            <p className="mt-1">
              {downloaded > 0
                ? tn(all.length, "{done} of {n} episode downloaded", "{done} of {n} episodes downloaded", { done: downloaded })
                : tn(all.length, "{n} episode", "{n} episodes")}
              .
            </p>
          )}
          <div className="mt-1 flex flex-wrap gap-x-5">
            {link && (
              <a
                href={link}
                target="_blank"
                rel="noreferrer"
                className="inline-flex min-h-8 items-center gap-2 text-foreground underline underline-offset-4"
              >
                {t("See it on TMDB")}
                <ExternalLink className="size-3.5" aria-hidden />
              </a>
            )}
            {details.data?.trailer && (
              <TrailerLink
                video={details.data.trailer}
                className="inline-flex min-h-8 items-center gap-2 text-foreground underline underline-offset-4 [&_svg]:size-4"
              />
            )}
          </div>
        </>
      }
      footer={
        <>
          <Button variant="outline" className="mr-auto" disabled={!monitored.data} onClick={onMonitor}>
            <Binoculars aria-hidden />
            {monitor ? t("Edit monitoring") : t("Monitor series")}
          </Button>
          <Button disabled={(picked.size === 0 && missing.length === 0) || batch.isPending} onClick={submit}>
            {addLabel}
          </Button>
        </>
      }
    >
      <TitleDetails details={details.data} loading={details.isLoading} type="series" />

      <div className="grid gap-3.5 sm:grid-cols-2">
        <Field label={t("Source")}>
          {(id) => (
            <NativeSelect
              id={id}
              value={choice}
              disabled={title.variants.length === 1}
              onChange={(event) => {
                setChoice(Number(event.target.value));
                setTypedSeason(null);
                setPicked(new Set());
              }}
            >
              {title.variants.map((copy, index) => (
                <option key={`${copy.sourceId}|${copy.itemId}`} value={index}>
                  {[copy.sourceName, variantText(copy, title)].filter(Boolean).join(", ")}
                </option>
              ))}
            </NativeSelect>
          )}
        </Field>
        <Field label={t("Folder name")}>
          {(id) => <Input id={id} value={folder} onChange={(event) => setTypedFolder(event.target.value)} />}
        </Field>
      </div>

      {episodes.isLoading && <Loading label={t("Loading the episodes")} />}
      {episodes.isError && (
        <Problem error={t("This source did not send its episode list.")} onRetry={() => void episodes.refetch()} />
      )}
      {episodes.data && all.length === 0 && <Empty title={t("No episodes yet")} />}

      {shown.length > 0 && (
        <div>
          <div className="mb-3.5 flex flex-wrap items-center justify-between gap-2.5">
            <div role="group" aria-label={t("Season")} className="flex flex-wrap gap-1.5">
              {seasons.map(([number]) => (
                <button
                  key={number}
                  type="button"
                  aria-pressed={number === season}
                  onClick={() => setTypedSeason(number)}
                  className={cn(
                    "min-h-11 rounded-lg px-4 font-semibold",
                    number === season ? "bg-primary text-primary-foreground" : "bg-secondary hover:bg-border",
                  )}
                >
                  {number === "0" ? t("Specials") : t("Season {season}", { season: number })}
                </button>
              ))}
            </div>
            <Button
              variant="outline"
              disabled={selectable.length === 0}
              onClick={() => pick(selectable.map((episode) => String(episode.stream_id)), !wholeSeason)}
            >
              {wholeSeason ? t("Clear season") : t("Select season")}
            </Button>
          </div>
          <ul className="border-b">
            {shown.map((episode) => {
              const id = String(episode.stream_id);
              const state = stateOf(season, episode);
              const name = episode.title || t("Episode {episode}", { episode: String(episode.episode_num) });
              const about = aboutOf(episode);
              const open = unfolded.has(id);
              return (
                <li key={id} className="border-t">
                  <div className="flex min-h-13 items-center">
                    <label className="flex min-w-0 flex-1 cursor-pointer items-center gap-3.5 py-2">
                      <Checkbox
                        checked={picked.has(id)}
                        disabled={state === "cart"}
                        onCheckedChange={(on) => pick([id], on === true)}
                      />
                      <span className="w-5 shrink-0 text-muted-foreground tabular-nums">{episode.episode_num}</span>
                      <span className="min-w-0 flex-1 break-words">{name}</span>
                      <span
                        className={cn(
                          "shrink-0 text-sm text-muted-foreground",
                          state === "downloaded" && "text-success",
                          state === "new" && "text-series",
                        )}
                      >
                        {state && t(STATE_TEXT[state])}
                      </span>
                    </label>
                    {(about.plot || about.facts) && (
                      <Button
                        variant="ghost"
                        size="icon"
                        aria-expanded={open}
                        aria-label={t("About episode {episode}, {name}", { episode: String(episode.episode_num), name })}
                        onClick={() => unfold(id)}
                      >
                        <ChevronDown aria-hidden className={cn("transition-transform", open && "rotate-180")} />
                      </Button>
                    )}
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label={t("Play episode {episode}, {name}", { episode: String(episode.episode_num), name })}
                      onClick={() =>
                        onPlay({
                          ...playTarget(title, variant),
                          itemId: id,
                          ext: episode.container_extension || "mp4",
                          name: `${shortName(title.name)}, ${name}`,
                        })
                      }
                    >
                      <Play aria-hidden />
                    </Button>
                  </div>
                  {open && (
                    <div className="pb-3.5 pl-9 text-sm">
                      {about.plot && <p className="max-w-[70ch] whitespace-pre-line wrap-anywhere">{about.plot}</p>}
                      {about.facts && <p className="text-muted-foreground">{about.facts}</p>}
                    </div>
                  )}
                </li>
              );
            })}
          </ul>
        </div>
      )}

      {!title.key.startsWith("monitor|") && <TitleCategories title={title} variant={variant} />}
    </Panel>
  );
}
