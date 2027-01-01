import { useMemo, useState } from "react";
import { ChevronDown, Search } from "lucide-react";
import { Link } from "react-router-dom";

import { HISTORY_PAGE_SIZE, useDownloadHistory } from "@/api/hooks/history";
import { useSources } from "@/api/hooks/sources";
import type { HistoryItem } from "@/api/types";
import { PageHeader } from "@/components/common/PageHeader";
import { Pager } from "@/components/common/Pager";
import { Poster } from "@/components/common/Poster";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { Input, NativeSelect } from "@/components/ui/input";
import { t, tn } from "@/i18n";
import { dayKey, dayLabel, episodeText, formatBytes, formatClock } from "@/lib/format";
import { useDebounced } from "@/lib/useDebounced";
import { cn } from "@/lib/utils";

/** One line of the list: a movie, or the episodes of a season saved the same day. */
interface Entry {
  key: string;
  files: HistoryItem[];
}

interface Day {
  key: string;
  label: string;
  entries: Entry[];
}

function groupByDay(items: HistoryItem[]): Day[] {
  const days: Day[] = [];
  for (const item of items) {
    const key = dayKey(item.completed_at);
    let day = days.find((entry) => entry.key === key);
    if (!day) {
      day = { key, label: dayLabel(item.completed_at), entries: [] };
      days.push(day);
    }
    const entryKey =
      item.content_type === "series"
        ? `${item.source_id}|${item.series_name || item.name}|${item.season}`
        : `file|${item.id}`;
    const entry = day.entries.find((other) => other.key === entryKey);
    if (entry) entry.files.push(item);
    else day.entries.push({ key: entryKey, files: [item] });
  }
  return days;
}

const sizeOf = (files: HistoryItem[]) => files.reduce((sum, file) => sum + (file.file_size ?? 0), 0);

function DownloadRow({ files }: { files: HistoryItem[] }) {
  const [open, setOpen] = useState(false);
  const first = files[0];
  const series = first.content_type === "series";
  let sub = t("Movie");
  if (series) {
    sub =
      files.length === 1
        ? episodeText(first.season, first.episode_num, first.episode_title)
        : `${episodeText(first.season)}, ${tn(files.length, "{n} episode", "{n} episodes")}`;
  }
  const size = sizeOf(files);
  return (
    <li className="border-t">
      <button
        type="button"
        aria-expanded={open}
        onClick={() => setOpen(!open)}
        className="flex min-h-[100px] w-full items-center gap-4 py-3.5 text-left md:gap-5"
      >
        <Poster src={first.icon} type={first.content_type} className="h-[72px] w-12 rounded-md" />
        <span className="min-w-0 flex-1">
          <span className="block text-base font-semibold break-words">
            {(series && first.series_name) || first.name || t("Unnamed file")}
          </span>
          <span className="block text-sm text-muted-foreground">{sub}</span>
          <span className="block text-sm text-muted-foreground md:hidden">
            {[first.source_name, size > 0 && formatBytes(size)].filter(Boolean).join(", ")}
          </span>
        </span>
        <span className="hidden w-32 truncate text-muted-foreground md:block">{first.source_name}</span>
        <span className="hidden w-20 text-right tabular-nums md:block">{size > 0 ? formatBytes(size) : ""}</span>
        <span className="hidden w-14 text-right text-muted-foreground tabular-nums md:block">
          {formatClock(first.completed_at)}
        </span>
        <span className="grid w-11 place-items-center">
          <ChevronDown
            className={cn("size-[18px] text-muted-foreground transition-transform", open && "rotate-180")}
            aria-hidden
          />
        </span>
      </button>
      {open && (
        <ul className="flex flex-col gap-1.5 pb-4 md:pl-17">
          {files.map((file) => (
            <li key={file.id} className="flex flex-wrap justify-between gap-x-6">
              <code className="min-w-0 font-mono text-[13px] break-all text-soft">
                {file.file_path || t("The location was not recorded")}
              </code>
              <span className="text-sm text-muted-foreground tabular-nums">
                {file.file_size ? formatBytes(file.file_size) : ""}
              </span>
            </li>
          ))}
        </ul>
      )}
    </li>
  );
}

export default function DownloadsPage() {
  const [search, setSearch] = useState("");
  const [type, setType] = useState("");
  const [source, setSource] = useState("");
  const [page, setPage] = useState(1);
  const query = useDebounced(search.trim());
  const history = useDownloadHistory({ page, type, source, search: query });
  const sources = useSources();

  const total = history.data?.total ?? 0;
  const pages = Math.max(1, Math.ceil(total / HISTORY_PAGE_SIZE));
  const days = useMemo(() => groupByDay(history.data?.items ?? []), [history.data]);
  const narrowed = Boolean(query || type || source);
  const from = (page - 1) * HISTORY_PAGE_SIZE;

  let title = t("Downloads");
  if (history.data && narrowed) title = tn(total, "{n} matching file", "{n} matching files");
  else if (history.data) title = total > 0 ? tn(total, "{n} download", "{n} downloads") : t("No downloads yet");

  return (
    <>
      <PageHeader title={title} sub={t("Every movie and episode saved to your library.")} />
      <div className="flex flex-wrap gap-2.5">
        <label className="relative flex-[1_1_280px] max-md:basis-full">
          <Search
            className="pointer-events-none absolute top-1/2 left-3.5 size-[18px] -translate-y-1/2 text-muted-foreground"
            aria-hidden
          />
          <Input
            type="search"
            aria-label={t("Search your downloads")}
            placeholder={t("Search your downloads")}
            className="pl-10.5"
            value={search}
            onChange={(event) => {
              setSearch(event.target.value);
              setPage(1);
            }}
          />
        </label>
        <NativeSelect
          aria-label={t("Type")}
          className="max-md:flex-1"
          value={type}
          onChange={(event) => {
            setType(event.target.value);
            setPage(1);
          }}
        >
          <option value="">{t("Movies and series")}</option>
          <option value="vod">{t("Movies")}</option>
          <option value="series">{t("Series")}</option>
        </NativeSelect>
        <NativeSelect
          aria-label={t("Source")}
          className="max-md:flex-1"
          value={source}
          onChange={(event) => {
            setSource(event.target.value);
            setPage(1);
          }}
        >
          <option value="">{t("Every source")}</option>
          {(sources.data?.sources ?? []).map((item) => (
            <option key={item.id} value={item.id}>
              {item.name}
            </option>
          ))}
        </NativeSelect>
      </div>

      {history.isError ? (
        <Problem error={history.error} onRetry={() => void history.refetch()} />
      ) : !history.data ? (
        <Loading />
      ) : total === 0 ? (
        narrowed ? (
          <Empty title={t("No download matches")} sub={t("Try another name, or show every type and source.")}>
            <Button
              variant="outline"
              onClick={() => {
                setSearch("");
                setType("");
                setSource("");
                setPage(1);
              }}
            >
              {t("Show every download")}
            </Button>
          </Empty>
        ) : (
          <Empty title={t("Nothing here yet")} sub={t("Files appear here once they are saved to your library.")}>
            <Button asChild>
              <Link to="/browse">{t("Browse the catalogue")}</Link>
            </Button>
          </Empty>
        )
      ) : (
        <>
          {days.map((day) => {
            const size = sizeOf(day.entries.flatMap((entry) => entry.files));
            return (
              <section key={day.key} aria-label={day.label}>
                <div className="flex items-baseline justify-between gap-4 pb-2.5">
                  <h2 className="text-[17px] font-semibold">{day.label}</h2>
                  <span className="text-muted-foreground tabular-nums">{size > 0 ? formatBytes(size) : ""}</span>
                </div>
                <ul className="wide:grid wide:grid-cols-2 wide:items-start wide:gap-x-14">
                  {day.entries.map((entry) => (
                    <DownloadRow key={entry.key} files={entry.files} />
                  ))}
                </ul>
              </section>
            );
          })}
          <nav aria-label={t("Pages")} className="flex flex-wrap items-center justify-between gap-3">
            <span className="text-muted-foreground tabular-nums">
              {tn(total, "{from} to {to} of {n} file", "{from} to {to} of {n} files", {
                from: from + 1,
                to: Math.min(from + HISTORY_PAGE_SIZE, total),
              })}
            </span>
            {pages > 1 && (
              <Pager
                page={page}
                pages={pages}
                onPage={(next) => {
                  setPage(next);
                  window.scrollTo(0, 0);
                }}
              />
            )}
          </nav>
        </>
      )}
    </>
  );
}
