import { useMemo, useState } from "react";
import { Check, ChevronDown, TriangleAlert } from "lucide-react";
import { toast } from "sonner";

import { useClearLogs, useLogCounts, useLogs } from "@/api/hooks/logs";
import { useOptions, useUpdateOptions } from "@/api/hooks/sources";
import type { LogCategory, LogEntry, LogLevel } from "@/api/types";
import { PageHeader } from "@/components/common/PageHeader";
import { Segmented } from "@/components/common/Segmented";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { dayKey, dayLabel, errorText, formatClock, formatCount } from "@/lib/format";
import { cn } from "@/lib/utils";

type Area = LogCategory | "";

const AREAS: { value: LogCategory; label: string }[] = [
  { value: "cache", label: "Refresh" },
  { value: "cart", label: "Cart" },
  { value: "monitor", label: "Monitor" },
  { value: "settings", label: "Settings" },
  { value: "integrations", label: "Integrations" },
  { value: "players", label: "Players" },
  { value: "system", label: "System" },
];
const RETENTION_DAYS = [7, 30, 90, 365];

function areaLabel(area: string): string {
  return AREAS.find((item) => item.value === area)?.label ?? area;
}

function factLabel(key: string): string {
  const text = key.replace(/_/g, " ");
  return text.charAt(0).toUpperCase() + text.slice(1);
}

function factValue(value: unknown): string {
  if (value === null || value === undefined || value === "") return "None";
  if (typeof value === "boolean") return value ? "Yes" : "No";
  if (typeof value === "number") return formatCount(value);
  if (Array.isArray(value)) return value.length > 0 ? value.map(factValue).join(", ") : "None";
  if (typeof value === "object") {
    return Object.entries(value)
      .map(([key, item]) => `${factLabel(key)}: ${factValue(item)}`)
      .join(", ");
  }
  return String(value);
}

function LogRow({ entry, showArea }: { entry: LogEntry; showArea: boolean }) {
  const [open, setOpen] = useState(false);
  const { details } = entry;
  const facts: [string, unknown][] =
    details && typeof details === "object"
      ? Object.entries(details)
      : details
        ? [["details", details]]
        : [];
  const serious = entry.level === "error" || entry.level === "warning";
  const line = (
    <>
      <time dateTime={entry.timestamp} className="w-[66px] shrink-0 text-muted-foreground tabular-nums">
        {formatClock(entry.timestamp, true)}
      </time>
      {serious ? (
        <TriangleAlert
          className={cn("size-[17px] shrink-0", entry.level === "error" ? "text-destructive" : "text-live")}
          aria-hidden
        />
      ) : (
        <Check className="size-[17px] shrink-0 text-success" aria-hidden />
      )}
      <span className="min-w-0 flex-1 break-words">
        {serious && (
          <strong className={cn("font-semibold", entry.level === "error" ? "text-destructive" : "text-live")}>
            {entry.level === "error" ? "Error. " : "Warning. "}
          </strong>
        )}
        {entry.message}
        {showArea && <span className="block text-sm text-muted-foreground">{areaLabel(entry.category)}</span>}
      </span>
    </>
  );
  const rowClass = "flex min-h-14 w-full items-center gap-3 py-2 text-left md:gap-4.5";
  if (facts.length === 0) return <li className={cn("border-t", rowClass)}>{line}</li>;
  return (
    <li className="border-t">
      <button type="button" aria-expanded={open} onClick={() => setOpen(!open)} className={rowClass}>
        {line}
        <ChevronDown
          className={cn("mr-3 size-[18px] shrink-0 text-muted-foreground transition-transform", open && "rotate-180")}
          aria-hidden
        />
      </button>
      {open && (
        <dl className="grid grid-cols-[minmax(0,auto)_minmax(0,1fr)] gap-x-6 gap-y-1.5 pb-4 text-sm md:pl-[126px]">
          {facts.map(([key, value]) => (
            <div key={key} className="contents">
              <dt className="text-muted-foreground">{factLabel(key)}</dt>
              <dd className="break-words">{factValue(value)}</dd>
            </div>
          ))}
        </dl>
      )}
    </li>
  );
}

function ClearLogs({ area }: { area: Area }) {
  const [asking, setAsking] = useState(false);
  const clear = useClearLogs();
  const run = (category?: LogCategory) =>
    clear.mutate(category, {
      onSuccess: () => setAsking(false),
      onError: (error) => toast.error(errorText(error, "The logs could not be deleted.")),
    });
  if (!asking) {
    return (
      <Button variant="destructive" className="ml-auto" onClick={() => setAsking(true)}>
        Clear logs
      </Button>
    );
  }
  return (
    <span className="ml-auto flex flex-wrap items-center justify-end gap-2.5">
      <span role="alert">
        {area ? `Delete the ${areaLabel(area).toLowerCase()} logs, or everything?` : "Delete the logs of every area?"}
      </span>
      <Button variant="outline" autoFocus onClick={() => setAsking(false)}>
        Keep them
      </Button>
      {area && (
        <Button variant="destructive" disabled={clear.isPending} onClick={() => run(area)}>
          This area
        </Button>
      )}
      <Button variant="danger" disabled={clear.isPending} onClick={() => run()}>
        All areas
      </Button>
    </span>
  );
}

export default function LogsPage() {
  const [area, setArea] = useState<Area>("");
  const [level, setLevel] = useState<LogLevel | "">("");
  const counts = useLogCounts();
  const logs = useLogs({ category: area, level });
  const options = useOptions();
  const updateOptions = useUpdateOptions();

  const days = useMemo(() => {
    const grouped = new Map<string, LogEntry[]>();
    for (const entry of logs.data?.pages.flat() ?? []) {
      const key = dayKey(entry.timestamp);
      grouped.set(key, [...(grouped.get(key) ?? []), entry]);
    }
    return [...grouped.values()];
  }, [logs.data]);

  const retention = Number(options.data?.log_retention_days ?? 30);
  const retentionChoices = RETENTION_DAYS.includes(retention)
    ? RETENTION_DAYS
    : [...RETENTION_DAYS, retention].sort((a, b) => a - b);

  return (
    <>
      <PageHeader title="Logs" sub="What XtreamFilter did, newest first. Updates every 10 seconds." />
      <div className="flex flex-wrap items-center justify-between gap-x-6 gap-y-3">
        <Segmented<Area>
          label="Area"
          value={area}
          onChange={setArea}
          options={[
            { value: "", label: "All" },
            ...AREAS.map((item) => ({
              value: item.value,
              label: counts.data ? `${item.label} ${formatCount(counts.data[item.value])}` : item.label,
            })),
          ]}
        />
        <div className="flex flex-wrap items-center gap-2.5">
          <NativeSelect
            aria-label="Level"
            value={level}
            onChange={(event) => setLevel(event.target.value as LogLevel | "")}
          >
            <option value="">Every level</option>
            <option value="info">Information</option>
            <option value="warning">Warnings</option>
            <option value="error">Errors</option>
          </NativeSelect>
          <label className="flex items-center gap-2.5 text-muted-foreground">
            Keep for
            <NativeSelect
              value={retention}
              disabled={!options.data || updateOptions.isPending}
              onChange={(event) =>
                updateOptions.mutate(
                  { log_retention_days: Number(event.target.value) },
                  { onError: (error) => toast.error(errorText(error)) },
                )
              }
            >
              {retentionChoices.map((days) => (
                <option key={days} value={days}>
                  {days} days
                </option>
              ))}
            </NativeSelect>
          </label>
        </div>
      </div>

      {logs.isError ? (
        <Problem error={logs.error} onRetry={() => void logs.refetch()} />
      ) : !logs.data ? (
        <Loading />
      ) : days.length === 0 ? (
        level ? (
          <Empty title="Nothing at this level" sub="That's usually good news." />
        ) : (
          <Empty title="Nothing logged yet" sub="Everything XtreamFilter does shows up here." />
        )
      ) : (
        days.map((entries) => (
          <section key={dayKey(entries[0].timestamp)}>
            <h2 className="pb-2.5 text-[17px] font-semibold">{dayLabel(entries[0].timestamp)}</h2>
            <ul>
              {entries.map((entry) => (
                <LogRow key={entry.id} entry={entry} showArea={area === ""} />
              ))}
            </ul>
          </section>
        ))
      )}

      <div className="flex flex-wrap items-center justify-between gap-3">
        {logs.hasNextPage && (
          <Button variant="outline" onClick={() => void logs.fetchNextPage()} disabled={logs.isFetchingNextPage}>
            {logs.isFetchingNextPage ? "Loading" : "Load older entries"}
          </Button>
        )}
        {days.length > 0 && <ClearLogs area={area} />}
      </div>
    </>
  );
}
