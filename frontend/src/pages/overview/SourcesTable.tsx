import type { ReactNode } from "react";
import { Check, Clock, LoaderCircle, Minus, TriangleAlert } from "lucide-react";
import { Link } from "react-router-dom";

import type { CacheStatusResponse, RefreshSourceResult, Source, SourceUserInfo } from "@/api/types";
import { Placeholder } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { phrase, t, tn } from "@/i18n";
import { CONTENT_TYPES } from "@/lib/contentTypes";
import { describeExpiry, formatCount } from "@/lib/format";
import { useIsPhone } from "@/lib/useIsPhone";
import { cn } from "@/lib/utils";

import { failureReason, whenRefreshed } from "./refreshText";

const COLUMNS = [
  { key: "live_streams", label: phrase("Live"), dot: CONTENT_TYPES.live.dot },
  { key: "vod_streams", label: phrase("Movies"), dot: CONTENT_TYPES.vod.dot },
  { key: "series", label: phrase("Series"), dot: CONTENT_TYPES.series.dot },
] as const;

export type Subscriptions = Record<string, { user_info: SourceUserInfo } | null>;

function StateIcon({
  source,
  failed,
  loaded,
  pending,
}: {
  source: Source;
  failed: boolean;
  loaded: boolean;
  pending: boolean;
}) {
  const className = "size-[18px] shrink-0";
  if (source.enabled === false) return <Minus className={cn(className, "text-muted-foreground")} aria-label={t("Off")} />;
  if (pending) return <LoaderCircle className={cn(className, "animate-spin text-muted-foreground")} aria-label={t("Checking")} />;
  if (failed) return <TriangleAlert className={cn(className, "text-destructive")} aria-label={t("Problem")} />;
  if (!loaded) return <Clock className={cn(className, "text-muted-foreground")} aria-label={t("Not fetched yet")} />;
  return <Check className={cn(className, "text-success")} aria-label={t("Working")} />;
}

interface SourcesTableProps {
  sources: Source[];
  status?: CacheStatusResponse;
  statusPending: boolean;
  subscriptions?: Subscriptions;
  subscriptionsPending: boolean;
  /** Results of failing sources by id; when set, per-type freshness replaces the subscription. */
  failures: Record<string, RefreshSourceResult>;
  onEdit: (source: Source) => void;
}

export function SourcesTable({
  sources,
  status,
  statusPending,
  subscriptions,
  subscriptionsPending,
  failures,
  onEdit,
}: SourcesTableProps) {
  const phone = useIsPhone();
  const troubled = Object.keys(failures).length > 0;

  const subscription = (source: Source): { label: string; detail: string; urgent: boolean } => {
    if (source.enabled === false) return { label: t("Turned off"), detail: t("Its titles are hidden"), urgent: false };
    if (subscriptionsPending) return { label: t("Checking"), detail: t("Asking the provider"), urgent: false };
    if (subscriptions && !subscriptions[source.id]) {
      return { label: t("Not available"), detail: t("The source did not give its account"), urgent: false };
    }
    return (
      describeExpiry(subscriptions?.[source.id]?.user_info.exp_date) ?? {
        label: t("Not reported"),
        detail: t("No end date received"),
        urgent: false,
      }
    );
  };

  const freshness = (source: Source, key: string): ReactNode => {
    const step = failures[source.id]?.steps?.find((item) => item.key === key);
    if (step?.status !== "failed") return <span className="text-muted-foreground">{t("Up to date")}</span>;
    return <span className="text-destructive">{step.preserved_existing ? t("Older copy kept") : t("Missing")}</span>;
  };

  if (phone) {
    return (
      <ul className="border-b">
        {sources.map((source) => {
          const counts = status?.sources[source.id]?.titles;
          const total = COLUMNS.reduce((sum, column) => sum + (counts?.[column.key] ?? 0), 0);
          const state = subscription(source);
          const failed = source.id in failures;
          return (
            <li key={source.id} className="border-t">
              <button
                type="button"
                onClick={() => onEdit(source)}
                aria-label={t("Edit {name}", { name: source.name })}
                className="flex min-h-[60px] w-full items-center gap-3 text-left"
              >
                <StateIcon
                  source={source}
                  failed={failed}
                  loaded={Boolean(status?.sources[source.id]?.last_refresh)}
                  pending={statusPending}
                />
                <span className="min-w-0 flex-1">
                  <span className="block truncate font-semibold">{source.name}</span>
                  <span className={cn("block text-sm", failed ? "text-destructive" : "text-muted-foreground")}>
                    {statusPending ? (
                      <Placeholder width={6} />
                    ) : failed ? (
                      failureReason(failures[source.id])
                    ) : (
                      tn(total, "{n} title", "{n} titles")
                    )}
                  </span>
                </span>
                <span className={cn("shrink-0 text-sm", state.urgent && "text-destructive")}>{state.label}</span>
              </button>
            </li>
          );
        })}
      </ul>
    );
  }

  return (
    <div className="overflow-x-auto">
      <table className="w-full text-left tabular-nums">
        <thead className="text-sm text-muted-foreground">
          <tr>
            <th className="py-2.5 pl-3 font-medium">{t("Source")}</th>
            {COLUMNS.map((column) => (
              <th key={column.key} className={cn("px-3 py-2.5 font-medium", !troubled && "text-right")}>
                {t(column.label)}
              </th>
            ))}
            {!troubled && <th className="py-2.5 pr-3 pl-9 font-medium">{t("Subscription")}</th>}
            <th className="w-px">
              <span className="sr-only">{t("Actions")}</span>
            </th>
          </tr>
        </thead>
        <tbody>
          {sources.map((source) => {
            const counts = status?.sources[source.id]?.titles;
            const lastRefresh = status?.sources[source.id]?.last_refresh;
            const failed = source.id in failures;
            const state = subscription(source);
            return (
              <tr key={source.id} className={cn("border-t", source.enabled === false && "text-muted-foreground")}>
                <th scope="row" className="py-3.5 pl-3 font-normal">
                  <span className="flex items-center gap-3">
                    <StateIcon source={source} failed={failed} loaded={Boolean(lastRefresh)} pending={statusPending} />
                    <span className="min-w-0">
                      <span className="block font-semibold">{source.name}</span>
                      <span className="block max-w-[32ch] text-sm text-muted-foreground">
                        {!troubled
                          ? source.route
                            ? `/${source.route}`
                            : t("No address of its own")
                          : failed
                            ? failureReason(failures[source.id])
                            : lastRefresh
                              ? t("Refreshed {when}", { when: whenRefreshed(lastRefresh) })
                              : t("Not refreshed yet")}
                      </span>
                    </span>
                  </span>
                </th>
                {COLUMNS.map((column) => (
                  <td key={column.key} className={cn("px-3", !troubled && "text-right")}>
                    <span className="block">
                      {statusPending ? <Placeholder width={3} /> : formatCount(counts?.[column.key])}
                    </span>
                    {troubled && source.enabled !== false && (
                      <span className="block text-sm">{freshness(source, column.key)}</span>
                    )}
                  </td>
                ))}
                {!troubled && (
                  <td className="py-3 pr-3 pl-9">
                    <span className={cn("block", state.urgent && "text-destructive")}>{state.label}</span>
                    <span className="block text-sm text-muted-foreground">{state.detail}</span>
                  </td>
                )}
                <td className="py-3 pr-3">
                  <span className="flex justify-end gap-2">
                    <Button variant="outline" onClick={() => onEdit(source)} aria-label={t("Edit {name}", { name: source.name })}>
                      {t("Edit")}
                    </Button>
                    <Button variant="outline" asChild>
                      <Link to={`/filters?source=${encodeURIComponent(source.id)}`} aria-label={t("Filters of {name}", { name: source.name })}>
                        {t("Filters")}
                      </Link>
                    </Button>
                  </span>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
