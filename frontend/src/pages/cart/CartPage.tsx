import { useMemo, useState } from "react";
import { Check, RefreshCw, Settings2, TriangleAlert, X } from "lucide-react";
import { Link } from "react-router-dom";
import { toast } from "sonner";

import {
  useCart,
  useClearCart,
  useMoveCartItem,
  usePauseQueue,
  useRemoveCartItem,
  useResumeQueue,
  useRetryAll,
  useRetryCartItem,
  useStartDownloads,
} from "@/api/hooks/cart";
import { useDownloadDestinations } from "@/api/hooks/options";
import { useSources } from "@/api/hooks/sources";
import { useCartStatus } from "@/api/hooks/system";
import type { CartItem, CartStatus } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { PageHeader } from "@/components/common/PageHeader";
import { Poster } from "@/components/common/Poster";
import { Section } from "@/components/common/Section";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { t, tn } from "@/i18n";
import { serverText } from "@/i18n/server";
import { errorText, formatBytes } from "@/lib/format";
import { openingText } from "@/lib/schedule";
import { cn } from "@/lib/utils";

import { failureText, folderName, itemFolder, itemSub, itemTitle } from "./cartItems";
import { CurrentDownload } from "./CurrentDownload";
import { UpNext } from "./UpNext";

const PROBLEM_STATES = ["failed", "cancelled", "move_failed"];
/** Finished files shown before asking for the rest. */
const FINISHED_ROWS = 10;

function headline(
  status: CartStatus,
  waiting: number,
  problems: number,
  finished: number,
): { title: string; sub: string } {
  const opening = openingText(status);
  if (status.queue_paused && waiting > 0) return {
      title: t("Queue paused"),
      sub: t("Nothing downloads until you resume."),
    };
  if (status.is_running) {
    return {
      title: waiting > 0 ? t("Downloading 1 of {n}", { n: waiting }) : t("Finishing"),
      sub: opening
        ? t("The schedule opens again {when}. You started this one by hand.", { when: opening })
        : t("Files download one after the other."),
    };
  }
  if (status.moves.length > 0 && waiting === 0) {
    return { title: t("Finishing"), sub: t("Downloaded. Now copying it into its folder.") };
  }
  if (waiting > 0) {
    let sub = t("Downloads start in a moment. You can also start them now.");
    if (opening) sub = t("Downloads start {when}. You can also start them now.", { when: opening });
    else if (status.schedule_enabled && !status.in_download_window) sub = t("The schedule has no open day. Start by hand.");
    return { title: tn(waiting, "{n} file waiting", "{n} files waiting"), sub };
  }
  if (problems > 0) return {
      title: t("Nothing is waiting"),
      sub: tn(problems, "{n} file could not be saved.", "{n} files could not be saved."),
    };
  if (finished > 0) return {
      title: t("Nothing is waiting"),
      sub: t("Everything is downloaded. Find more in Browse."),
    };
  return { title: t("Your cart is empty"), sub: t("Nothing is waiting. Find something in Browse.") };
}

function ProblemRow({ item }: { item: CartItem }) {
  const retry = useRetryCartItem();
  const move = useMoveCartItem();
  const remove = useRemoveCartItem();
  const title = itemTitle(item);
  const moving = item.status === "move_failed";
  let reason = failureText(item.error);
  if (item.status === "cancelled") reason = t("You cancelled this download.");
  else if (moving) reason = `${t("Downloaded, but not moved into place.")} ${serverText(item.error ?? "")}`;
  const fail = (text: string) => (error: unknown) => toast.error(errorText(error, text));
  return (
    <li className="flex flex-wrap items-center gap-x-4 gap-y-2 border-t py-3">
      <Poster src={item.icon} type={item.content_type} className="h-[66px] w-11 rounded-[5px]" />
      <div className="flex min-w-0 flex-[1_1_180px] flex-wrap items-center gap-x-6 gap-y-1">
        <div className="min-w-0 flex-[1_1_180px]">
          <div className="font-semibold break-words">{title}</div>
          <div className="text-sm text-muted-foreground">{itemSub(item)}</div>
        </div>
        <div className="flex min-w-0 flex-[1.2_1_220px] items-start gap-2.5 text-destructive">
          <TriangleAlert className="mt-0.5 size-[18px] shrink-0" aria-hidden />
          <span className="min-w-0 break-words">{reason}</span>
        </div>
      </div>
      <div className="flex max-md:w-full max-md:justify-end">
        <Button
          variant="outline"
          disabled={retry.isPending || move.isPending}
          onClick={() =>
            moving
              ? move.mutate(item.id, { onError: fail(t("The file could not be moved.")) })
              : retry.mutate(item.id, { onError: fail(t("The download could not be tried again.")) })
          }
        >
          {moving ? t("Move again") : item.status === "cancelled" ? t("Download again") : t("Retry")}
        </Button>
        <Button
          variant="ghost"
          size="icon"
          aria-label={t("Remove {name}", { name: title })}
          onClick={() => remove.mutate(item.id, { onError: fail(t("The file could not be removed.")) })}
        >
          <X aria-hidden />
        </Button>
      </div>
    </li>
  );
}

function QueueButton({ status, waiting }: { status: CartStatus; waiting: number }) {
  const start = useStartDownloads();
  const pause = usePauseQueue();
  const resume = useResumeQueue();
  const onError = (error: unknown) => toast.error(errorText(error));
  if (status.queue_paused) {
    return (
      <Button disabled={resume.isPending} onClick={() => resume.mutate(undefined, { onError })}>
        {t("Resume queue")}
      </Button>
    );
  }
  if (status.is_running) {
    return (
      <Button disabled={pause.isPending} onClick={() => pause.mutate(undefined, { onError })}>
        {t("Pause queue")}
      </Button>
    );
  }
  if (waiting === 0) return null;
  return (
    <Button disabled={start.isPending} onClick={() => start.mutate(undefined, { onError })}>
      {t("Start downloads")}
    </Button>
  );
}

export default function CartPage() {
  const cart = useCart();
  const status = useCartStatus();
  const sources = useSources();
  const destinations = useDownloadDestinations();
  const clear = useClearCart();
  const retryAll = useRetryAll();
  const [allFinished, setAllFinished] = useState(false);

  const sourceNames = useMemo(
    () => Object.fromEntries((sources.data?.sources ?? []).map((source) => [source.id, source.name])),
    [sources.data],
  );

  if (cart.isError || status.isError) {
    return (
      <>
        <PageHeader title={t("Cart")} />
        <Problem
          error={cart.error ?? status.error}
          onRetry={() => {
            void cart.refetch();
            void status.refetch();
          }}
        />
      </>
    );
  }
  if (!cart.data || !status.data) {
    return (
      <>
        <PageHeader title={t("Cart")} />
        <Loading />
      </>
    );
  }

  const { items } = cart.data;
  // Several when a move is tried again during a download.
  const active = items.filter((item) => item.status === "downloading");
  const { moves } = status.data;
  const queued = items.filter((item) => item.status === "queued");
  const problems = items.filter((item) => PROBLEM_STATES.includes(item.status));
  const finished = items.filter((item) => item.status === "completed").reverse();
  const onlyMoves = !status.data.is_running && moves.length > 0;
  const waiting = queued.length + (active.length > 0 && !onlyMoves ? 1 : 0);
  const text = headline(status.data, waiting, problems.length, finished.length);

  const busy = waiting + active.length + problems.length > 0;
  const split = busy && finished.length > 0;

  const tryAll = () =>
    retryAll.mutate(undefined, {
      onSuccess: ({ failed }) => failed > 0 && toast.error(tn(failed, "{n} file could not be moved.", "{n} files could not be moved.")),
      onError: (error) => toast.error(errorText(error, t("The files could not be tried again."))),
    });

  return (
    <>
      <PageHeader title={text.title} sub={text.sub}>
        <QueueButton status={status.data} waiting={waiting} />
        <Button variant="outline" asChild>
          <Link to="/settings/downloads">
            <Settings2 aria-hidden />
            {t("Download settings")}
          </Link>
        </Button>
      </PageHeader>

      <div
        className={cn(
          "flex flex-col gap-6 empty:hidden md:gap-8",
          split && "wide:grid wide:grid-cols-[1.6fr_1fr] wide:items-start wide:gap-x-16",
        )}
      >
        {busy && (
          <div className="flex min-w-0 flex-col gap-6 md:gap-8">
            {active.map((item) => (
              <CurrentDownload
                key={item.id}
                item={item}
                copy={moves.find((move) => move.id === item.id)}
                status={status.data}
                source={sourceNames[item.source_id]}
                folder={folderName(itemFolder(item, destinations.data))}
              />
            ))}

            {problems.length > 0 && (
              <Section
                title={t("Needs your attention")}
                aside={
                  problems.length > 1 && (
                    <Button variant="outline" disabled={retryAll.isPending} onClick={tryAll}>
                      <RefreshCw aria-hidden />
                      {t("Retry all")}
                    </Button>
                  )
                }
              >
                <ul className="border-b">
                  {problems.map((item) => (
                    <ProblemRow key={item.id} item={item} />
                  ))}
                </ul>
              </Section>
            )}

            {queued.length > 0 && <UpNext items={queued} sourceNames={sourceNames} defaults={destinations.data} />}
          </div>
        )}
        {finished.length > 0 && (
          <Section
            title={t("Finished")}
            aside={
              <Button
                variant="outline"
                disabled={clear.isPending}
                onClick={() => clear.mutate("completed", { onError: (error) => toast.error(errorText(error)) })}
              >
                {t("Clear finished")}
              </Button>
            }
          >
            <ul className="border-b">
              {(allFinished ? finished : finished.slice(0, FINISHED_ROWS)).map((item) => (
                <li key={item.id} className="flex min-h-[87px] items-center gap-4 border-t py-2.5">
                  <Poster src={item.icon} type={item.content_type} className="h-[66px] w-11 rounded-[5px]" />
                  <span className="min-w-0 flex-1">
                    <span className="block font-semibold break-words">{itemTitle(item)}</span>
                    <span className="block text-sm text-muted-foreground">
                      {sourceNames[item.source_id]
                        ? t("{what}, from {source}", { what: itemSub(item), source: sourceNames[item.source_id] })
                        : itemSub(item)}
                    </span>
                  </span>
                  <span className="flex items-center gap-2.5 text-success tabular-nums">
                    <Check className="size-4" aria-hidden />
                    {item.file_size ? formatBytes(item.file_size) : t("Saved")}
                  </span>
                </li>
              ))}
            </ul>
            {!allFinished && finished.length > FINISHED_ROWS && (
              <Button variant="link" size="inline" className="self-start" onClick={() => setAllFinished(true)}>
                {t("Show all {n} files", { n: finished.length })}
              </Button>
            )}
          </Section>
        )}
      </div>

      {items.length === 0 ? (
        <Empty title={t("Nothing in the cart")} sub={t("Pick movies and episodes in Browse, then come back here.")}>
          <Button asChild>
            <Link to="/browse">{t("Browse the catalogue")}</Link>
          </Button>
        </Empty>
      ) : (
        queued.length + problems.length > 0 && (
          <div>
            <ConfirmInline
              label={t("Empty the cart")}
              question={
                active.length > 0
                  ? t("Remove everything except the file being downloaded?")
                  : t("Remove everything from the cart?")
              }
              busy={clear.isPending}
              onConfirm={() => clear.mutate("all", { onError: (error) => toast.error(errorText(error)) })}
            />
          </div>
        )
      )}
    </>
  );
}
