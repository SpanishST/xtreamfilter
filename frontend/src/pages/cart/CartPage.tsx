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
  useRetryCartItem,
  useStartDownloads,
} from "@/api/hooks/cart";
import { useDownloadDestinations, useDownloadSchedule } from "@/api/hooks/options";
import { useSources } from "@/api/hooks/sources";
import { useCartStatus } from "@/api/hooks/system";
import type { CartItem, CartStatus, DownloadSchedule } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { PageHeader } from "@/components/common/PageHeader";
import { Poster } from "@/components/common/Poster";
import { Section } from "@/components/common/Section";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { errorText, formatBytes, plural } from "@/lib/format";
import { nextOpening } from "@/lib/schedule";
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
  schedule?: DownloadSchedule,
): { title: string; sub: string } {
  const opening = status.schedule_enabled && !status.in_download_window ? nextOpening(schedule) : null;
  if (status.queue_paused && waiting > 0) return { title: "Queue paused", sub: "Nothing downloads until you resume." };
  if (status.is_running) {
    return {
      title: waiting > 0 ? `Downloading 1 of ${waiting}` : "Finishing",
      sub: opening
        ? `The schedule opens again ${opening}. You started this one by hand.`
        : "Files download one after the other.",
    };
  }
  if (waiting > 0) {
    let sub = "Downloads start in a moment. You can also start them now.";
    if (opening) sub = `Downloads start ${opening}. You can also start them now.`;
    else if (status.schedule_enabled && !status.in_download_window) sub = "The schedule has no open day. Start by hand.";
    return { title: `${plural(waiting, "file")} waiting`, sub };
  }
  if (problems > 0) return { title: "Nothing is waiting", sub: `${plural(problems, "file")} could not be saved.` };
  return { title: "Your cart is empty", sub: "Nothing is waiting. Find something in Browse." };
}

function ProblemRow({ item }: { item: CartItem }) {
  const retry = useRetryCartItem();
  const move = useMoveCartItem();
  const remove = useRemoveCartItem();
  const title = itemTitle(item);
  const moving = item.status === "move_failed";
  let reason = failureText(item.error);
  if (item.status === "cancelled") reason = "You cancelled this download.";
  else if (moving) reason = `Downloaded, but not moved into place. ${item.error ?? ""}`;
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
              ? move.mutate(item.id, { onError: fail("The file could not be moved.") })
              : retry.mutate(item.id, { onError: fail("The download could not be tried again.") })
          }
        >
          {moving ? "Move again" : item.status === "cancelled" ? "Download again" : "Retry"}
        </Button>
        <Button
          variant="ghost"
          size="icon"
          aria-label={`Remove ${title}`}
          onClick={() => remove.mutate(item.id, { onError: fail("The file could not be removed.") })}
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
        Resume queue
      </Button>
    );
  }
  if (status.is_running) {
    return (
      <Button disabled={pause.isPending} onClick={() => pause.mutate(undefined, { onError })}>
        Pause queue
      </Button>
    );
  }
  if (waiting === 0) return null;
  return (
    <Button disabled={start.isPending} onClick={() => start.mutate(undefined, { onError })}>
      Start downloads
    </Button>
  );
}

export default function CartPage() {
  const cart = useCart();
  const status = useCartStatus(2_000);
  const sources = useSources();
  const destinations = useDownloadDestinations();
  const schedule = useDownloadSchedule();
  const clear = useClearCart();
  const retry = useRetryCartItem();
  const move = useMoveCartItem();
  const [allFinished, setAllFinished] = useState(false);

  const sourceNames = useMemo(
    () => Object.fromEntries((sources.data?.sources ?? []).map((source) => [source.id, source.name])),
    [sources.data],
  );

  if (cart.isError || status.isError) {
    return (
      <>
        <PageHeader title="Cart" />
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
        <PageHeader title="Cart" />
        <Loading />
      </>
    );
  }

  const { items } = cart.data;
  const current = items.find((item) => item.status === "downloading");
  const queued = items.filter((item) => item.status === "queued");
  const problems = items.filter((item) => PROBLEM_STATES.includes(item.status));
  const finished = items.filter((item) => item.status === "completed").reverse();
  const waiting = queued.length + (current ? 1 : 0);
  const text = headline(status.data, waiting, problems.length, schedule.data);

  const busy = waiting + problems.length > 0;
  const split = busy && finished.length > 0;

  /** A file that only failed to move is already here: never download it again. */
  const retryAll = async () => {
    const results = await Promise.allSettled(
      problems.map((item) => (item.status === "move_failed" ? move : retry).mutateAsync(item.id)),
    );
    const failures = results.filter((result) => result.status === "rejected").length;
    if (failures > 0) toast.error(`${plural(failures, "file")} could not be tried again.`);
  };

  return (
    <>
      <PageHeader title={text.title} sub={text.sub}>
        <QueueButton status={status.data} waiting={waiting} />
        <Button variant="outline" asChild>
          <Link to="/settings/downloads">
            <Settings2 aria-hidden />
            Download settings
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
            {current && (
              <CurrentDownload
                item={current}
                status={status.data}
                source={sourceNames[current.source_id]}
                folder={folderName(itemFolder(current, destinations.data))}
              />
            )}

            {problems.length > 0 && (
              <Section
                title="Needs your attention"
                aside={
                  problems.length > 1 && (
                    <Button variant="outline" disabled={retry.isPending || move.isPending} onClick={() => void retryAll()}>
                      <RefreshCw aria-hidden />
                      Retry all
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
            title="Finished"
            aside={
              <Button
                variant="outline"
                disabled={clear.isPending}
                onClick={() => clear.mutate("completed", { onError: (error) => toast.error(errorText(error)) })}
              >
                Clear finished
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
                      {itemSub(item)}
                      {sourceNames[item.source_id] && `, from ${sourceNames[item.source_id]}`}
                    </span>
                  </span>
                  <span className="flex items-center gap-2.5 text-success tabular-nums">
                    <Check className="size-4" aria-hidden />
                    {item.file_size ? formatBytes(item.file_size) : "Saved"}
                  </span>
                </li>
              ))}
            </ul>
            {!allFinished && finished.length > FINISHED_ROWS && (
              <Button variant="link" size="inline" className="self-start" onClick={() => setAllFinished(true)}>
                Show all {finished.length} files
              </Button>
            )}
          </Section>
        )}
      </div>

      {items.length === 0 ? (
        <Empty title="Nothing in the cart" sub="Pick movies and episodes in Browse, then come back here.">
          <Button asChild>
            <Link to="/browse">Browse the catalogue</Link>
          </Button>
        </Empty>
      ) : (
        queued.length + problems.length > 0 && (
          <div>
            <ConfirmInline
              label="Empty the cart"
              question={
                current ? "Remove everything except the file being downloaded?" : "Remove everything from the cart?"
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
