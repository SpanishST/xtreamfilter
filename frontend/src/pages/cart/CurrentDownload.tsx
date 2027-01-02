import { toast } from "sonner";

import { useCancelDownload } from "@/api/hooks/cart";
import type { CartItem, CartStatus } from "@/api/types";
import { Poster } from "@/components/common/Poster";
import { Button } from "@/components/ui/button";
import { t } from "@/i18n";
import { errorText, formatBytes, formatPercent, formatSpan, formatSpeed } from "@/lib/format";
import { cn } from "@/lib/utils";

import { itemSub, itemTitle } from "./cartItems";

function progressText(status: CartStatus, item: CartItem): string {
  const current = status.current;
  if (!current) return t("Starting");
  const size = current.total_bytes
    ? t("{done} of {total}", { done: formatBytes(current.bytes_downloaded), total: formatBytes(current.total_bytes) })
    : formatBytes(current.bytes_downloaded);
  if (status.queue_paused) return `${size}. ${t("Paused.")}`;
  // The server only sets an error on a running download while it waits to try again.
  if (current.paused && item.error) {
    const wait = t("The provider is not answering. Next try in {n} s.", { n: Math.ceil(current.pause_remaining) });
    return `${size}. ${wait}`;
  }
  if (current.paused) return `${size}. ${t("Short pause, like a player filling its buffer.")}`;
  const speed = current.eta_speed || current.speed;
  if (!speed) return `${size}. ${t("Waiting for data.")}`;
  const left = current.total_bytes ? (current.total_bytes - current.bytes_downloaded) / speed : 0;
  const pace = t("{size} at {speed}.", { size, speed: formatSpeed(current.speed || speed) });
  return left > 0 ? `${pace} ${t("About {span} left.", { span: formatSpan(left) })}` : pace;
}

export function CurrentDownload({
  item,
  status,
  source,
  folder,
}: {
  item: CartItem;
  status: CartStatus;
  source?: string;
  folder: string;
}) {
  const cancel = useCancelDownload();
  const percent = Math.max(0, Math.min(100, status.current?.progress ?? item.progress ?? 0));
  const origin = source ? t("From {source}, into {folder}", { source, folder }) : t("Into {folder}", { folder });
  return (
    <section aria-label={t("Current download")} className="rounded-2xl bg-card p-4 md:p-6">
      <div className="flex gap-4 md:gap-7">
        <Poster src={item.icon} type={item.content_type} className="h-[108px] w-[72px] rounded-lg md:h-[186px] md:w-31" />
        <div className="flex min-w-0 flex-1 flex-col justify-between gap-3">
          <div className="flex items-start justify-between gap-4">
            <div className="min-w-0">
              <h2 className="text-[17px] leading-tight font-semibold break-words md:text-2xl">{itemTitle(item)}</h2>
              <p className="mt-1 text-sm text-muted-foreground md:text-[15px]">
                {item.content_type === "series" && <span className="block text-foreground">{itemSub(item)}</span>}
                {origin}
              </p>
            </div>
            <Button
              variant="outline"
              disabled={cancel.isPending}
              onClick={() =>
                cancel.mutate(undefined, {
                  onError: (error) => toast.error(errorText(error, t("The download could not be cancelled."))),
                })
              }
            >
              {t("Cancel")}
            </Button>
          </div>
          <div>
            <p className="flex flex-wrap items-baseline gap-x-3.5">
              <strong className="text-[34px] leading-tight font-semibold tracking-[-0.03em] tabular-nums md:text-[44px]">
                {formatPercent(Math.floor(percent))}
              </strong>
              <span className="text-sm text-muted-foreground tabular-nums md:text-base">{progressText(status, item)}</span>
            </p>
            <div
              role="progressbar"
              aria-label={t("Download of {name}", { name: itemTitle(item) })}
              aria-valuemin={0}
              aria-valuemax={100}
              aria-valuenow={Math.floor(percent)}
              className="mt-2.5 h-4 overflow-hidden rounded-[7px] bg-border md:mt-5 md:h-[22px]"
            >
              <div
                className={cn(
                  "h-full transition-[width] duration-700",
                  status.queue_paused ? "bg-control" : item.content_type === "series" ? "bg-series" : "bg-vod",
                )}
                style={{ width: `${percent}%` }}
              />
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
