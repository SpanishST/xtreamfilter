import { useState, type ReactNode } from "react";
import { X } from "lucide-react";
import { Dialog } from "radix-ui";

import { Button } from "@/components/ui/button";
import { t } from "@/i18n";
import { cn } from "@/lib/utils";

interface PanelProps {
  onClose: () => void;
  title: string;
  sub?: ReactNode;
  /** Shown left of the title, typically a poster. */
  media?: ReactNode;
  /** Address of a wide picture, shown faintly behind the title. */
  backdrop?: string;
  /** More room on a large screen. What is inside follows the width with `@2xl:`. */
  wide?: boolean;
  children: ReactNode;
  footer?: ReactNode;
}

function Backdrop({ src }: { src: string }) {
  const [failed, setFailed] = useState(false);
  if (failed) return null;
  return (
    <div aria-hidden className="absolute inset-0 animate-in fade-in-0 duration-500">
      <img src={src} alt="" onError={() => setFailed(true)} className="size-full object-cover opacity-45 @2xl:object-[50%_25%] @2xl:opacity-100" />
      <div className="absolute inset-0 bg-linear-to-b from-card/55 to-card @2xl:from-transparent @2xl:from-50%" />
      {/* With room on the right of the text, the picture shows there. */}
      <div className="absolute inset-0 hidden bg-linear-to-r from-card/95 via-card/85 via-65% to-card/15 @2xl:block" />
    </div>
  );
}

/**
 * Side sheet used for every "work on one thing" task. Mount it to open it;
 * closing unmounts it, so its form state never leaks into the next item.
 * A question asked in the footer replaces the other buttons until answered.
 */
export function Panel({ onClose, title, sub, media, backdrop, wide = false, children, footer }: PanelProps) {
  return (
    <Dialog.Root open onOpenChange={(open) => !open && onClose()}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-[rgba(8,7,10,0.66)] data-open:animate-in data-open:fade-in-0" />
        <Dialog.Content
          aria-describedby={undefined}
          className={cn(
            "fixed inset-y-0 right-0 z-40 flex w-full flex-col border-l bg-card text-foreground outline-none data-open:animate-in data-open:slide-in-from-right-8 data-open:fade-in-0",
            wide ? "@container sm:max-w-[clamp(600px,56vw,880px)]" : "max-w-[600px]",
          )}
        >
          <header className="relative flex shrink-0 items-start justify-between gap-4 py-6 pr-4 pb-5 pl-5 sm:pl-7">
            {backdrop && <Backdrop key={backdrop} src={backdrop} />}
            <div className="relative flex min-w-0 gap-4.5 @2xl:gap-6">
              {media}
              <div className="min-w-0 @2xl:max-w-[26rem]">
                <Dialog.Title className="text-[23px] leading-[1.2] font-semibold tracking-[-0.015em] break-words sm:text-[26px] @2xl:text-[30px]">
                  {title}
                </Dialog.Title>
                {sub && <div className="mt-1.5 wrap-anywhere text-muted-foreground">{sub}</div>}
              </div>
            </div>
            <Dialog.Close asChild>
              <Button variant="ghost" size="icon" aria-label={t("Close")} className={cn("relative -mt-2", backdrop && "@2xl:bg-card/75 @2xl:text-foreground")}>
                <X aria-hidden />
              </Button>
            </Dialog.Close>
          </header>
          <div className="flex min-h-0 flex-1 flex-col gap-6.5 overflow-y-auto px-5 pt-1 pb-6 sm:px-7">{children}</div>
          {footer && (
            <footer className="[&:has([data-asking])>*:not([data-asking]):not(:has([data-asking]))]:hidden flex shrink-0 flex-wrap items-center justify-end gap-2.5 border-t px-5 py-4 sm:px-7">
              {footer}
            </footer>
          )}
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
