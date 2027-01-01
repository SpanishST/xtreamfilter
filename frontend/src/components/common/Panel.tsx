import type { ReactNode } from "react";
import { X } from "lucide-react";
import { Dialog } from "radix-ui";

import { Button } from "@/components/ui/button";
import { t } from "@/i18n";

interface PanelProps {
  onClose: () => void;
  title: string;
  sub?: ReactNode;
  /** Shown left of the title, typically a poster. */
  media?: ReactNode;
  children: ReactNode;
  footer?: ReactNode;
}

/**
 * Side sheet used for every "work on one thing" task. Mount it to open it;
 * closing unmounts it, so its form state never leaks into the next item.
 * A question asked in the footer replaces the other buttons until answered.
 */
export function Panel({ onClose, title, sub, media, children, footer }: PanelProps) {
  return (
    <Dialog.Root open onOpenChange={(open) => !open && onClose()}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-[rgba(8,7,10,0.66)] data-open:animate-in data-open:fade-in-0" />
        <Dialog.Content
          aria-describedby={undefined}
          className="fixed inset-y-0 right-0 z-40 flex w-full max-w-[600px] flex-col border-l bg-card text-foreground outline-none data-open:animate-in data-open:slide-in-from-right-8 data-open:fade-in-0"
        >
          <header className="flex shrink-0 items-start justify-between gap-4 py-6 pr-4 pb-5 pl-5 sm:pl-7">
            <div className="flex min-w-0 gap-4.5">
              {media}
              <div className="min-w-0">
                <Dialog.Title className="text-[23px] leading-[1.2] font-semibold tracking-[-0.015em] break-words sm:text-[26px]">
                  {title}
                </Dialog.Title>
                {sub && <div className="mt-1.5 wrap-anywhere text-muted-foreground">{sub}</div>}
              </div>
            </div>
            <Dialog.Close asChild>
              <Button variant="ghost" size="icon" aria-label={t("Close")} className="-mt-2">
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
