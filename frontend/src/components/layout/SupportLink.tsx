import { Coffee } from "lucide-react";

import { t } from "@/i18n";
import { cn } from "@/lib/utils";

/** A plain link rather than their script: nothing is sent to them before the click. */
export function SupportLink({ className }: { className?: string }) {
  return (
    <a
      href="https://buymeacoffee.com/spanishst"
      target="_blank"
      rel="noopener noreferrer"
      className={cn("group flex items-center transition-colors hover:bg-[#ffdd00] hover:text-black", className)}
    >
      <Coffee className="size-5 shrink-0 text-muted-foreground group-hover:text-black" strokeWidth={1.8} aria-hidden />
      {t("Buy me a coffee")}
    </a>
  );
}
