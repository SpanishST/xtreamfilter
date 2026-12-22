import type { ReactNode } from "react";
import { ChevronRight } from "lucide-react";

import { Card, CardTitle } from "@/components/ui/card";
import { cn } from "@/lib/utils";

interface CollapsibleCardProps {
  /** Icon rendered before the title (typically a lucide icon with `text-primary`). */
  icon?: ReactNode;
  title: string;
  /** Short helper text rendered under the title while the body is expanded. */
  description?: string;
  /** Whether the body starts expanded. Defaults to collapsed. */
  defaultOpen?: boolean;
  className?: string;
  children?: ReactNode;
}

/**
 * Card whose body collapses behind the title row.
 *
 * The toggle is a native `<details>`/`<summary>` disclosure, so the expanded
 * state lives in the DOM (keyboard and screen-reader support come for free)
 * and no React state is needed. Portalled dialogs can safely be rendered as
 * siblings of the card — they are not affected by the collapsed body.
 */
export function CollapsibleCard({
  icon,
  title,
  description,
  defaultOpen = false,
  className,
  children,
}: CollapsibleCardProps) {
  return (
    <Card className={cn("py-0", className)}>
      <details open={defaultOpen} className="group/collapsible-card">
        <summary
          className={cn(
            "flex cursor-pointer list-none items-center gap-2 px-(--card-spacing) py-(--card-spacing)",
            "transition-colors select-none hover:bg-muted/40",
            "focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none",
            "[&::-webkit-details-marker]:hidden",
          )}
        >
          <ChevronRight
            className="size-4 shrink-0 text-muted-foreground transition-transform group-open/collapsible-card:rotate-90"
            aria-hidden
          />
          {icon && <span className="shrink-0">{icon}</span>}
          <CardTitle className="min-w-0 flex-1 truncate">{title}</CardTitle>
        </summary>
        <div className="space-y-4 px-(--card-spacing) pb-(--card-spacing)">
          {description && <p className="text-sm text-muted-foreground">{description}</p>}
          {children}
        </div>
      </details>
    </Card>
  );
}
