import type { LucideIcon } from "lucide-react";
import type { ReactNode } from "react";

import { cn } from "@/lib/utils";

interface EmptyStateProps {
  icon: LucideIcon;
  title: string;
  description?: ReactNode;
  className?: string;
}

export function EmptyState({ icon: Icon, title, description, className }: EmptyStateProps) {
  return (
    <div
      className={cn(
        "flex flex-col items-center justify-center gap-3 rounded-lg border border-dashed bg-card/40 px-6 py-16 text-center",
        className,
      )}
    >
      <Icon className="size-10 text-muted-foreground/50" aria-hidden />
      <div className="space-y-1">
        <h3 className="font-semibold text-muted-foreground">{title}</h3>
        {description && <p className="text-sm text-muted-foreground/80">{description}</p>}
      </div>
    </div>
  );
}