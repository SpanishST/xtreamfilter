import { useState } from "react";
import { Clapperboard, Film, Tv, type LucideIcon } from "lucide-react";

import { cn } from "@/lib/utils";

const FALLBACK: Record<string, LucideIcon> = { vod: Film, series: Clapperboard, live: Tv };

/** Poster art with an icon in its place when the provider sends none or a broken link. */
export function Poster({
  src,
  type,
  className,
  contain = false,
}: {
  src?: string | null;
  type: string;
  className?: string;
  contain?: boolean;
}) {
  const [failedSrc, setFailedSrc] = useState<string | null>(null);
  const Icon = FALLBACK[type] ?? Film;
  if (src && failedSrc !== src) {
    return (
      <img
        src={src}
        alt=""
        loading="lazy"
        onError={() => setFailedSrc(src)}
        className={cn("shrink-0 bg-secondary", contain ? "object-contain p-1" : "object-cover", className)}
      />
    );
  }
  return (
    <span
      aria-hidden
      className={cn("grid shrink-0 place-items-center bg-secondary text-muted-foreground", className)}
    >
      <Icon className="size-2/5 max-h-10 max-w-10" />
    </span>
  );
}
