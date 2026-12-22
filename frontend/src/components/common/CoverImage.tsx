import { useState } from "react";
import type { LucideIcon } from "lucide-react";

import { cn } from "@/lib/utils";

interface CoverImageProps {
  src?: string;
  alt: string;
  icon: LucideIcon;
  className?: string;
}

/** Cover thumbnail with a graceful icon fallback when missing/broken. */
export function CoverImage({ src, alt, icon: Icon, className }: CoverImageProps) {
  const [failed, setFailed] = useState(false);
  if (src && !failed) {
    return (
      <img
        src={src}
        alt={alt}
        loading="lazy"
        onError={() => setFailed(true)}
        className={cn("h-full w-full object-cover", className)}
      />
    );
  }
  return (
    <div
      className={cn(
        "flex h-full w-full items-center justify-center bg-gradient-to-br from-primary/15 to-black/40",
        className,
      )}
    >
      <Icon className="size-8 text-primary/50" aria-hidden />
    </div>
  );
}