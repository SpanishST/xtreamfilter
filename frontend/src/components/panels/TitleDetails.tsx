import { useEffect, useRef, useState, type ReactNode } from "react";
import { SquarePlay, UserRound } from "lucide-react";

import type { CastMember, ContentType, TitleDetails as Details } from "@/api/types";
import { Placeholder } from "@/components/common/states";
import { t } from "@/i18n";
import { formatDate, formatSpan, joinNames } from "@/lib/format";
import { cn } from "@/lib/utils";

/** A text of any length: its first lines, and the rest on demand. */
function Plot({ text }: { text: string }) {
  const [open, setOpen] = useState(false);
  const [cut, setCut] = useState(false);
  const paragraph = useRef<HTMLParagraphElement>(null);
  useEffect(() => {
    const element = paragraph.current;
    if (!element || open) return;
    // The width of the panel decides how much fits.
    const observer = new ResizeObserver(() => setCut(element.scrollHeight > element.clientHeight + 1));
    observer.observe(element);
    return () => observer.disconnect();
  }, [open, text]);
  return (
    <div>
      <p ref={paragraph} className={cn("max-w-[70ch] whitespace-pre-line wrap-anywhere", !open && "line-clamp-4 @2xl:line-clamp-6")}>
        {text}
      </p>
      {(cut || open) && (
        <button
          type="button"
          aria-expanded={open}
          onClick={() => setOpen(!open)}
          className="min-h-8 text-muted-foreground underline underline-offset-4 hover:text-foreground"
        >
          {open ? t("Show less") : t("Read more")}
        </button>
      )}
    </div>
  );
}

function Photo({ src }: { src: string }) {
  const [failed, setFailed] = useState(false);
  const shape = "h-[108px] w-18 rounded-lg bg-secondary @2xl:h-[138px] @2xl:w-23";
  if (src && !failed) {
    return <img src={src} alt="" loading="lazy" onError={() => setFailed(true)} className={cn(shape, "object-cover")} />;
  }
  return (
    <span aria-hidden className={cn(shape, "grid place-items-center text-muted-foreground")}>
      <UserRound className="size-7" />
    </span>
  );
}

/** Faces side by side, to scroll through. */
function Faces({ cast }: { cast: CastMember[] }) {
  return (
    <div>
      <div className="mb-2 font-semibold">{t("Cast")}</div>
      {/* Reached with the keyboard too: nothing in it can take the focus. */}
      <ul tabIndex={0} aria-label={t("Cast")} className="flex gap-3.5 overflow-x-auto pb-2">
        {cast.map((person, index) => (
          <li key={index} className="w-18 shrink-0 text-sm @2xl:w-23">
            <Photo src={person.photo} />
            <span className="mt-1.5 block leading-tight break-words">{person.name}</span>
            {person.role && <span className="block leading-tight break-words text-muted-foreground">{person.role}</span>}
          </li>
        ))}
      </ul>
    </div>
  );
}

/** What a movie or a series is about. Takes no room when nobody knows. */
export function TitleDetails({ details, loading, type }: { details?: Details; loading: boolean; type: ContentType }) {
  if (loading) {
    return (
      <div role="status" aria-label={t("Loading the details")} className="flex flex-col gap-1">
        {[34, 32, 20].map((width) => (
          <Placeholder key={width} width={width} />
        ))}
      </div>
    );
  }
  if (!details) return null;

  const faces = details.cast.some((person) => person.photo);
  const makers = type === "series" && details.from_tmdb ? t("Created by") : t("Directed by");
  const facts: [string, ReactNode][] = [
    [t("Genre"), details.genres.join(", ")],
    [type === "series" ? t("Episode length") : t("Length"), details.minutes ? formatSpan(details.minutes * 60) : ""],
    [t("Released"), formatDate(details.released)],
    [makers, joinNames(details.directors)],
  ];
  const known = facts.filter(([, value]) => value);
  const names = faces ? "" : details.cast.map((person) => person.name).join(", ");
  const told = Boolean(details.tagline || details.plot || names);
  if (!told && !faces && known.length === 0) return null;

  return (
    <section aria-label={t("Details")} className="flex flex-col gap-4 @2xl:gap-6">
      {(told || known.length > 0) && (
        <div className={cn("flex flex-col gap-4", told && "@2xl:flex-row @2xl:gap-8")}>
          {told && (
            <div className="flex min-w-0 flex-1 flex-col gap-1.5">
              {details.tagline && <p className="text-muted-foreground italic">{details.tagline}</p>}
              {details.plot && <Plot key={details.plot} text={details.plot} />}
              {names && (
                <div className="mt-2.5 first:mt-0">
                  <div className="mb-1 font-semibold">{t("Cast")}</div>
                  <p className="max-w-[70ch] break-words">{names}</p>
                </div>
              )}
            </div>
          )}
          {known.length > 0 && (
            <dl
              className={cn(
                "grid grid-cols-[auto_1fr] gap-x-5 gap-y-1",
                // Beside the plot, each label goes above what it names.
                told && "@2xl:flex @2xl:w-56 @2xl:shrink-0 @2xl:flex-col @2xl:gap-3 @2xl:border-l @2xl:pl-6",
              )}
            >
              {known.map(([label, value]) => (
                <div key={label} className={cn("contents", told && "@2xl:block")}>
                  <dt className={cn("text-muted-foreground", told && "@2xl:text-sm")}>{label}</dt>
                  <dd className="min-w-0 break-words">{value}</dd>
                </div>
              ))}
            </dl>
          )}
        </div>
      )}
      {faces && <Faces cast={details.cast} />}
      {details.from_tmdb && <p className="text-sm text-muted-foreground">{t("Details from TMDB")}</p>}
    </section>
  );
}

/** The trailer, on YouTube. */
export function TrailerLink({ video, className }: { video: string; className?: string }) {
  return (
    <a href={`https://www.youtube.com/watch?v=${video}`} target="_blank" rel="noreferrer" className={className}>
      <SquarePlay aria-hidden />
      {t("Trailer")}
    </a>
  );
}
