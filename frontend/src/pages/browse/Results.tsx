import { Check, FolderPlus, Play } from "lucide-react";

import { useTitleCategories } from "@/components/panels/useTitleCategories";
import { Poster } from "@/components/common/Poster";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { t, tn } from "@/i18n";
import { formatRating } from "@/lib/format";
import { shortName, sourcesText, type Title } from "@/lib/titles";
import { cn } from "@/lib/utils";

/** A movie or series. Opens it, or ticks it while selecting. */
export function TitleCard({
  title,
  selecting,
  selected,
  onOpen,
}: {
  title: Title;
  selecting: boolean;
  selected: boolean;
  onOpen: () => void;
}) {
  const facts = [title.year, title.rating && t("rated {rating}", { rating: formatRating(title.rating) })].filter(Boolean).join(", ");
  let note = sourcesText(title.variants);
  if (title.downloaded) note = t("Downloaded");
  else if (title.downloadedEpisodes > 0) {
    note =
      title.episodeTotal > 0
        ? t("{done} of {total} downloaded", { done: title.downloadedEpisodes, total: title.episodeTotal })
        : tn(title.downloadedEpisodes, "{n} episode downloaded", "{n} episodes downloaded");
  }
  return (
    <button
      type="button"
      aria-pressed={selecting ? selected : undefined}
      onClick={onOpen}
      title={title.name}
      className="group block min-w-0 text-left"
    >
      <span
        className={cn(
          "relative block rounded-lg md:rounded-[10px]",
          selected && "outline-3 outline-offset-3 outline-primary",
        )}
      >
        <Poster
          src={title.icon}
          type={title.type}
          className="aspect-2/3 w-full rounded-lg group-hover:brightness-110 md:rounded-[10px]"
        />
        {title.isNew && (
          <span className="absolute bottom-1.5 left-1.5 rounded-[5px] bg-primary px-1.5 py-px text-[13px] font-semibold text-primary-foreground md:bottom-2.5 md:left-2.5 md:px-2 md:py-0.5">
            {t("New")}
          </span>
        )}
        {selecting && (
          <span
            aria-hidden
            className={cn(
              "absolute top-1.5 right-1.5 grid size-8 place-items-center rounded-lg md:top-2.5 md:right-2.5",
              selected ? "bg-primary text-primary-foreground" : "border-2 border-white bg-[rgba(8,7,10,0.72)]",
            )}
          >
            {selected && <Check className="size-[18px]" />}
          </span>
        )}
      </span>
      <span className="mt-1.5 block truncate text-sm font-semibold md:mt-2 md:text-base">{shortName(title.name)}</span>
      <span className="block truncate text-[13px] text-muted-foreground md:text-sm">
        {facts || (title.type === "vod" ? t("Movie") : t("Series"))}
      </span>
      <span className={cn("block truncate text-[13px] md:text-sm", title.downloaded ? "text-success" : "text-muted-foreground")}>
        {note}
      </span>
    </button>
  );
}

export function ChannelRow({ title, onPlay }: { title: Title; onPlay: () => void }) {
  const { categories, isIn, toggle } = useTitleCategories(title);
  const variant = title.variants[0];
  return (
    <li className="flex min-h-[69px] items-center gap-3 border-t py-2.5 md:gap-4">
      <Poster src={title.icon} type="live" contain className="h-10 w-15 rounded-md" />
      <span className="min-w-0 flex-1">
        <span className="block font-semibold break-words">{title.name}</span>
        <span className="block truncate text-sm text-muted-foreground">
          {[variant.group, sourcesText(title.variants)].filter(Boolean).join(", ")}
        </span>
      </span>
      {categories.length > 0 && (
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button variant="ghost" size="icon" aria-label={t("Categories of {name}", { name: title.name })}>
              <FolderPlus aria-hidden />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end" className="w-60">
            {categories.map((category) => (
              <DropdownMenuCheckboxItem
                key={category.id}
                className="min-h-11 text-[15px]"
                checked={isIn(category)}
                onSelect={(event) => event.preventDefault()}
                onCheckedChange={() => void toggle(category, variant)}
              >
                {category.name}
              </DropdownMenuCheckboxItem>
            ))}
          </DropdownMenuContent>
        </DropdownMenu>
      )}
      <Button variant="outline" aria-label={t("Play {name}", { name: title.name })} onClick={onPlay} className="max-md:size-11 max-md:px-0">
        <Play aria-hidden />
        <span className="max-md:sr-only">{t("Play")}</span>
      </Button>
    </li>
  );
}
