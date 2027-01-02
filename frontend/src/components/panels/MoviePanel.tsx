import { useState } from "react";
import { ExternalLink, Play, ShoppingCart } from "lucide-react";
import { Link } from "react-router-dom";
import { toast } from "sonner";

import { useAddToCart, useItemDownloadHistory, useTitleDetails } from "@/api/hooks/browse";
import { useCart } from "@/api/hooks/cart";
import { useDownloadDestinations } from "@/api/hooks/options";
import { Field, RadioList } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { Poster } from "@/components/common/Poster";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { t } from "@/i18n";
import { errorText, formatBytes, formatDate, formatRating } from "@/lib/format";
import { playTarget, shortName, tmdbUrl, variantText, type PlayTarget, type Title } from "@/lib/titles";

import { TitleCategories } from "./TitleCategories";
import { TitleDetails, TrailerLink } from "./TitleDetails";

export function MoviePanel({
  title,
  onPlay,
  onClose,
}: {
  title: Title;
  onPlay: (target: PlayTarget) => void;
  onClose: () => void;
}) {
  const [choice, setChoice] = useState("0");
  const [name, setName] = useState(title.name);
  const cart = useCart();
  const add = useAddToCart();
  const details = useTitleDetails(title);
  const destinations = useDownloadDestinations();
  const history = useItemDownloadHistory(
    title.variants.map((copy) => ({ source_id: copy.sourceId, content_type: "vod", stream_id: copy.itemId })),
  );

  const variant = title.variants[Number(choice)] ?? title.variants[0];
  const files = (cart.data?.items ?? []).filter((item) =>
    title.variants.some((copy) => copy.sourceId === item.source_id && copy.itemId === String(item.stream_id)),
  );
  const waiting = files.some((item) => ["queued", "downloading"].includes(item.status));
  const downloaded = (history.data?.items.length ?? 0) > 0 || files.some((item) => item.status === "completed");
  const facts = [
    [t("Movie"), title.year].filter(Boolean).join(", ") + ".",
    title.rating && t("Rated {rating}.", { rating: formatRating(title.rating) }),
  ];
  const link = tmdbUrl(title);
  const fileName = name.trim();
  const folder = destinations.data?.movie;

  const submit = () =>
    add.mutate(
      {
        source_id: variant.sourceId,
        stream_id: variant.itemId,
        content_type: "vod",
        name: fileName,
        icon: variant.icon || title.icon,
        group: variant.group,
        container_extension: variant.ext,
      },
      {
        onSuccess: () => toast.success(t("1 movie added to the cart")),
        onError: (error) => toast.error(errorText(error, t("The movie could not be added."))),
      },
    );

  return (
    <Panel
      wide
      onClose={onClose}
      title={shortName(title.name)}
      backdrop={details.data?.backdrop}
      media={<Poster src={title.icon} type="vod" className="h-[138px] w-23 rounded-lg sm:h-42 sm:w-28 @2xl:h-51 @2xl:w-34" />}
      sub={
        <>
          <p>{facts.filter(Boolean).join(" ")}</p>
          {link && (
            <a
              href={link}
              target="_blank"
              rel="noreferrer"
              className="mt-1.5 inline-flex min-h-8 items-center gap-2 text-foreground underline underline-offset-4"
            >
              {t("See it on TMDB")}
              <ExternalLink className="size-3.5" aria-hidden />
            </a>
          )}
          <div className="mt-2 flex flex-wrap gap-2.5">
            <Button variant="outline" onClick={() => onPlay(playTarget(title, variant))}>
              <Play aria-hidden />
              {t("Play here")}
            </Button>
            {details.data?.trailer && (
              <Button variant="outline" asChild>
                <TrailerLink video={details.data.trailer} />
              </Button>
            )}
          </div>
        </>
      }
      footer={
        <>
          {waiting && (
            <Button variant="outline" asChild>
              <Link to="/cart">{t("Open the cart")}</Link>
            </Button>
          )}
          <Button disabled={waiting || add.isPending || !fileName} onClick={submit}>
            <ShoppingCart aria-hidden />
            {waiting ? t("In the cart") : downloaded ? t("Download again") : t("Add to cart")}
          </Button>
        </>
      }
    >
      <TitleDetails details={details.data} loading={details.isLoading} type="vod" />

      <div className="grid gap-6.5 @2xl:grid-cols-2 @2xl:items-start @2xl:gap-8">
        {title.variants.length > 1 ? (
          <RadioList
            label={t("Source")}
            value={choice}
            onChange={setChoice}
            options={title.variants.map((copy, index) => ({
              value: String(index),
              title: copy.sourceName,
              sub: variantText(copy, title),
            }))}
          />
        ) : (
          <div>
            <div className="mb-1 font-semibold">{t("Source")}</div>
            <p>{variant.sourceName}</p>
            <p className="text-sm text-muted-foreground">{variantText(variant, title)}</p>
          </div>
        )}

        <div className="flex min-w-0 flex-col gap-6.5">
          <Field
            label={t("File name")}
            error={fileName ? null : t("Enter a file name.")}
            help={
              <span className="break-words">
                {t("Saves to {folder}", { folder: `${folder ? `${folder}/` : ""}${fileName}/${fileName}.${variant.ext}` })}
              </span>
            }
          >
            {(id) => <Input id={id} value={name} onChange={(event) => setName(event.target.value)} />}
          </Field>

          {(history.data?.items.length ?? 0) > 0 && (
            <div>
              <div className="mb-1 font-semibold">{t("Already downloaded")}</div>
              {history.data?.items.map((item, index) => (
                <p key={index} className="text-sm text-muted-foreground">
                  {[
                    formatDate(item.completed_at),
                    item.source_name && t("from {source}", { source: item.source_name }),
                    item.file_size ? formatBytes(item.file_size) : "",
                  ]
                    .filter(Boolean)
                    .join(", ")}
                </p>
              ))}
            </div>
          )}
        </div>
      </div>

      <TitleCategories title={title} variant={variant} />
    </Panel>
  );
}
