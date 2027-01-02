import { useState, type DragEvent } from "react";
import { ArrowDown, ArrowUp, Ellipsis, Folder, X } from "lucide-react";
import { toast } from "sonner";

import { useRemoveCartItem, useReorderCart, useUpdateItemDestination } from "@/api/hooks/cart";
import type { CartItem, DownloadDestinations } from "@/api/types";
import { Poster } from "@/components/common/Poster";
import { Section } from "@/components/common/Section";
import { FolderPanel } from "@/components/panels/FolderPanel";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { t, tn } from "@/i18n";
import { errorText } from "@/lib/format";
import { cn } from "@/lib/utils";

import { folderName, itemFolder, itemSub, itemTitle, moveTo } from "./cartItems";

interface UpNextProps {
  items: CartItem[];
  sourceNames: Record<string, string>;
  defaults?: DownloadDestinations;
}

/** Waiting files, in download order. Buttons, menu and drag all reorder. */
export function UpNext({ items, sourceNames, defaults }: UpNextProps) {
  const reorder = useReorderCart();
  const remove = useRemoveCartItem();
  const setFolder = useUpdateItemDestination();
  const [choosing, setChoosing] = useState<CartItem | null>(null);
  const [dragged, setDragged] = useState<string | null>(null);
  // Shown while the server catches up, so rows never jump back.
  const [pending, setPending] = useState<string[] | null>(null);

  const saved = items.map((item) => item.id);
  const order = pending && pending.length === saved.length && pending.every((id) => saved.includes(id)) ? pending : saved;
  const byId = new Map(items.map((item) => [item.id, item]));

  const apply = (next: string[]) => {
    if (next.join() === saved.join()) {
      setPending(null);
      return;
    }
    setPending(next);
    reorder.mutate(next, {
      onError: (error) => toast.error(errorText(error, t("The order could not be changed."))),
      onSettled: () => setPending(null),
    });
  };

  const onDragOver = (event: DragEvent, id: string) => {
    if (!dragged) return;
    event.preventDefault();
    if (dragged === id) return;
    const box = event.currentTarget.getBoundingClientRect();
    const index = order.filter((item) => item !== dragged).indexOf(id);
    const after = event.clientY > box.top + box.height / 2;
    const next = moveTo(order, dragged, after ? index + 1 : index);
    if (next.join() !== order.join()) setPending(next);
  };

  const removeItem = (item: CartItem) =>
    remove.mutate(item.id, {
      onError: (error) => toast.error(errorText(error, t("The file could not be removed."))),
    });

  return (
    <Section title={t("Up next")} aside={<span className="text-muted-foreground">{tn(items.length, "{n} file", "{n} files")}</span>}>
      <ol className="border-b">
        {order.map((id, index) => {
          const item = byId.get(id);
          if (!item) return null;
          const title = itemTitle(item);
          const name = item.content_type === "series" ? `${title}, ${itemSub(item)}` : title;
          const folder = folderName(itemFolder(item, defaults));
          const first = index === 0;
          const last = index === order.length - 1;
          return (
            <li
              key={id}
              draggable
              onDragStart={(event) => {
                event.dataTransfer.effectAllowed = "move";
                setDragged(id);
              }}
              onDragOver={(event) => onDragOver(event, id)}
              onDrop={(event) => event.preventDefault()}
              onDragEnd={() => {
                setDragged(null);
                apply(order);
              }}
              className={cn(
                "flex min-h-[68px] items-center gap-3 border-t py-2 md:min-h-[87px] md:gap-4 md:py-2.5",
                dragged === id && "opacity-50",
              )}
            >
              <span aria-hidden className="hidden w-5 cursor-grab text-muted-foreground tabular-nums md:block">
                {index + 1}
              </span>
              <Poster
                src={item.icon}
                type={item.content_type}
                className="pointer-events-none h-[54px] w-9 rounded-[5px] md:h-[66px] md:w-11"
              />
              <span className="min-w-0 flex-1">
                <span className="block font-semibold break-words">{title}</span>
                <span className="block text-sm break-words text-muted-foreground">{itemSub(item)}</span>
              </span>
              <span className="hidden w-[120px] truncate text-muted-foreground lg:block">
                {sourceNames[item.source_id] ?? t("Unknown source")}
              </span>
              <Button
                variant="ghost"
                size="compact"
                className="hidden w-[150px] min-w-0 justify-start font-normal text-foreground md:inline-flex"
                aria-label={t("Change folder of {name}, now {folder}", { name, folder })}
                title={folder}
                onClick={() => setChoosing(item)}
              >
                <Folder className="text-muted-foreground" strokeWidth={1.8} aria-hidden />
                <span className="truncate">{folder}</span>
              </Button>
              <span className="hidden md:flex">
                <Button
                  variant="ghost"
                  size="icon"
                  disabled={first}
                  aria-label={t("Move {name} up", { name })}
                  onClick={() => apply(moveTo(order, id, index - 1))}
                >
                  <ArrowUp aria-hidden />
                </Button>
                <Button
                  variant="ghost"
                  size="icon"
                  disabled={last}
                  aria-label={t("Move {name} down", { name })}
                  onClick={() => apply(moveTo(order, id, index + 1))}
                >
                  <ArrowDown aria-hidden />
                </Button>
                <Button variant="ghost" size="icon" aria-label={t("Remove {name}", { name })} onClick={() => removeItem(item)}>
                  <X aria-hidden />
                </Button>
              </span>
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button variant="ghost" size="icon" className="md:hidden" aria-label={t("Actions for {name}", { name })}>
                    <Ellipsis aria-hidden />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="w-56 [&_[role=menuitem]]:min-h-11 [&_[role=menuitem]]:text-[15px]">
                  <DropdownMenuItem disabled={first} onSelect={() => apply(moveTo(order, id, 0))}>
                    {t("Download first")}
                  </DropdownMenuItem>
                  <DropdownMenuItem disabled={first} onSelect={() => apply(moveTo(order, id, index - 1))}>
                    {t("Move up")}
                  </DropdownMenuItem>
                  <DropdownMenuItem disabled={last} onSelect={() => apply(moveTo(order, id, index + 1))}>
                    {t("Move down")}
                  </DropdownMenuItem>
                  <DropdownMenuItem onSelect={() => setChoosing(item)}>{t("Change folder")}</DropdownMenuItem>
                  <DropdownMenuItem variant="destructive" onSelect={() => removeItem(item)}>
                    {t("Remove")}
                  </DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
            </li>
          );
        })}
      </ol>
      {choosing && (
        <FolderPanel
          initialPath={itemFolder(choosing, defaults)}
          busy={setFolder.isPending}
          onClose={() => setChoosing(null)}
          onSelect={(destination) =>
            setFolder.mutate(
              { id: choosing.id, destination },
              {
                onSuccess: () => setChoosing(null),
                onError: (error) => toast.error(errorText(error, t("The folder could not be changed."))),
              },
            )
          }
        />
      )}
    </Section>
  );
}
