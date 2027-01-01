import { toast } from "sonner";

import { useAddItemToCategory, useCategoriesSummary, useRemoveItemFromCategory } from "@/api/hooks/browse";
import type { BrowseCategory } from "@/api/types";
import { t } from "@/i18n";
import { errorText } from "@/lib/format";
import type { Title, TitleVariant } from "@/lib/titles";

/** Categories filled by hand that accept this title, and how to change its membership. */
export function useTitleCategories(title: Title) {
  const summary = useCategoriesSummary();
  const add = useAddItemToCategory();
  const remove = useRemoveItemFromCategory();

  const categories = (summary.data?.categories ?? []).filter(
    (category) => category.mode === "manual" && category.content_types.includes(title.type),
  );
  const members = (category: BrowseCategory) =>
    title.variants.filter((variant) =>
      (category.items ?? []).some(
        (item) =>
          item.source_id === variant.sourceId &&
          String(item.id) === variant.itemId &&
          item.content_type === title.type,
      ),
    );
  const toggle = async (category: BrowseCategory, variant: TitleVariant) => {
    const current = members(category);
    const target = (copy: TitleVariant) => ({
      categoryId: category.id,
      sourceId: copy.sourceId,
      itemId: copy.itemId,
      contentType: title.type,
    });
    try {
      if (current.length === 0) await add.mutateAsync(target(variant));
      else for (const copy of current) await remove.mutateAsync(target(copy));
    } catch (error) {
      toast.error(errorText(error, t("The category could not be changed.")));
    }
  };
  return { categories, isIn: (category: BrowseCategory) => members(category).length > 0, toggle };
}
