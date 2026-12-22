import { CheckRow, ChoiceGroup } from "@/components/common/fields";
import { plural } from "@/lib/format";
import type { Title, TitleVariant } from "@/lib/titles";

import { useTitleCategories } from "./useTitleCategories";

export function TitleCategories({ title, variant }: { title: Title; variant: TitleVariant }) {
  const { categories, isIn, toggle } = useTitleCategories(title);
  if (categories.length === 0) return null;
  return (
    <ChoiceGroup label="Your categories">
      {categories.map((category) => (
        <CheckRow
          key={category.id}
          title={category.name}
          sub={plural(category.item_count ?? category.items?.length ?? 0, "title")}
          checked={isIn(category)}
          onChange={() => void toggle(category, variant)}
        />
      ))}
    </ChoiceGroup>
  );
}
