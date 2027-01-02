import { CheckRow, ChoiceGroup } from "@/components/common/fields";
import { t, tn } from "@/i18n";
import type { Title, TitleVariant } from "@/lib/titles";

import { useTitleCategories } from "./useTitleCategories";

export function TitleCategories({ title, variant }: { title: Title; variant: TitleVariant }) {
  const { categories, isIn, toggle } = useTitleCategories(title);
  if (categories.length === 0) return null;
  return (
    <ChoiceGroup label={t("Your categories")}>
      {categories.map((category) => (
        <CheckRow
          key={category.id}
          title={category.name}
          sub={tn(category.title_count ?? 0, "{n} title", "{n} titles")}
          checked={isIn(category)}
          onChange={() => void toggle(category, variant)}
        />
      ))}
    </ChoiceGroup>
  );
}
