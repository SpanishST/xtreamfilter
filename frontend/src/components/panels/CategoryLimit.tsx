import { useCustomCategories } from "@/api/hooks/monitor";
import { CheckRow } from "@/components/common/fields";
import { t } from "@/i18n";

/** Optional: only react to titles that are also in one of these categories. */
export function CategoryLimit({
  type,
  value,
  onChange,
}: {
  type: "vod" | "series";
  value: string[];
  onChange: (value: string[]) => void;
}) {
  const query = useCustomCategories();
  const categories = (query.data?.categories ?? []).filter((category) => category.content_types.includes(type));
  if (categories.length === 0) return null;
  return (
    <details open={value.length > 0 || undefined}>
      <summary className="flex min-h-11 cursor-pointer items-center font-semibold">
        {t("Only titles in your categories")}
        {value.length > 0 && <span className="ml-1.5 font-normal text-muted-foreground">({value.length})</span>}
      </summary>
      <div className="border-b">
        {categories.map((category) => (
          <CheckRow
            key={category.id}
            title={category.name}
            checked={value.includes(category.id)}
            onChange={(on) => onChange(on ? [...value, category.id] : value.filter((id) => id !== category.id))}
          />
        ))}
      </div>
    </details>
  );
}
