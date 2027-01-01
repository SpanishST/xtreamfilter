import { useState } from "react";
import { LoaderCircle, Plus, RefreshCw, X } from "lucide-react";
import { toast } from "sonner";

import {
  useCategoriesSummary,
  useDeleteCategory,
  useRefreshCategories,
  useSaveCategory,
} from "@/api/hooks/browse";
import type { BrowseCategory, CategoryPattern, ContentType } from "@/api/types";
import { CategoryUpdate } from "@/components/common/CategoryUpdate";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { CheckRow, Field, RadioList } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { SwitchRow } from "@/components/common/Section";
import { Empty, Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { Input, NativeSelect } from "@/components/ui/input";
import { phrase, t, tn, type PlainText } from "@/i18n";
import { categoryIcon, PICKABLE_ICONS } from "@/lib/categoryIcons";
import { CONTENT_TYPES } from "@/lib/contentTypes";
import { errorText } from "@/lib/format";
import { cn } from "@/lib/utils";

import { useTelegramNote } from "./useTelegramNote";

const MATCHES: [string, PlainText][] = [
  ["contains", phrase("contain")],
  ["not_contains", phrase("do not contain")],
  ["starts_with", phrase("start with")],
  ["ends_with", phrase("end with")],
  ["exact", phrase("are exactly")],
  ["regex", phrase("match the expression")],
];
const DAYS = [0, 1, 3, 7, 14, 30, 90];
const TYPES: ContentType[] = ["vod", "series", "live"];

const countOf = (category: BrowseCategory) => category.title_count ?? 0;

/** List of categories, and the editor of one of them. */
export function CategoriesPanel({ onClose }: { onClose: () => void }) {
  const [editing, setEditing] = useState<BrowseCategory | "new" | null>(null);
  const summary = useCategoriesSummary();
  const refresh = useRefreshCategories();
  if (editing) {
    return (
      <CategoryEditor
        key={editing === "new" ? "new" : editing.id}
        category={editing === "new" ? undefined : editing}
        onBack={() => setEditing(null)}
        onClose={onClose}
      />
    );
  }
  const categories = summary.data?.categories ?? [];
  return (
    <Panel
      onClose={onClose}
      title={t("Your categories")}
      sub={t("Collections you fill by hand, or that fill themselves.")}
      footer={
        <>
          {categories.some((category) => category.mode === "automatic") && (
            <Button
              variant="outline"
              className="mr-auto"
              disabled={refresh.isPending}
              onClick={() =>
                refresh.mutate(undefined, {
                  onSuccess: () => toast.success(t("Automatic categories updated")),
                  onError: (error) => toast.error(errorText(error)),
                })
              }
            >
              <RefreshCw className={cn(refresh.isPending && "animate-spin")} aria-hidden />
              {refresh.isPending ? t("Updating") : t("Update automatic ones")}
            </Button>
          )}
          <Button onClick={() => setEditing("new")}>
            <Plus aria-hidden />
            {t("New category")}
          </Button>
        </>
      }
    >
      <CategoryUpdate />
      {summary.isLoading && <Loading />}
      {summary.isError && <Problem error={summary.error} onRetry={() => void summary.refetch()} />}
      {summary.data && categories.length === 0 && (
        <Empty title={t("No category yet")} sub={t("Create one for your favourites, or one that picks new movies by itself.")} />
      )}
      {categories.length > 0 && (
        <ul className="border-b">
          {categories.map((category) => {
            const { icon: Icon } = categoryIcon(category.icon);
            return (
              <li key={category.id} className="flex min-h-16 items-center gap-3.5 border-t py-2.5">
                <Icon className="size-[18px] shrink-0 text-muted-foreground" aria-hidden />
                <span className="min-w-0 flex-1">
                  <span className="block font-semibold break-words">{category.name}</span>
                  <span className="block text-sm text-muted-foreground">
                    {category.mode === "automatic" ? t("Automatic") : t("Filled by hand")},{" "}
                    {tn(countOf(category), "{n} title", "{n} titles")}
                  </span>
                </span>
                <Button variant="outline" aria-label={t("Edit {name}", { name: category.name })} onClick={() => setEditing(category)}>
                  {t("Edit")}
                </Button>
              </li>
            );
          })}
        </ul>
      )}
    </Panel>
  );
}

function CategoryEditor({
  category,
  onBack,
  onClose,
}: {
  category?: BrowseCategory;
  onBack: () => void;
  onClose: () => void;
}) {
  const [name, setName] = useState(category?.name ?? "");
  const [icon, setIcon] = useState(category?.icon || "folder");
  const [mode, setMode] = useState(category?.mode ?? "manual");
  const [types, setTypes] = useState<ContentType[]>(category?.content_types ?? ["vod", "series", "live"]);
  const [logic, setLogic] = useState(category ? (category.pattern_logic === "and" ? "and" : "or") : "or");
  const [rules, setRules] = useState<CategoryPattern[]>(category?.patterns ?? []);
  const [days, setDays] = useState(category?.recently_added_days ?? 0);
  const [follow, setFollow] = useState(category?.use_source_filters ?? true);
  const [notify, setNotify] = useState(category?.notify_telegram ?? false);
  const telegramNote = useTelegramNote();
  const save = useSaveCategory();
  const remove = useDeleteCategory();
  const busy = save.isPending || remove.isPending;

  const automatic = mode === "automatic";
  const filled = rules.filter((rule) => rule.value.trim());
  // Keep an icon chosen with the earlier, longer list.
  const icons = PICKABLE_ICONS.includes(icon) ? PICKABLE_ICONS : [icon, ...PICKABLE_ICONS];
  let problem: string | null = null;
  if (!name.trim()) problem = t("Enter a name.");
  else if (types.length === 0) problem = t("Tick at least one kind of title.");
  else if (automatic && filled.length === 0 && days === 0) problem = t("Add a rule, or choose how recent titles must be.");
  const emptying = category?.mode === "manual" && automatic && countOf(category) > 0;

  const setRule = (index: number, patch: Partial<CategoryPattern>) =>
    setRules(rules.map((rule, position) => (position === index ? { ...rule, ...patch } : rule)));

  const submit = () =>
    save
      .mutateAsync({
        id: category?.id,
        payload: {
          name: name.trim(),
          icon,
          mode,
          content_types: types,
          patterns: filled.map((rule) => ({
            match: rule.match,
            value: rule.value.trim(),
            case_sensitive: rule.case_sensitive ?? false,
          })),
          pattern_logic: logic as "and" | "or",
          use_source_filters: follow,
          notify_telegram: notify,
          recently_added_days: days,
        },
      })
      // Unlike the callbacks of mutate, these also run when the panel was closed meanwhile.
      .then(
        () => {
          toast.success(t("Category saved"));
          onBack();
        },
        (error: unknown) => toast.error(errorText(error, t("The category could not be saved."))),
      );

  return (
    <Panel
      onClose={onClose}
      title={category?.name ?? t("New category")}
      sub={t("Movies, series and channels grouped your way.")}
      footer={
        <>
          {category && (
            <ConfirmInline
              className="mr-auto"
              label={remove.isPending ? t("Deleting") : t("Delete")}
              question={t("The titles themselves stay in your catalogue.")}
              busy={busy}
              onConfirm={() =>
                remove.mutate(category.id, {
                  onSuccess: onBack,
                  onError: (error) => toast.error(errorText(error, t("The category could not be deleted."))),
                })
              }
            />
          )}
          <Button variant="outline" disabled={busy} onClick={onBack}>
            {t("All categories")}
          </Button>
          <Button disabled={busy || problem !== null} aria-busy={save.isPending} onClick={submit}>
            {save.isPending && <LoaderCircle className="animate-spin" aria-hidden />}
            {!save.isPending ? t("Save") : automatic ? t("Finding titles") : t("Saving")}
          </Button>
        </>
      }
    >
      <Field label={t("Name")}>
        {(id) => <Input id={id} value={name} onChange={(event) => setName(event.target.value)} />}
      </Field>

      <div role="group" aria-label={t("Icon")}>
        <div className="mb-2.5 font-semibold">{t("Icon")}</div>
        <div className="flex flex-wrap gap-2">
          {icons.map((key) => {
            const { icon: Icon, label } = categoryIcon(key);
            return (
              <button
                key={key}
                type="button"
                aria-label={t(label)}
                aria-pressed={key === icon}
                onClick={() => setIcon(key)}
                className={cn(
                  "grid size-12 place-items-center rounded-lg",
                  key === icon ? "bg-primary text-primary-foreground" : "bg-secondary hover:bg-border",
                )}
              >
                <Icon className="size-5" strokeWidth={1.8} aria-hidden />
              </button>
            );
          })}
        </div>
      </div>

      <div>
        <RadioList<"manual" | "automatic">
          label={t("How it fills")}
          value={mode}
          onChange={setMode}
          options={[
            { value: "manual", title: t("By hand"), sub: t("You add titles from Browse") },
            { value: "automatic", title: t("Automatically"), sub: t("Rules pick titles at every refresh") },
          ]}
        />
        {emptying && (
          <p role="alert" className="mt-2 text-destructive">
            {tn(
              countOf(category),
              "Saving removes the {n} title added by hand.",
              "Saving removes the {n} titles added by hand.",
            )}
          </p>
        )}
      </div>

      <div role="group" aria-label={t("Contains")}>
        <div className="mb-1 font-semibold">{t("Contains")}</div>
        <div className="flex flex-wrap gap-x-6.5">
          {TYPES.map((type) => (
            <CheckRow
              key={type}
              bordered={false}
              title={CONTENT_TYPES[type].label}
              checked={types.includes(type)}
              onChange={(on) => setTypes(on ? [...types, type] : types.filter((item) => item !== type))}
            />
          ))}
        </div>
      </div>

      {automatic && (
        <>
          <div className="flex flex-col gap-3 rounded-xl bg-background p-4.5">
            <label className="flex flex-wrap items-center gap-2.5 font-semibold">
              {t("Titles that match")}
              <NativeSelect value={logic} onChange={(event) => setLogic(event.target.value === "and" ? "and" : "or")}>
                <option value="or">{t("any rule")}</option>
                <option value="and">{t("every rule")}</option>
              </NativeSelect>
            </label>
            {rules.map((rule, index) => (
              <div key={index} className="flex items-center gap-2">
                <div className="flex min-w-0 flex-1 flex-wrap gap-2">
                  <NativeSelect
                    aria-label={t("Rule {n}, how it matches", { n: index + 1 })}
                    className="flex-[1_1_150px]"
                    value={rule.match}
                    onChange={(event) => setRule(index, { match: event.target.value })}
                  >
                    {MATCHES.map(([value, label]) => (
                      <option key={value} value={value}>
                        {t(label)}
                      </option>
                    ))}
                  </NativeSelect>
                  <Input
                    aria-label={t("Rule {n}, text", { n: index + 1 })}
                    className="flex-[1_1_150px]"
                    value={rule.value}
                    onChange={(event) => setRule(index, { value: event.target.value })}
                  />
                </div>
                <Button
                  variant="ghost"
                  size="icon"
                  aria-label={t("Remove rule {n}", { n: index + 1 })}
                  onClick={() => setRules(rules.filter((_, position) => position !== index))}
                >
                  <X aria-hidden />
                </Button>
              </div>
            ))}
            <Button
              variant="outline"
              className="self-start"
              onClick={() => setRules([...rules, { match: "contains", value: "" }])}
            >
              <Plus aria-hidden />
              {t("Add a rule")}
            </Button>
          </div>

          <div className="border-b">
            <label className="flex min-h-[76px] items-center justify-between gap-4 border-t py-3.5 font-semibold">
              {t("Added in the last")}
              <NativeSelect value={days} onChange={(event) => setDays(Number(event.target.value))}>
                {[...new Set([...DAYS, days])]
                  .sort((a, b) => a - b)
                  .map((value) => (
                    <option key={value} value={value}>
                      {value === 0 ? t("Any time") : tn(value, "{n} day", "{n} days")}
                    </option>
                  ))}
              </NativeSelect>
            </label>
            <SwitchRow
              title={t("Apply source filters")}
              sub={t("Leaves out groups you have hidden")}
              checked={follow}
              onChange={setFollow}
            />
            <SwitchRow
              title={t("Tell me on Telegram")}
              sub={t("Sends a message when a new title matches")}
              checked={notify}
              onChange={setNotify}
            />
            {notify && telegramNote && <p className="pb-3.5 text-sm text-muted-foreground">{telegramNote}</p>}
          </div>
        </>
      )}
      {problem && (name || rules.length > 0) && <p className="text-muted-foreground">{problem}</p>}
    </Panel>
  );
}
