import { useState, type FormEvent } from "react";
import { Plus } from "lucide-react";

import type { GroupFilterRule } from "@/api/types";
import { CheckRow, Field } from "@/components/common/fields";
import { Button } from "@/components/ui/button";
import { Input, NativeSelect } from "@/components/ui/input";
import { t, tn } from "@/i18n";
import { matchesRule } from "@/lib/filterRules";

import { MATCH_OPTIONS, type RuleTarget } from "./ruleText";

export function AddRuleForm({
  groupNames,
  onAdd,
}: {
  groupNames: string[];
  onAdd: (target: RuleTarget, rule: GroupFilterRule) => void;
}) {
  const [type, setType] = useState("exclude");
  const [target, setTarget] = useState<RuleTarget>("groups");
  const [match, setMatch] = useState("contains");
  const [value, setValue] = useState("");
  const [caseSensitive, setCaseSensitive] = useState(false);

  const rule: GroupFilterRule = {
    type,
    match,
    value: match === "regex" ? value : value.trim(),
    case_sensitive: caseSensitive,
  };
  const ready = Boolean(value.trim());

  let hint = "";
  if (ready && target === "groups") {
    const matches = groupNames.filter((name) => matchesRule(name, rule)).length;
    hint = tn(matches, "Matches {n} group", "Matches {n} groups");
  } else if (ready) {
    hint = t("Titles are checked when the playlist is made");
  }

  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (!ready) return;
    onAdd(target, rule);
    setValue("");
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-3.5 rounded-2xl bg-card p-5">
      <h3 className="text-base font-semibold">{t("Add a rule")}</h3>
      <div className="grid gap-3 sm:grid-cols-3">
        <Field label={t("Action")}>
          {(id) => (
            <NativeSelect id={id} value={type} onChange={(event) => setType(event.target.value)}>
              <option value="exclude">{t("Hide")}</option>
              <option value="include">{t("Keep only")}</option>
            </NativeSelect>
          )}
        </Field>
        <Field label={t("Look at")}>
          {(id) => (
            <NativeSelect id={id} value={target} onChange={(event) => setTarget(event.target.value as RuleTarget)}>
              <option value="groups">{t("Group names")}</option>
              <option value="channels">{t("Titles")}</option>
            </NativeSelect>
          )}
        </Field>
        <Field label={t("Whose name")}>
          {(id) => (
            <NativeSelect id={id} value={match} onChange={(event) => setMatch(event.target.value)}>
              {MATCH_OPTIONS.map((option) => (
                <option key={option.value} value={option.value}>
                  {t(option.label)}
                </option>
              ))}
            </NativeSelect>
          )}
        </Field>
      </div>
      <Field label={t("Text")}>
        {(id) => (
          <Input
            id={id}
            value={value}
            placeholder={t("For example {text}", { text: match === "regex" ? "^(FR|BE)" : "ADULT" })}
            onChange={(event) => setValue(event.target.value)}
          />
        )}
      </Field>
      <CheckRow checked={caseSensitive} onChange={setCaseSensitive} title={t("Capitals must match")} bordered={false} />
      <div className="flex flex-wrap items-center justify-between gap-3">
        <span aria-live="polite" className="text-sm text-muted-foreground">
          {hint}
        </span>
        <Button type="submit" disabled={!ready}>
          <Plus aria-hidden />
          {t("Add rule")}
        </Button>
      </div>
    </form>
  );
}
