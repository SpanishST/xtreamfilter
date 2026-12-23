import { useState, type FormEvent } from "react";
import { Plus } from "lucide-react";

import type { GroupFilterRule } from "@/api/types";
import { CheckRow, Field } from "@/components/common/fields";
import { Button } from "@/components/ui/button";
import { Input, NativeSelect } from "@/components/ui/input";
import { matchesRule } from "@/lib/filterRules";
import { plural } from "@/lib/format";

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
    hint = `Matches ${plural(groupNames.filter((name) => matchesRule(name, rule)).length, "group")}`;
  } else if (ready) {
    hint = "Titles are checked when the playlist is made";
  }

  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (!ready) return;
    onAdd(target, rule);
    setValue("");
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-3.5 rounded-2xl bg-card p-5">
      <h3 className="text-base font-semibold">Add a rule</h3>
      <div className="grid gap-3 sm:grid-cols-3">
        <Field label="Action">
          {(id) => (
            <NativeSelect id={id} value={type} onChange={(event) => setType(event.target.value)}>
              <option value="exclude">Hide</option>
              <option value="include">Keep only</option>
            </NativeSelect>
          )}
        </Field>
        <Field label="Look at">
          {(id) => (
            <NativeSelect id={id} value={target} onChange={(event) => setTarget(event.target.value as RuleTarget)}>
              <option value="groups">Group names</option>
              <option value="channels">Titles</option>
            </NativeSelect>
          )}
        </Field>
        <Field label="Whose name">
          {(id) => (
            <NativeSelect id={id} value={match} onChange={(event) => setMatch(event.target.value)}>
              {MATCH_OPTIONS.map((option) => (
                <option key={option.value} value={option.value}>
                  {option.label}
                </option>
              ))}
            </NativeSelect>
          )}
        </Field>
      </div>
      <Field label="Text">
        {(id) => (
          <Input
            id={id}
            value={value}
            placeholder={match === "regex" ? "For example ^(FR|BE)" : "For example ADULT"}
            onChange={(event) => setValue(event.target.value)}
          />
        )}
      </Field>
      <CheckRow checked={caseSensitive} onChange={setCaseSensitive} title="Capitals must match" bordered={false} />
      <div className="flex flex-wrap items-center justify-between gap-3">
        <span aria-live="polite" className="text-sm text-muted-foreground">
          {hint}
        </span>
        <Button type="submit" disabled={!ready}>
          <Plus aria-hidden />
          Add rule
        </Button>
      </div>
    </form>
  );
}
