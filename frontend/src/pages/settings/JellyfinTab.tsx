import { useState, type FormEvent } from "react";

import { useJellyfinConfig, useSaveJellyfin, useTestJellyfin } from "@/api/hooks/settings";
import type { JellyfinConfig } from "@/api/types";
import { Field } from "@/components/common/fields";
import { SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Loading, Problem } from "@/components/common/states";
import { Input } from "@/components/ui/input";
import { t } from "@/i18n";
import { serverText } from "@/i18n/server";
import { errorText } from "@/lib/format";
import { normaliseHost } from "@/lib/sources";

import { discardDraft, useDraft } from "./drafts";
import { FormFooter, type Outcome } from "./FormFooter";

const DRAFT = "jellyfin";

function JellyfinForm({ config }: { config: JellyfinConfig }) {
  const save = useSaveJellyfin();
  const test = useTestJellyfin();
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const { form, dirty, set: change, settle } = useDraft(DRAFT, {
    enabled: config.enabled ?? false,
    url: config.base_url ?? "",
    key: "",
    afterFile: config.trigger_file ?? false,
    afterQueue: config.trigger_queue ?? false,
  });
  const set = (patch: Partial<typeof form>) => {
    change(patch);
    setOutcome(null);
  };
  const server = () => ({
    base_url: normaliseHost(form.url),
    ...(form.key.trim() ? { api_key: form.key.trim() } : {}),
  });

  const submit = (event: FormEvent) => {
    event.preventDefault();
    // A promise: these run even if another tab is opened meanwhile.
    save
      .mutateAsync({ ...server(), enabled: form.enabled, trigger_file: form.afterFile, trigger_queue: form.afterQueue })
      .then(() => {
        settle(form);
        setOutcome({ ok: true, text: t("Saved") });
      })
      .catch((error: unknown) => setOutcome({ ok: false, text: errorText(error, t("The settings could not be saved.")) }));
  };

  const runTest = () => {
    setOutcome({ ok: true, text: t("Contacting Jellyfin") });
    test.mutate(server(), {
      onSuccess: (data) => {
        const text = serverText(data.message || "Connected to Jellyfin");
        setOutcome({ ok: true, text: dirty ? `${text}. ${t("Not saved yet.")}` : text });
      },
      onError: (error) => setOutcome({ ok: false, text: errorText(error, t("Jellyfin could not be reached.")) }),
    });
  };

  const hint = config.api_key_masked?.replace(/^\*+/, "••••••••••");
  return (
    <form onSubmit={submit} className="flex flex-col gap-8" noValidate autoComplete="off">
      <SettingsColumns>
        <SettingsSection title={t("Server")} sub={t("New files show up in Jellyfin without waiting for its own scan.")}>
          <SwitchRow title={t("Use Jellyfin")} checked={form.enabled} onChange={(enabled) => set({ enabled })} />
          <Field label={t("Server address")} className="border-t py-3.5">
            {(id) => (
              <Input
                id={id}
                inputMode="url"
                placeholder="http://jellyfin.local:8096"
                value={form.url}
                onChange={(event) => set({ url: event.target.value })}
              />
            )}
          </Field>
          <Field
            label={t("API key")}
            help={
              hint
                ? t("Saved. Leave empty to keep the current one.")
                : t("Create one in Jellyfin, under Dashboard, API Keys.")
            }
            className="border-t py-3.5"
          >
            {(id) => (
              <Input
                id={id}
                type="password"
                autoComplete="new-password"
                placeholder={hint}
                value={form.key}
                onChange={(event) => set({ key: event.target.value })}
              />
            )}
          </Field>
        </SettingsSection>
        <SettingsSection title={t("Scan the library")} sub={t("Asks Jellyfin to look for new files.")}>
          <SwitchRow title={t("After each file")} checked={form.afterFile} onChange={(afterFile) => set({ afterFile })} />
          <SwitchRow
            title={t("When the queue is finished")}
            sub={t("One scan for the whole queue")}
            checked={form.afterQueue}
            onChange={(afterQueue) => set({ afterQueue })}
          />
        </SettingsSection>
      </SettingsColumns>
      <FormFooter
        outcome={outcome}
        testLabel={t("Test connection")}
        onTest={runTest}
        testDisabled={test.isPending || !form.url.trim()}
        saving={save.isPending}
        dirty={dirty}
        onDiscard={() => {
          discardDraft(DRAFT);
          setOutcome(null);
        }}
      />
    </form>
  );
}

export function JellyfinTab() {
  const config = useJellyfinConfig();
  if (config.isError) return <Problem error={config.error} onRetry={() => void config.refetch()} />;
  if (!config.data) return <Loading />;
  return <JellyfinForm config={config.data} />;
}
