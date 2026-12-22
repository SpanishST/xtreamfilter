import { useState, type FormEvent } from "react";

import { useJellyfinConfig, useSaveJellyfin, useTestJellyfin } from "@/api/hooks/settings";
import type { JellyfinConfig } from "@/api/types";
import { Field } from "@/components/common/fields";
import { SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Loading, Problem } from "@/components/common/states";
import { Input } from "@/components/ui/input";
import { errorText } from "@/lib/format";
import { normaliseHost } from "@/lib/sources";

import { FormFooter, type Outcome } from "./FormFooter";

function JellyfinForm({ config }: { config: JellyfinConfig }) {
  const save = useSaveJellyfin();
  const test = useTestJellyfin();
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const [form, setForm] = useState({
    enabled: config.enabled ?? false,
    url: config.base_url ?? "",
    key: "",
    afterFile: config.trigger_file ?? false,
    afterQueue: config.trigger_queue ?? false,
  });
  const set = (patch: Partial<typeof form>) => {
    setForm((current) => ({ ...current, ...patch }));
    setOutcome(null);
  };
  const server = () => ({
    base_url: normaliseHost(form.url),
    ...(form.key.trim() ? { api_key: form.key.trim() } : {}),
  });

  const submit = (event: FormEvent) => {
    event.preventDefault();
    save.mutate(
      { ...server(), enabled: form.enabled, trigger_file: form.afterFile, trigger_queue: form.afterQueue },
      {
        onSuccess: () => {
          set({ key: "" });
          setOutcome({ ok: true, text: "Saved" });
        },
        onError: (error) => setOutcome({ ok: false, text: errorText(error, "The settings could not be saved.") }),
      },
    );
  };

  const runTest = () => {
    setOutcome({ ok: true, text: "Contacting Jellyfin" });
    test.mutate(server(), {
      onSuccess: (data) => setOutcome({ ok: true, text: data.message || "Connected to Jellyfin" }),
      onError: (error) => setOutcome({ ok: false, text: errorText(error, "Jellyfin could not be reached.") }),
    });
  };

  const hint = config.api_key_masked?.replace(/^\*+/, "••••••••••");
  return (
    <form onSubmit={submit} className="flex flex-col gap-8" noValidate autoComplete="off">
      <SettingsColumns>
        <SettingsSection title="Server" sub="New files show up in Jellyfin without waiting for its own scan.">
          <SwitchRow title="Use Jellyfin" checked={form.enabled} onChange={(enabled) => set({ enabled })} />
          <Field label="Server address" className="border-t py-3.5">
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
            label="API key"
            help={hint ? "Saved. Leave empty to keep the current one." : "Create one in Jellyfin, under Dashboard, API Keys."}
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
        <SettingsSection title="Scan the library" sub="Asks Jellyfin to look for new files.">
          <SwitchRow title="After each file" checked={form.afterFile} onChange={(afterFile) => set({ afterFile })} />
          <SwitchRow
            title="When the queue is finished"
            sub="One scan for the whole queue"
            checked={form.afterQueue}
            onChange={(afterQueue) => set({ afterQueue })}
          />
        </SettingsSection>
      </SettingsColumns>
      <FormFooter
        outcome={outcome}
        testLabel="Test connection"
        onTest={runTest}
        testDisabled={test.isPending || !form.url.trim()}
        saving={save.isPending}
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
