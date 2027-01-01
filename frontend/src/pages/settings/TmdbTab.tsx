import { useState, type FormEvent } from "react";

import { useSaveTmdb, useTestTmdb, useTmdbConfig } from "@/api/hooks/settings";
import type { TmdbConfig } from "@/api/types";
import logo from "@/assets/tmdb.svg";
import { Field } from "@/components/common/fields";
import { SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Loading, Problem } from "@/components/common/states";
import { Input } from "@/components/ui/input";
import { rich, t } from "@/i18n";
import { serverText } from "@/i18n/server";
import { errorText } from "@/lib/format";

import { discardDraft, useDraft } from "./drafts";
import { FormFooter, type Outcome } from "./FormFooter";

const DRAFT = "tmdb";

function TmdbForm({ config }: { config: TmdbConfig }) {
  const save = useSaveTmdb();
  const test = useTestTmdb();
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const { form, dirty, set: change, settle } = useDraft(DRAFT, { enabled: config.enabled, key: "" });
  const saved = Boolean(config.api_key_masked);
  const key = form.key.trim();
  const sent = key ? { api_key: key } : {};
  const set = (patch: Partial<typeof form>) => {
    change(patch);
    setOutcome(null);
  };

  const submit = (event: FormEvent) => {
    event.preventDefault();
    // A promise: these run even if another tab is opened meanwhile.
    save
      .mutateAsync({ ...sent, enabled: form.enabled })
      .then(() => {
        settle(form);
        setOutcome({ ok: true, text: t("Saved") });
      })
      .catch((error: unknown) => setOutcome({ ok: false, text: errorText(error, t("The settings could not be saved.")) }));
  };

  const runTest = () => {
    setOutcome({ ok: true, text: t("Contacting TMDB") });
    test.mutate(sent, {
      onSuccess: (data) => {
        const text = serverText(data.message);
        setOutcome({ ok: true, text: dirty ? `${text}. ${t("Not saved yet.")}` : text });
      },
      onError: (error) => setOutcome({ ok: false, text: errorText(error, t("TMDB could not be reached.")) }),
    });
  };

  return (
    <form onSubmit={submit} className="flex flex-col gap-8" noValidate autoComplete="off">
      <SettingsColumns>
        <SettingsSection
          title={t("Details of movies and series")}
          sub={t("Without TMDB, the details are those your sources send.")}
        >
          <SwitchRow
            title={t("Use TMDB")}
            sub={t("Plots in your language, photos and parts of the cast")}
            checked={form.enabled}
            onChange={(enabled) => set({ enabled })}
          />
          <Field
            label={t("API key")}
            help={
              saved
                ? t("Saved. Leave empty to keep the current one.")
                : rich("Free with an account, on {page}. The key or the read access token both work.", {
                    page: (
                      <a
                        href="https://www.themoviedb.org/settings/api"
                        target="_blank"
                        rel="noreferrer"
                        className="text-foreground underline underline-offset-2"
                      >
                        themoviedb.org
                      </a>
                    ),
                  })
            }
            className="border-t py-3.5"
          >
            {(id) => (
              <Input
                id={id}
                type="password"
                autoComplete="new-password"
                placeholder={config.api_key_masked.replace(/^\*+/, "••••••••••")}
                value={form.key}
                // The first key is typed to be used.
                onChange={(event) =>
                  set({ key: event.target.value, ...(saved ? {} : { enabled: Boolean(event.target.value.trim()) }) })
                }
              />
            )}
          </Field>
        </SettingsSection>
        <SettingsSection title={t("About TMDB")} sub={t("This server sends it the TMDB ID of the titles you open.")}>
          <div className="flex flex-col items-start gap-3 border-t py-3.5">
            <img src={logo} alt="TMDB" className="h-4" />
            {/* The words that its terms of use ask for. */}
            <p lang="en" className="text-sm text-muted-foreground">
              This application uses TMDB and the TMDB APIs but is not endorsed, certified, or otherwise approved by TMDB.
            </p>
          </div>
        </SettingsSection>
      </SettingsColumns>
      <FormFooter
        outcome={outcome}
        testLabel={t("Test connection")}
        onTest={runTest}
        testDisabled={test.isPending || (!key && !saved)}
        saving={save.isPending}
        saveDisabled={form.enabled && !key && !saved}
        dirty={dirty}
        onDiscard={() => {
          discardDraft(DRAFT);
          setOutcome(null);
        }}
      />
    </form>
  );
}

export function TmdbTab() {
  const config = useTmdbConfig();
  if (config.isError) return <Problem error={config.error} onRetry={() => void config.refetch()} />;
  if (!config.data) return <Loading />;
  return <TmdbForm config={config.data} />;
}
