import { useState, type FormEvent } from "react";

import { useSaveTelegram, useTelegramBotStatus, useTelegramConfig, useTestTelegram } from "@/api/hooks/settings";
import type { TelegramBotStatus, TelegramConfig } from "@/api/types";
import { Field } from "@/components/common/fields";
import { SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Loading, Problem } from "@/components/common/states";
import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";
import { t } from "@/i18n";
import { serverText } from "@/i18n/server";
import { errorText } from "@/lib/format";

import { discardDraft, useDraft } from "./drafts";
import { FormFooter, type Outcome } from "./FormFooter";

const splitIds = (text: string) => text.split(/[\s,]+/).filter(Boolean);

function botState(status: TelegramBotStatus | undefined, wanted: boolean): string {
  if (!wanted) return t("Off. Nobody can use the bot from a chat.");
  if (!status?.interactive_enabled) return t("Starts when you save");
  if (status.running) return status.bot_username ? t("Running as @{name}", { name: status.bot_username }) : t("Running");
  if (!status.error) return t("Starting");
  const problem = t("Not running: {reason}.", { reason: serverText(status.error.replace(/\.$/, "")) });
  return status.retrying ? `${problem} ${t("Trying again on its own.")}` : problem;
}

const DRAFT = "telegram";

function TelegramForm({ config }: { config: TelegramConfig }) {
  const status = useTelegramBotStatus();
  const save = useSaveTelegram();
  const test = useTestTelegram();
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const { form, dirty, set: change, settle } = useDraft(DRAFT, {
    token: "",
    alerts: config.enabled ?? false,
    chatId: config.chat_id ?? "",
    bot: config.interactive_enabled ?? false,
    users: (config.allowed_chat_ids ?? []).join(", "),
    admins: (config.admin_chat_ids ?? []).join(", "),
  });
  const set = (patch: Partial<typeof form>) => {
    change(patch);
    setOutcome(null);
  };

  const submit = (event: FormEvent) => {
    event.preventDefault();
    // A promise: these run even if another tab is opened meanwhile.
    save
      .mutateAsync({
        enabled: form.alerts,
        chat_id: form.chatId.trim(),
        interactive_enabled: form.bot,
        allowed_chat_ids: splitIds(form.users),
        admin_chat_ids: splitIds(form.admins),
        // Left out, the saved token stays.
        ...(form.token.trim() ? { bot_token: form.token.trim() } : {}),
      })
      .then(() => {
        settle(form);
        setOutcome({ ok: true, text: t("Saved") });
      })
      .catch((error: unknown) => setOutcome({ ok: false, text: errorText(error, t("The settings could not be saved.")) }));
  };

  const runTest = () => {
    setOutcome({ ok: true, text: t("Sending") });
    const token = form.token.trim();
    test.mutate(
      { chat_id: form.chatId.trim(), ...(token ? { bot_token: token } : {}) },
      {
        onSuccess: () => setOutcome({ ok: true, text: `${t("Test sent. Check your chat.")}${dirty ? ` ${t("Not saved yet.")}` : ""}` }),
        onError: (error) => setOutcome({ ok: false, text: errorText(error, t("The test could not be sent.")) }),
      },
    );
  };

  const hint = config.bot_token_masked?.replace(/^\*+/, "••••••••••");
  return (
    <form onSubmit={submit} className="flex flex-col gap-8" noValidate autoComplete="off">
      <SettingsColumns>
        <SettingsSection title={t("Bot")} sub={t("Create it with @BotFather. Alerts and the chat bot share it.")}>
          <Field
            label={t("Token")}
            help={
              hint
                ? t("Saved. Leave empty to keep the current one.")
                : t("@BotFather gives it to you when the bot is created.")
            }
            className="border-t py-3.5"
          >
            {(id) => (
              <Input
                id={id}
                type="password"
                autoComplete="new-password"
                placeholder={hint ?? "123456789:ABC…"}
                value={form.token}
                onChange={(event) => set({ token: event.target.value })}
              />
            )}
          </Field>
        </SettingsSection>
        <SettingsSection title={t("Alerts")} sub={t("Messages XtreamFilter sends you.")}>
          <SwitchRow
            title={t("Send alerts")}
            sub={t("New titles in your categories, monitored episodes and finished downloads")}
            checked={form.alerts}
            onChange={(alerts) => set({ alerts })}
          />
          <Field
            label={t("Chat ID")}
            help={t("@userinfobot tells you yours. A group or channel works too.")}
            className="border-t py-3.5"
          >
            {(id) => <Input id={id} value={form.chatId} onChange={(event) => set({ chatId: event.target.value })} />}
          </Field>
        </SettingsSection>
        <SettingsSection title={t("Chat bot")} sub={t("Search, download and monitor without opening this page.")}>
          <SwitchRow
            title={t("Answer commands")}
            sub={botState(status.data, form.bot)}
            checked={form.bot}
            onChange={(bot) => set({ bot })}
          />
          <Field
            label={<span className="text-[15px] font-semibold text-foreground">{t("Who can use it")}</span>}
            help={t("Chat IDs separated by commas. Anyone else is shown their own ID.")}
            className="border-t py-3.5"
          >
            {(id) => <Textarea id={id} value={form.users} onChange={(event) => set({ users: event.target.value })} />}
          </Field>
          <Field
            label={
              <span className="text-[15px] font-semibold text-foreground">{t("Who can also refresh the catalogue")}</span>
            }
            help={t("Chat IDs separated by commas. The alerts chat always can.")}
            className="border-t py-3.5"
          >
            {(id) => <Textarea id={id} value={form.admins} onChange={(event) => set({ admins: event.target.value })} />}
          </Field>
        </SettingsSection>
      </SettingsColumns>
      <FormFooter
        outcome={outcome}
        testLabel={t("Send a test")}
        onTest={runTest}
        testDisabled={test.isPending || !(form.token.trim() || config.bot_token_masked) || !form.chatId.trim()}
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

export function TelegramTab() {
  const config = useTelegramConfig();
  if (config.isError) return <Problem error={config.error} onRetry={() => void config.refetch()} />;
  if (!config.data) return <Loading />;
  return <TelegramForm config={config.data} />;
}
