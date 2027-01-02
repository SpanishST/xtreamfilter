import { useState, type FormEvent, type ReactNode } from "react";
import { Check, Clock, TriangleAlert } from "lucide-react";
import { toast } from "sonner";

import {
  useDeleteWebhook,
  useSaveWebhook,
  useTestWebhook,
  useWebhookDeliveries,
  useWebhooks,
} from "@/api/hooks/settings";
import type { WebhookDelivery, WebhookEndpoint } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { CheckRow, Field } from "@/components/common/fields";
import { SettingsColumns, SettingsSection, SwitchRow } from "@/components/common/Section";
import { Segmented } from "@/components/common/Segmented";
import { Loading, Problem } from "@/components/common/states";
import { Input } from "@/components/ui/input";
import { phrase, t, tn, type PlainText } from "@/i18n";
import { serverText } from "@/i18n/server";
import { errorText, formatAgo } from "@/lib/format";

import { discardDraft, useDraft, useDraftKeys } from "./drafts";
import { FormFooter, type Outcome } from "./FormFooter";

const NEW = "new";
const DRAFTS = "webhooks|";

/** Keep in sync with WEBHOOK_EVENTS in `app/services/webhook_service.py`. */
const EVENTS: Record<string, PlainText> = {
  "cache.refresh.started": phrase("Refresh started"),
  "cache.refresh.completed": phrase("Refresh finished"),
  "cache.refresh.failed": phrase("Refresh failed"),
  "cache.refresh.cancelled": phrase("Refresh cancelled"),
  "cart.item.added": phrase("Added to cart"),
  "download.queue.started": phrase("Queue started"),
  "download.queue.completed": phrase("Queue finished"),
  "download.item.started": phrase("Download started"),
  "download.item.completed": phrase("Download finished"),
  "download.item.failed": phrase("Download failed"),
  "download.item.cancelled": phrase("Download cancelled"),
};
const EVENT_KEYS = Object.keys(EVENTS);

function DeliveryRow({ delivery }: { delivery: WebhookDelivery }) {
  const delivered = Boolean(delivery.delivered_at) || delivery.status === "delivered";
  const failed = delivery.status === "failed" || delivery.status === "cancelled";
  const Icon = delivered ? Check : failed ? TriangleAlert : Clock;
  let sub = delivered ? t("Delivered") : failed ? t("Not delivered") : t("Waiting for another attempt");
  if (delivery.last_status_code) sub += `, ${t("answer {code}", { code: delivery.last_status_code })}`;
  if ((delivery.attempts ?? 0) > 1) sub += `, ${tn(delivery.attempts ?? 0, "{n} attempt", "{n} attempts")}`;
  if (!delivered && delivery.last_error) sub += `. ${serverText(delivery.last_error)}`;
  const event = EVENTS[delivery.event_name ?? ""];
  return (
    <li className="flex min-h-14 items-center gap-3.5 border-t py-2">
      <Icon
        aria-hidden
        className={
          delivered
            ? "size-[18px] shrink-0 text-success"
            : failed
              ? "size-[18px] shrink-0 text-destructive"
              : "size-[18px] shrink-0 text-muted-foreground"
        }
      />
      <span className="min-w-0 flex-1">
        <span className="block">{event ? t(event) : delivery.event_name}</span>
        <span className="block text-sm break-words text-muted-foreground">{sub}</span>
      </span>
      <span className="shrink-0 text-sm text-muted-foreground">{formatAgo(delivery.created_at)}</span>
    </li>
  );
}

function EndpointForm({
  endpoint,
  picker,
  onSaved,
  onDeleted,
}: {
  endpoint?: WebhookEndpoint;
  picker: ReactNode;
  onSaved: (id: string) => void;
  onDeleted: () => void;
}) {
  const deliveries = useWebhookDeliveries();
  const save = useSaveWebhook();
  const remove = useDeleteWebhook();
  const test = useTestWebhook();
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const draft = DRAFTS + (endpoint?.id ?? NEW);
  const { form, dirty, set: change, settle } = useDraft(draft, {
    name: endpoint?.name ?? "",
    url: endpoint?.url ?? "",
    secret: "",
    enabled: endpoint?.enabled ?? true,
    events: endpoint?.events ?? EVENT_KEYS,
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
        endpointId: endpoint?.id ?? null,
        payload: { ...form, name: form.name.trim(), url: form.url.trim() },
      })
      .then((data) => {
        // Saving a new address remounts the form under its id.
        if (endpoint) {
          settle(form);
          setOutcome({ ok: true, text: t("Saved") });
        } else {
          discardDraft(draft);
          toast.success(t("Address saved"));
        }
        if (data.endpoint?.id) onSaved(data.endpoint.id);
      })
      .catch((error: unknown) => setOutcome({ ok: false, text: errorText(error, t("The address could not be saved.")) }));
  };

  const runTest = () => {
    setOutcome({ ok: true, text: t("Sending") });
    test.mutate(
      { endpointId: endpoint?.id, url: form.url.trim(), ...(form.secret ? { secret: form.secret } : {}) },
      {
        onSuccess: (data) => {
          const text = data.status_code ? t("Test received, answer {code}", { code: data.status_code }) : t("Test sent");
          setOutcome({ ok: true, text: dirty ? `${text}. ${t("Not saved yet.")}` : text });
        },
        onError: (error) => setOutcome({ ok: false, text: errorText(error, t("The test was not received.")) }),
      },
    );
  };

  const history = deliveries.data?.deliveries ?? [];
  return (
    <form onSubmit={submit} className="flex flex-col gap-8" noValidate autoComplete="off">
      <SettingsColumns>
        <SettingsSection title={t("Endpoints")} sub={t("Each address receives only the events you tick for it.")}>
          <div className="border-t py-3.5">{picker}</div>
          <div className="grid gap-3.5 border-t py-3.5 sm:grid-cols-[1fr_1.6fr]">
            <Field label={t("Name")}>
              {(id) => (
                <Input
                  id={id}
                  placeholder={t("For example Home server")}
                  value={form.name}
                  onChange={(event) => set({ name: event.target.value })}
                />
              )}
            </Field>
            <Field label={t("Address")}>
              {(id) => (
                <Input
                  id={id}
                  inputMode="url"
                  placeholder="https://example.com/webhook"
                  value={form.url}
                  onChange={(event) => set({ url: event.target.value })}
                />
              )}
            </Field>
          </div>
          <Field
            label={t("Signing secret")}
            help={
              endpoint?.secret_configured
                ? t("Saved. Leave empty to keep the current one.")
                : t("Optional. Requests are signed with HMAC-SHA256.")
            }
            className="border-t py-3.5"
          >
            {(id) => (
              <Input
                id={id}
                type="password"
                autoComplete="new-password"
                placeholder={endpoint?.secret_configured ? "••••••••••" : t("None")}
                value={form.secret}
                onChange={(event) => set({ secret: event.target.value })}
              />
            )}
          </Field>
          <SwitchRow title={t("Send to this address")} checked={form.enabled} onChange={(enabled) => set({ enabled })} />
        </SettingsSection>
        <SettingsSection title={t("Events")}
          sub={t("{done} of {total} are sent.", { done: form.events.length, total: EVENT_KEYS.length })}
        >
          <div className="grid border-t py-2 sm:grid-cols-2 sm:gap-x-6">
            {EVENT_KEYS.map((key) => (
              <CheckRow
                key={key}
                bordered={false}
                title={t(EVENTS[key])}
                checked={form.events.includes(key)}
                onChange={(on) =>
                  // Keep the server's order whatever the order of the clicks.
                  set({ events: EVENT_KEYS.filter((item) => (item === key ? on : form.events.includes(item))) })
                }
              />
            ))}
          </div>
        </SettingsSection>
        {history.length > 0 && (
          <SettingsSection title={t("Last deliveries")} sub={t("For every address, newest first.")}>
            <ul>
              {history.slice(0, 8).map((delivery, index) => (
                <DeliveryRow key={delivery.id ?? index} delivery={delivery} />
              ))}
            </ul>
          </SettingsSection>
        )}
      </SettingsColumns>
      <FormFooter
        outcome={outcome}
        testLabel={t("Send a test")}
        onTest={runTest}
        testDisabled={!form.url.trim() || test.isPending}
        saving={save.isPending}
        dirty={dirty}
        onDiscard={() => {
          discardDraft(draft);
          setOutcome(null);
        }}
        saveDisabled={!form.name.trim() || !form.url.trim() || form.events.length === 0}
      >
        {endpoint && (
          <span className="mr-auto">
            <ConfirmInline
              label={t("Delete endpoint")}
              question={t("Stop sending to {name}?", { name: endpoint.name })}
              busy={remove.isPending}
              onConfirm={() =>
                remove.mutate(endpoint.id, {
                  onSuccess: () => {
                    discardDraft(draft);
                    onDeleted();
                  },
                  onError: (error) => setOutcome({ ok: false, text: errorText(error, t("It could not be deleted.")) }),
                })
              }
            />
          </span>
        )}
      </FormFooter>
    </form>
  );
}

export function WebhooksTab() {
  const webhooks = useWebhooks();
  const drafts = useDraftKeys();
  // Come back to the address that was being changed.
  const [chosen, setChosen] = useState<string | null>(
    () => drafts.find((key) => key.startsWith(DRAFTS))?.slice(DRAFTS.length) ?? null,
  );
  if (webhooks.isError) return <Problem error={webhooks.error} onRetry={() => void webhooks.refetch()} />;
  if (!webhooks.data) return <Loading />;
  const endpoints = webhooks.data.endpoints ?? [];
  const endpoint = chosen === NEW ? undefined : (endpoints.find((item) => item.id === chosen) ?? endpoints[0]);
  const picker =
    endpoints.length > 0 ? (
      <Segmented
        label={t("Endpoint")}
        className="max-md:[&>button]:flex-none"
        value={endpoint?.id ?? NEW}
        onChange={setChosen}
        options={[
          ...endpoints.map((item) => ({
            value: item.id,
            label: drafts.includes(DRAFTS + item.id)
              ? t("{name} (unsaved)", { name: item.name || item.url })
              : item.name || item.url,
          })),
          { value: NEW, label: t("Add another") },
        ]}
      />
    ) : (
      <span className="text-muted-foreground">{t("No address yet. Fill in the first one.")}</span>
    );
  return (
    <EndpointForm
      key={endpoint?.id ?? NEW}
      endpoint={endpoint}
      picker={picker}
      onSaved={setChosen}
      onDeleted={() => setChosen(null)}
    />
  );
}
