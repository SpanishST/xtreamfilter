import { useState } from "react";
import { toast } from "sonner";
import { Loader2, Plus, Trash2 } from "lucide-react";

import {
  useDeleteWebhook,
  useSaveWebhook,
  useTestWebhook,
  useWebhookDeliveries,
  useWebhooks,
  type WebhookPayload,
} from "@/api/hooks/settings";
import type { WebhookEndpoint } from "@/api/types";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ScrollArea } from "@/components/ui/scroll-area";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { cn } from "@/lib/utils";

const NEW_ENDPOINT = "__new__";

const WEBHOOK_EVENTS = [
  "cache.refresh.started",
  "cache.refresh.completed",
  "cache.refresh.failed",
  "cache.refresh.cancelled",
  "cart.item.added",
  "download.queue.started",
  "download.queue.completed",
  "download.item.started",
  "download.item.completed",
  "download.item.failed",
  "download.item.cancelled",
];

interface WebhookForm {
  name: string;
  url: string;
  secret: string;
  enabled: boolean;
  events: Set<string>;
}

const NEW_FORM: WebhookForm = {
  name: "",
  url: "",
  secret: "",
  enabled: true,
  events: new Set(WEBHOOK_EVENTS),
};

function endpointToForm(endpoint: WebhookEndpoint | undefined): WebhookForm {
  if (!endpoint) return { ...NEW_FORM, events: new Set(WEBHOOK_EVENTS) };
  return {
    name: endpoint.name,
    url: endpoint.url,
    secret: "",
    enabled: endpoint.enabled,
    events: new Set(endpoint.events),
  };
}

interface WebhooksDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

export function WebhooksDialog({ open, onOpenChange }: WebhooksDialogProps) {
  const webhooks = useWebhooks();
  const deliveries = useWebhookDeliveries();
  const save = useSaveWebhook();
  const remove = useDeleteWebhook();
  const test = useTestWebhook();

  const [endpointId, setEndpointId] = useState<string>(NEW_ENDPOINT);
  const [form, setForm] = useState<WebhookForm>(NEW_FORM);
  const [status, setStatus] = useState<{ kind: "success" | "error" | "info"; message: string } | null>(null);
  const [confirmDelete, setConfirmDelete] = useState(false);

  const endpoints = webhooks.data?.endpoints ?? [];
  const selected = endpoints.find((e) => e.id === endpointId);

  const selectEndpoint = (value: string) => {
    setEndpointId(value);
    setForm(endpointToForm(endpoints.find((e) => e.id === value)));
    setStatus(null);
  };

  const toggleEvent = (event: string) => {
    setForm((prev) => {
      const events = new Set(prev.events);
      if (events.has(event)) events.delete(event);
      else events.add(event);
      return { ...prev, events };
    });
  };

  const submit = () => {
    const payload: WebhookPayload = {
      name: form.name.trim(),
      url: form.url.trim(),
      enabled: form.enabled,
      events: [...form.events],
      secret: form.secret,
    };
    const id = endpointId === NEW_ENDPOINT ? null : endpointId;
    save.mutate(
      { endpointId: id, payload },
      {
        onSuccess: (data) => {
          setStatus({ kind: "success", message: "Webhook endpoint saved" });
          setForm((prev) => ({ ...prev, secret: "" }));
          if (!id && data.endpoint?.id) setEndpointId(data.endpoint.id);
          void webhooks.refetch();
        },
        onError: (error) => {
          setStatus({ kind: "error", message: error instanceof Error ? error.message : "Could not save webhook" });
        },
      },
    );
  };

  const runDelete = () => {
    if (endpointId === NEW_ENDPOINT) return;
    remove.mutate(endpointId, {
      onSuccess: () => {
        toast.success("Webhook endpoint deleted");
        setStatus({ kind: "success", message: "Webhook endpoint deleted" });
        setEndpointId(NEW_ENDPOINT);
        setForm(NEW_FORM);
        void webhooks.refetch();
        void deliveries.refetch();
      },
      onError: (error) => {
        setStatus({ kind: "error", message: error instanceof Error ? error.message : "Could not delete webhook" });
      },
    });
  };

  const runTest = () => {
    if (endpointId === NEW_ENDPOINT) return;
    setStatus({ kind: "info", message: "Sending test event…" });
    test.mutate(endpointId, {
      onSuccess: (data) => {
        setStatus({
          kind: "success",
          message: `${data.message || "Test event sent"}${data.status_code ? ` (HTTP ${data.status_code})` : ""}`,
        });
      },
      onError: (error) => {
        setStatus({ kind: "error", message: error instanceof Error ? error.message : "Webhook test failed" });
      },
    });
  };

  const deliveryList = deliveries.data?.deliveries ?? [];

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>🔗 Webhook Events</DialogTitle>
          <DialogDescription>
            Configure multiple HTTP receivers and choose which events each one receives. Signed requests use
            HMAC-SHA256.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          <div className="space-y-1.5">
            <Label>Endpoint</Label>
            <Select value={endpointId} onValueChange={selectEndpoint}>
              <SelectTrigger aria-label="Webhook endpoint">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={NEW_ENDPOINT}>＋ Add a webhook endpoint</SelectItem>
                {endpoints.map((endpoint) => (
                  <SelectItem key={endpoint.id} value={endpoint.id}>
                    {endpoint.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className="grid gap-3 sm:grid-cols-[1fr_2fr]">
            <div className="space-y-1.5">
              <Label htmlFor="webhook-name">Name</Label>
              <Input
                id="webhook-name"
                maxLength={100}
                placeholder="Webhook name"
                value={form.name}
                onChange={(e) => setForm((prev) => ({ ...prev, name: e.target.value }))}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="webhook-url">URL</Label>
              <Input
                id="webhook-url"
                type="url"
                placeholder="https://example.com/webhook"
                value={form.url}
                onChange={(e) => setForm((prev) => ({ ...prev, url: e.target.value }))}
              />
            </div>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="webhook-secret">
              Signing secret{" "}
              <span className="font-normal text-muted-foreground">(optional; leave blank to keep the saved secret)</span>
            </Label>
            <Input
              id="webhook-secret"
              type="password"
              autoComplete="new-password"
              placeholder={
                selected?.secret_configured ? "Secret saved (enter a new value to replace it)" : "Enter a secret to sign requests"
              }
              value={form.secret}
              onChange={(e) => setForm((prev) => ({ ...prev, secret: e.target.value }))}
            />
          </div>

          <div className="flex items-center gap-2">
            <Switch
              id="webhook-enabled"
              checked={form.enabled}
              onCheckedChange={(checked) => setForm((prev) => ({ ...prev, enabled: checked }))}
            />
            <Label htmlFor="webhook-enabled">Enabled</Label>
          </div>

          <div className="space-y-1.5">
            <Label>Events</Label>
            <div className="grid grid-cols-1 gap-x-3 gap-y-1.5 sm:grid-cols-2">
              {WEBHOOK_EVENTS.map((event) => (
                <label key={event} className="flex cursor-pointer items-center gap-2 text-sm">
                  <Checkbox checked={form.events.has(event)} onCheckedChange={() => toggleEvent(event)} />
                  <span className="font-mono text-xs">{event}</span>
                </label>
              ))}
            </div>
          </div>

          {status && (
            <div
              className={cn(
                "rounded px-3 py-2 text-sm",
                status.kind === "success" && "bg-emerald-500/15 text-emerald-400",
                status.kind === "error" && "bg-red-500/15 text-red-400",
                status.kind === "info" && "bg-sky-500/15 text-sky-400",
              )}
            >
              {status.message}
            </div>
          )}

          <div>
            <strong className="text-sm">Recent deliveries</strong>
            <ScrollArea className="mt-2 max-h-44 rounded-md border border-border">
              {deliveries.isPending && <p className="p-3 text-sm text-muted-foreground">Loading…</p>}
              {deliveries.isError && (
                <p className="p-3 text-sm text-red-400">Could not load delivery history.</p>
              )}
              {deliveries.data && deliveryList.length === 0 && (
                <p className="p-3 text-sm text-muted-foreground">No webhook deliveries yet.</p>
              )}
              {deliveryList.map((delivery, index) => (
                <div
                  key={index}
                  className="flex items-center justify-between gap-3 border-b border-border/40 px-3 py-1.5 text-xs last:border-b-0"
                >
                  <span className="truncate">
                    {delivery.event_name} · {delivery.status}
                    {delivery.attempts ? ` (${delivery.attempts} attempts)` : ""}
                  </span>
                  <span className="shrink-0 text-muted-foreground">{delivery.created_at}</span>
                </div>
              ))}
            </ScrollArea>
          </div>
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button
            variant="secondary"
            disabled={endpointId === NEW_ENDPOINT || test.isPending}
            onClick={runTest}
          >
            {test.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            🧪 Test
          </Button>
          <Button
            variant="secondary"
            disabled={endpointId === NEW_ENDPOINT || remove.isPending}
            onClick={() => setConfirmDelete(true)}
          >
            <Trash2 className="size-4" aria-hidden /> Delete
          </Button>
          <Button disabled={save.isPending} onClick={submit}>
            {save.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            <Plus className="size-4" aria-hidden />
            Save endpoint
          </Button>
        </DialogFooter>
      </DialogContent>

      <ConfirmDialog
        open={confirmDelete}
        onOpenChange={setConfirmDelete}
        title="Delete this webhook endpoint?"
        description="Deliveries already sent are kept in the history."
        confirmLabel="Delete"
        destructive
        onConfirm={() => {
          runDelete();
          setConfirmDelete(false);
        }}
      />
    </Dialog>
  );
}
