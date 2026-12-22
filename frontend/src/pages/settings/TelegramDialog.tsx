import { useState } from "react";
import { Loader2 } from "lucide-react";

import {
  useSaveTelegram,
  useTelegramBotStatus,
  useTelegramConfig,
  useTestTelegram,
} from "@/api/hooks/settings";
import type { TelegramBotStatus } from "@/api/types";
import { Button } from "@/components/ui/button";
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
import { Separator } from "@/components/ui/separator";
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { useSyncedForm } from "@/lib/useSyncedForm";
import { cn } from "@/lib/utils";

interface TelegramForm {
  botToken: string;
  enabled: boolean;
  chatId: string;
  interactiveEnabled: boolean;
  allowedChatIds: string;
  adminChatIds: string;
}

const EMPTY_FORM: TelegramForm = {
  botToken: "",
  enabled: false,
  chatId: "",
  interactiveEnabled: false,
  allowedChatIds: "",
  adminChatIds: "",
};

function parseChatIdList(value: string): string[] {
  return value
    .split(/[\s,]+/)
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

function BotStatusLine({ status }: { status: TelegramBotStatus | undefined }) {
  if (!status) return null;
  let icon = "⚪";
  let color = "text-muted-foreground border-border";
  let text = "Interactive bot disabled";
  if (status.interactive_enabled) {
    if (status.running) {
      icon = "🟢";
      color = "text-emerald-400 border-emerald-500/40";
      text = `Interactive bot running${status.bot_username ? " as @".concat(status.bot_username) : ""}`;
    } else if (status.error) {
      icon = "🔴";
      color = "text-red-400 border-red-500/40";
      text = `Interactive bot error: ${status.error}`;
    } else {
      icon = "🟡";
      color = "text-amber-400 border-amber-500/40";
      text = "Interactive bot starting…";
    }
    text += ` — ${status.allowed_chat_count} allowed, ${status.admin_chat_count} admin chat(s)`;
  }
  return (
    <div className={cn("rounded border px-3 py-2 text-sm", color)}>
      {icon} {text}
    </div>
  );
}

interface TelegramDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

export function TelegramDialog({ open, onOpenChange }: TelegramDialogProps) {
  const config = useTelegramConfig();
  const botStatus = useTelegramBotStatus();
  const save = useSaveTelegram();
  const test = useTestTelegram();
  const [form, setForm] = useState<TelegramForm>(EMPTY_FORM);
  const [status, setStatus] = useState<{ kind: "success" | "error" | "info"; message: string } | null>(null);

  useSyncedForm(config.data, (value) =>
    setForm({
      // The token is never returned by the API; only its masked hint is shown.
      botToken: "",
      enabled: value.enabled ?? false,
      chatId: value.chat_id ?? "",
      interactiveEnabled: value.interactive_enabled ?? false,
      allowedChatIds: (value.allowed_chat_ids ?? []).join("\n"),
      adminChatIds: (value.admin_chat_ids ?? []).join("\n"),
    }),
  );

  const set = <K extends keyof TelegramForm>(key: K, value: TelegramForm[K]) =>
    setForm((prev) => ({ ...prev, [key]: value }));

  const submit = () => {
    const payload: Record<string, unknown> = {
      enabled: form.enabled,
      chat_id: form.chatId,
      interactive_enabled: form.interactiveEnabled,
      allowed_chat_ids: parseChatIdList(form.allowedChatIds),
      admin_chat_ids: parseChatIdList(form.adminChatIds),
    };
    // Only include bot_token if user entered a new one.
    if (form.botToken) payload.bot_token = form.botToken;
    save.mutate(payload, {
      onSuccess: () => {
        setStatus({ kind: "success", message: "Settings saved successfully!" });
        set("botToken", "");
        void config.refetch();
        void botStatus.refetch();
      },
      onError: (error) => {
        setStatus({ kind: "error", message: error instanceof Error ? error.message : "Failed to save settings" });
      },
    });
  };

  const runTest = () => {
    setStatus({ kind: "info", message: "Sending test notification..." });
    test.mutate(undefined, {
      onSuccess: (data) => {
        setStatus({ kind: "success", message: data.message || "Test notification sent" });
      },
      onError: (error) => {
        const message =
          error instanceof Error ? error.message : "Failed to send test notification";
        setStatus({ kind: "error", message });
      },
    });
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>📱 Telegram</DialogTitle>
          <DialogDescription>
            One bot token is shared by both features below: automatic notifications and the interactive bot
            (search, cart, downloads and monitors from Telegram).
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor="telegram-token">Bot Token</Label>
            <Input
              id="telegram-token"
              type="password"
              value={form.botToken}
              placeholder={config.data?.bot_token_masked ? `Current: ${config.data.bot_token_masked}` : "123456789:ABCdefGHIjklMNOpqrsTUVwxyz"}
              onChange={(e) => set("botToken", e.target.value)}
              autoComplete="off"
            />
            <p className="text-xs text-muted-foreground">
              Create a bot via{" "}
              <a href="https://t.me/BotFather" target="_blank" rel="noopener noreferrer" className="text-primary hover:underline">
                @BotFather
              </a>{" "}
              to get a token. Used by notifications and the interactive bot.
            </p>
          </div>

          <div className="flex items-start gap-3">
            <Switch
              id="telegram-enabled"
              checked={form.enabled}
              onCheckedChange={(checked) => set("enabled", checked)}
              className="mt-0.5"
            />
            <div>
              <Label htmlFor="telegram-enabled">Enable Telegram Notifications</Label>
              <p className="text-xs text-muted-foreground">
                Get notified when automatic categories find new items during cache refresh.
              </p>
            </div>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="telegram-chat-id">Chat ID</Label>
            <Input
              id="telegram-chat-id"
              value={form.chatId}
              placeholder="-1001234567890 or your user ID"
              onChange={(e) => set("chatId", e.target.value)}
            />
            <p className="text-xs text-muted-foreground">
              Use{" "}
              <a href="https://t.me/userinfobot" target="_blank" rel="noopener noreferrer" className="text-primary hover:underline">
                @userinfobot
              </a>{" "}
              to get your ID, or a group/channel ID
            </p>
          </div>

          <Separator />

          <div className="flex items-start gap-3">
            <Switch
              id="telegram-interactive"
              checked={form.interactiveEnabled}
              onCheckedChange={(checked) => set("interactiveEnabled", checked)}
              className="mt-0.5"
            />
            <div>
              <Label htmlFor="telegram-interactive">🤖 Enable Interactive Bot</Label>
              <p className="text-xs text-muted-foreground">
                Long-polling bot (no public URL needed): search the catalogue, add to cart, manage downloads
                and monitors from Telegram. Uses the Bot Token above.
              </p>
            </div>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="telegram-allowed">Allowed Chat IDs</Label>
            <Textarea
              id="telegram-allowed"
              rows={2}
              className="font-mono text-sm"
              placeholder="123456789, -1009876543210"
              value={form.allowedChatIds}
              onChange={(e) => set("allowedChatIds", e.target.value)}
            />
            <p className="text-xs text-muted-foreground">
              Comma, space or newline separated. Only these chats can use the bot. Unauthorized users are
              shown their own chat ID.
            </p>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="telegram-admin">Admin Chat IDs</Label>
            <Textarea
              id="telegram-admin"
              rows={2}
              className="font-mono text-sm"
              placeholder="123456789"
              value={form.adminChatIds}
              onChange={(e) => set("adminChatIds", e.target.value)}
            />
            <p className="text-xs text-muted-foreground">
              Admins are always allowed and can run <code>/refresh</code>. The notification Chat ID above is
              always an admin.
            </p>
          </div>

          <BotStatusLine status={botStatus.data} />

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
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="secondary" disabled={test.isPending} onClick={runTest}>
            {test.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            🔔 Test
          </Button>
          <Button disabled={save.isPending} onClick={submit}>
            {save.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            💾 Save
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
