import { useState } from "react";
import { Loader2 } from "lucide-react";

import { useJellyfinConfig, useSaveJellyfin, useTestJellyfin } from "@/api/hooks/settings";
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
import { Switch } from "@/components/ui/switch";
import { useSyncedForm } from "@/lib/useSyncedForm";
import { cn } from "@/lib/utils";

interface JellyfinForm {
  enabled: boolean;
  baseUrl: string;
  apiKey: string;
  triggerFile: boolean;
  triggerQueue: boolean;
}

const EMPTY_FORM: JellyfinForm = {
  enabled: false,
  baseUrl: "",
  apiKey: "",
  triggerFile: false,
  triggerQueue: false,
};

interface JellyfinDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

export function JellyfinDialog({ open, onOpenChange }: JellyfinDialogProps) {
  const config = useJellyfinConfig();
  const save = useSaveJellyfin();
  const test = useTestJellyfin();
  const [form, setForm] = useState<JellyfinForm>(EMPTY_FORM);
  const [status, setStatus] = useState<{ kind: "success" | "error" | "info"; message: string } | null>(null);

  useSyncedForm(config.data, (value) =>
    setForm({
      // The API key is never returned by the API; blank means "keep saved key".
      apiKey: "",
      enabled: value.enabled ?? false,
      baseUrl: value.base_url ?? "",
      triggerFile: value.trigger_file ?? false,
      triggerQueue: value.trigger_queue ?? false,
    }),
  );

  const set = <K extends keyof JellyfinForm>(key: K, value: JellyfinForm[K]) =>
    setForm((prev) => ({ ...prev, [key]: value }));

  const submit = () => {
    const payload: Record<string, unknown> = {
      enabled: form.enabled,
      base_url: form.baseUrl.trim(),
      trigger_file: form.triggerFile,
      trigger_queue: form.triggerQueue,
    };
    if (form.apiKey) payload.api_key = form.apiKey;
    save.mutate(payload, {
      onSuccess: (data) => {
        setStatus({ kind: "success", message: data.message || "Jellyfin settings saved" });
        set("apiKey", "");
        void config.refetch();
      },
      onError: (error) => {
        setStatus({ kind: "error", message: error instanceof Error ? error.message : "Failed to save Jellyfin settings" });
      },
    });
  };

  const runTest = () => {
    setStatus({ kind: "info", message: "Testing Jellyfin connection..." });
    const payload: Record<string, unknown> = { base_url: form.baseUrl.trim() };
    if (form.apiKey) payload.api_key = form.apiKey;
    test.mutate(payload, {
      onSuccess: (data) => {
        setStatus({ kind: "success", message: data.message || "Connected to Jellyfin" });
      },
      onError: (error) => {
        setStatus({
          kind: "error",
          message: error instanceof Error ? error.message : "Failed to connect to Jellyfin",
        });
      },
    });
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>🎞️ Jellyfin Library Refresh</DialogTitle>
          <DialogDescription>
            Configure a Jellyfin server to trigger a full library scan after completed downloads.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          <div className="flex items-center gap-3">
            <Switch
              id="jellyfin-enabled"
              checked={form.enabled}
              onCheckedChange={(checked) => set("enabled", checked)}
            />
            <Label htmlFor="jellyfin-enabled">Enable Jellyfin library refresh</Label>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="jellyfin-base-url">Jellyfin Base URL</Label>
            <Input
              id="jellyfin-base-url"
              value={form.baseUrl}
              placeholder="http://jellyfin:8096"
              onChange={(e) => set("baseUrl", e.target.value)}
            />
            <p className="text-xs text-muted-foreground">
              Use the base URL of your Jellyfin server, including http:// or https://
            </p>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="jellyfin-api-key">API Key</Label>
            <Input
              id="jellyfin-api-key"
              type="password"
              value={form.apiKey}
              placeholder={config.data?.api_key_masked ? `Current: ${config.data.api_key_masked}` : "Paste a Jellyfin API key"}
              onChange={(e) => set("apiKey", e.target.value)}
              autoComplete="off"
            />
            <p className="text-xs text-muted-foreground">
              Leave this blank when editing other fields to keep the current saved key.
            </p>
          </div>

          <div className="space-y-2">
            <label className="flex cursor-pointer items-center gap-2">
              <Switch
                id="jellyfin-trigger-file"
                checked={form.triggerFile}
                onCheckedChange={(checked) => set("triggerFile", checked)}
              />
              <span className="text-sm">Trigger after each completed file</span>
            </label>
            <label className="flex cursor-pointer items-center gap-2">
              <Switch
                id="jellyfin-trigger-queue"
                checked={form.triggerQueue}
                onCheckedChange={(checked) => set("triggerQueue", checked)}
              />
              <span className="text-sm">Trigger when the whole queue finishes</span>
            </label>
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
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="secondary" disabled={test.isPending} onClick={runTest}>
            {test.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            🧪 Test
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
