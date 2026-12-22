import { useState } from "react";
import { toast } from "sonner";
import { Loader2 } from "lucide-react";

import { useTestSource, useUpdateSource } from "@/api/hooks/settings";
import type { Source, SourceTestResponse } from "@/api/types";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import { useSyncedForm } from "@/lib/useSyncedForm";
import { cn } from "@/lib/utils";

interface SourceForm {
  name: string;
  host: string;
  username: string;
  password: string;
  prefix: string;
  maxConnections: string;
  route: string;
  enabled: boolean;
}

type TestState =
  | { kind: "idle" }
  | { kind: "testing" }
  | { kind: "success"; message: string; userInfo?: SourceTestResponse["user_info"] }
  | { kind: "error"; message: string };

interface SourceEditDialogProps {
  source: Source;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

export function SourceEditDialog({ source, open, onOpenChange }: SourceEditDialogProps) {
  const updateSource = useUpdateSource();
  const testSource = useTestSource();
  const [testState, setTestState] = useState<TestState>({ kind: "idle" });
  const [form, setForm] = useState<SourceForm>({
    name: source.name,
    host: source.host,
    username: source.username,
    password: source.password ?? "",
    prefix: source.prefix ?? "",
    maxConnections: String(source.max_connections ?? 1),
    route: source.route ?? "",
    enabled: source.enabled,
  });

  // Reset when the underlying source changes (structural sharing keeps the
  // identity stable while unchanged, so this only fires on real changes).
  useSyncedForm(source, (value) =>
    setForm({
      name: value.name,
      host: value.host,
      username: value.username,
      password: value.password ?? "",
      prefix: value.prefix ?? "",
      maxConnections: String(value.max_connections ?? 1),
      route: value.route ?? "",
      enabled: value.enabled,
    }),
  );

  const set = <K extends keyof SourceForm>(key: K, value: SourceForm[K]) =>
    setForm((prev) => ({ ...prev, [key]: value }));

  const runTest = () => {
    const host = form.host.trim();
    const username = form.username.trim();
    if (!host || !username || !form.password) {
      setTestState({ kind: "error", message: "Host, username and password are required." });
      return;
    }
    setTestState({ kind: "testing" });
    testSource.mutate(
      { host, username, password: form.password },
      {
        onSuccess: (data) => {
          setTestState({ kind: "success", message: data.message || "Connected", userInfo: data.user_info });
        },
        onError: (error) => {
          setTestState({ kind: "error", message: error instanceof Error ? error.message : "Test failed" });
        },
      },
    );
  };

  const save = () => {
    const route = form.route.trim();
    if (!route) {
      toast.error("Route is required!");
      return;
    }
    updateSource.mutate(
      {
        sourceId: source.id,
        payload: {
          name: form.name,
          host: form.host,
          username: form.username,
          password: form.password,
          prefix: form.prefix,
          route,
          enabled: form.enabled,
          max_connections: parseInt(form.maxConnections, 10) || 1,
        },
      },
      {
        onSuccess: () => {
          toast.success("Source saved");
          onOpenChange(false);
        },
        onError: (error) => {
          toast.error(error instanceof Error ? error.message : "Failed to save source");
        },
      },
    );
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>Edit Source</DialogTitle>
        </DialogHeader>
        <div className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor="source-name">Source Name</Label>
            <Input id="source-name" value={form.name} onChange={(e) => set("name", e.target.value)} />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="source-host">Server URL</Label>
            <Input
              id="source-host"
              value={form.host}
              placeholder="http://example.com:8080"
              onChange={(e) => set("host", e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="source-username">Username</Label>
            <Input id="source-username" value={form.username} onChange={(e) => set("username", e.target.value)} />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="source-password">Password</Label>
            <Input
              id="source-password"
              type="password"
              value={form.password}
              onChange={(e) => set("password", e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="source-prefix">Group Prefix (optional)</Label>
            <Input
              id="source-prefix"
              value={form.prefix}
              placeholder="e.g., [Source1] "
              onChange={(e) => set("prefix", e.target.value)}
            />
            <p className="text-xs text-muted-foreground">Prefix added to all group names from this source</p>
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="source-max-connections">Max Connections</Label>
            <Input
              id="source-max-connections"
              type="number"
              min={1}
              className="max-w-32"
              value={form.maxConnections}
              onChange={(e) => set("maxConnections", e.target.value)}
            />
            <p className="text-xs text-muted-foreground">
              Maximum simultaneous streams allowed by this provider. Used to warn when playing while downloading.
            </p>
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="source-route">
              Dedicated Route <span className="text-destructive">*</span>
            </Label>
            <Input
              id="source-route"
              value={form.route}
              placeholder="e.g., smarters"
              required
              onChange={(e) => set("route", e.target.value)}
            />
            <p className="text-xs text-muted-foreground">
              This source will be available at /<em>route</em>/player_api.php
            </p>
          </div>
          <div className="flex items-center gap-2">
            <Switch id="source-enabled" checked={form.enabled} onCheckedChange={(checked) => set("enabled", checked)} />
            <Label htmlFor="source-enabled">Source Enabled</Label>
          </div>

          {testState.kind !== "idle" && (
            <div
              className={cn(
                "rounded border px-3 py-2 text-sm",
                testState.kind === "success" && "border-emerald-500/30 bg-emerald-500/10 text-emerald-400",
                testState.kind === "error" && "border-red-500/30 bg-red-500/10 text-red-400",
                testState.kind === "testing" && "border-sky-500/30 bg-sky-500/10 text-sky-400",
              )}
            >
              {testState.kind === "testing" && (
                <span className="flex items-center gap-2">
                  <Loader2 className="size-4 animate-spin" aria-hidden />
                  Testing connection...
                </span>
              )}
              {testState.kind === "success" && (
                <div className="space-y-1">
                  <p className="font-semibold">✓ {testState.message}</p>
                  {testState.userInfo && (
                    <div className="text-xs">
                      <p>
                        User: <code>{testState.userInfo.username || "—"}</code>
                        {testState.userInfo.is_trial && String(testState.userInfo.is_trial) !== "0" ? " (trial)" : ""}
                      </p>
                      <p>Status: {testState.userInfo.status || "—"}</p>
                      <p>
                        Connections: {testState.userInfo.active_cons ?? "?"} /{" "}
                        {testState.userInfo.max_connections ?? "?"}
                      </p>
                      <p>
                        Expires:{" "}
                        {testState.userInfo.exp_date
                          ? Number(testState.userInfo.exp_date) > 0
                            ? new Date(Number(testState.userInfo.exp_date) * 1000).toLocaleString()
                            : String(testState.userInfo.exp_date)
                          : "—"}
                      </p>
                      <p>
                        Allowed formats:{" "}
                        {testState.userInfo.allowed_output_formats?.length
                          ? testState.userInfo.allowed_output_formats.join(", ")
                          : "—"}
                      </p>
                    </div>
                  )}
                </div>
              )}
              {testState.kind === "error" && <p>✕ {testState.message}</p>}
            </div>
          )}
        </div>
        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button variant="secondary" disabled={testSource.isPending} onClick={runTest}>
            🧪 Test
          </Button>
          <Button disabled={updateSource.isPending} onClick={save}>
            {updateSource.isPending && <Loader2 className="size-4 animate-spin" aria-hidden />}
            Save
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}