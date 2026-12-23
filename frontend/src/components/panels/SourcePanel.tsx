import { useState, type FormEvent } from "react";
import { useQuery } from "@tanstack/react-query";
import { Check, TriangleAlert } from "lucide-react";
import { toast } from "sonner";

import { apiGet } from "@/api/client";
import { useAddSource, useTestSource, useUpdateSource } from "@/api/hooks/settings";
import { useDeleteSource } from "@/api/hooks/sources";
import type { Source, SourceInfoResponse, SourceServerInfo, SourceUserInfo } from "@/api/types";
import { ConfirmInline } from "@/components/common/ConfirmInline";
import { Field } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { SwitchRow } from "@/components/common/Section";
import { Loading } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { describeExpiry, errorText, formatDate, joinNames } from "@/lib/format";
import { normaliseHost, routeProblem, suggestRoute, toRoute } from "@/lib/sources";

const FORM_ID = "source-form";

function accountSummary(info: SourceUserInfo): string {
  const parts: string[] = [];
  const status = info.status || "Active";
  const expiry = describeExpiry(info.exp_date);
  if (expiry && /^Ends /.test(expiry.detail)) parts.push(`${status} until ${expiry.detail.slice(5)}.`);
  else if (expiry) parts.push(`${status}. ${expiry.detail}.`);
  else parts.push(`${status}.`);
  if (info.max_connections) parts.push(`${info.active_cons ?? 0} of ${info.max_connections} connections in use.`);
  const formats = info.allowed_output_formats ?? [];
  if (formats.length > 0) {
    parts.push(`Sends ${joinNames(formats.map((name) => (name === "m3u8" ? "HLS" : name.toUpperCase())))}.`);
  }
  if (info.is_trial && String(info.is_trial) !== "0") parts.push("This is a trial account.");
  return parts.join(" ");
}

/** Everything else the provider says about the account. */
function ProviderDetails({ info, server }: { info: SourceUserInfo; server: SourceServerInfo }) {
  const created = Number(info.created_at) > 0 ? formatDate(Number(info.created_at) * 1000) : "";
  const rows: [string, string][] = [
    ["Account created", created],
    ["Message", info.message ?? ""],
    ["Server", [server.url, server.port].filter(Boolean).join(":")],
    ["HTTPS port", String(server.https_port ?? "")],
    ["Time zone", server.timezone ?? ""],
    ["Server time", server.time_now ?? ""],
  ];
  const known = rows.filter(([, value]) => value);
  if (known.length === 0) return null;
  return (
    <details className="group">
      <summary className="min-h-11 py-2.5 font-semibold underline underline-offset-4">Details from the provider</summary>
      <dl className="grid grid-cols-[auto_1fr] gap-x-6 gap-y-1.5 pt-1 text-sm">
        {known.map(([label, value]) => (
          <div key={label} className="contents">
            <dt className="text-muted-foreground">{label}</dt>
            <dd className="break-words">{value}</dd>
          </div>
        ))}
      </dl>
    </details>
  );
}

function ConnectionResult({ info, server }: { info: SourceUserInfo; server?: SourceServerInfo }) {
  return (
    <div className="flex flex-col gap-1">
      <div role="status" className="flex gap-3.5 rounded-xl bg-success-panel px-4.5 py-3.5">
        <Check className="mt-0.5 size-[18px] shrink-0 text-success" aria-hidden />
        <div>
          <div className="font-semibold">Connected</div>
          <div className="text-success-panel-foreground">{accountSummary(info)}</div>
        </div>
      </div>
      <ProviderDetails info={info} server={server ?? {}} />
    </div>
  );
}

function ConnectionFailure({ message }: { message: string }) {
  return (
    <div role="alert" className="flex gap-3.5 rounded-xl border border-destructive px-4.5 py-3.5">
      <TriangleAlert className="mt-0.5 size-[18px] shrink-0 text-destructive" aria-hidden />
      <div className="min-w-0">
        <div className="font-semibold">Not connected</div>
        <div className="break-words text-muted-foreground">{message}</div>
      </div>
    </div>
  );
}

/** Add or edit an Xtream account. */
export function SourcePanel({
  source,
  sources,
  onClose,
  onAccountChange,
}: {
  /** Undefined adds a new source. */
  source?: Source;
  sources: Source[];
  onClose: () => void;
  /** The catalogue has to be fetched again. */
  onAccountChange: () => void;
}) {
  const addSource = useAddSource();
  const updateSource = useUpdateSource();
  const deleteSource = useDeleteSource();
  const test = useTestSource();
  const [form, setForm] = useState({
    name: source?.name ?? "",
    host: source?.host ?? "",
    username: source?.username ?? "",
    password: "",
    // Follows the name until it is edited.
    route: source ? (source.route ?? "") : null as string | null,
    connections: String(source?.max_connections ?? 1),
    prefix: source?.prefix ?? "",
    enabled: source?.enabled !== false,
  });
  const [problem, setProblem] = useState<{ field: string; text: string } | null>(null);

  const set = (patch: Partial<typeof form>) => {
    setForm((current) => ({ ...current, ...patch }));
    setProblem(null);
    if ("host" in patch || "username" in patch || "password" in patch) test.reset();
  };

  const route = form.route ?? suggestRoute(form.name, sources);
  // Left empty, the saved password stays.
  const credentials = {
    host: normaliseHost(form.host),
    username: form.username.trim(),
    password: form.password,
  };
  const untouched =
    source !== undefined &&
    credentials.host === source.host &&
    credentials.username === source.username &&
    !form.password;

  // What the provider says about the saved account, until the fields change.
  const saved = useQuery({
    queryKey: ["subscription-info", source?.id],
    queryFn: () => apiGet<SourceInfoResponse>(`/api/sources/${source?.id}/info`),
    enabled: Boolean(source?.host && source.username && source.has_password),
    staleTime: 60_000,
    retry: false,
  });

  const missing = () => {
    if (!form.name.trim()) return { field: "name", text: "Give this source a name." };
    if (!credentials.host) return { field: "host", text: "Enter the server address from your provider." };
    if (!credentials.username) return { field: "username", text: "Enter the username." };
    if (!form.password && !source?.has_password) return { field: "password", text: "Enter the password." };
    return null;
  };

  const runTest = () => {
    const issue = missing();
    if (issue && issue.field !== "name") return setProblem(issue);
    test.mutate({ ...credentials, source_id: source?.id });
  };

  const save = (event: FormEvent) => {
    event.preventDefault();
    const routeIssue = routeProblem(route, sources, source?.id);
    const issue = missing() ?? (routeIssue ? { field: "route", text: routeIssue } : null);
    if (issue) return setProblem(issue);
    const payload = {
      ...credentials,
      name: form.name.trim(),
      route,
      prefix: form.prefix,
      enabled: form.enabled,
      max_connections: Math.max(1, Number.parseInt(form.connections, 10) || 1),
    };
    const fetchAgain = form.enabled && (!source || !untouched || source.enabled === false);
    const handlers = {
      onSuccess: () => {
        const what = source ? `${payload.name} saved` : `${payload.name} added`;
        toast.success(fetchAgain ? `${what}. Fetching its titles.` : what);
        if (fetchAgain) onAccountChange();
        onClose();
      },
      onError: (error: unknown) => toast.error(errorText(error, "The source could not be saved.")),
    };
    if (source) updateSource.mutate({ sourceId: source.id, payload }, handlers);
    else addSource.mutate(payload, handlers);
  };

  const errorFor = (field: string) => (problem?.field === field ? problem.text : null);
  const saving = addSource.isPending || updateSource.isPending;

  let result = null;
  if (test.isPending) result = <Loading label="Contacting the server" className="py-0" />;
  else if (test.isSuccess) result = <ConnectionResult info={test.data.user_info ?? {}} />;
  else if (test.isError) result = <ConnectionFailure message={errorText(test.error)} />;
  else if (untouched && saved.data?.status === "ok") {
    result = <ConnectionResult info={saved.data.user_info ?? {}} server={saved.data.server_info} />;
  } else if (untouched && saved.isError) {
    result = <ConnectionFailure message={errorText(saved.error)} />;
  }

  return (
    <Panel
      onClose={onClose}
      title={source ? `Edit ${source.name}` : "Add a source"}
      sub="An Xtream account that feeds your catalogue."
      footer={
        <>
          {source && (
            <span className="mr-auto">
              <ConfirmInline
                label="Delete"
                question="Delete this source, its filters and its titles?"
                confirmLabel="Delete source"
                busy={deleteSource.isPending}
                onConfirm={() =>
                  deleteSource.mutate(source.id, {
                    onSuccess: () => {
                      toast.success(`${source.name} deleted`);
                      onClose();
                    },
                    onError: (error) => toast.error(errorText(error, "The source could not be deleted.")),
                  })
                }
              />
            </span>
          )}
          <Button variant="outline" onClick={runTest} disabled={test.isPending}>
            Test connection
          </Button>
          <Button type="submit" form={FORM_ID} disabled={saving}>
            {saving ? "Saving" : source ? "Save" : "Add source"}
          </Button>
        </>
      }
    >
      <form id={FORM_ID} onSubmit={save} noValidate autoComplete="off" className="flex flex-col gap-4">
        <Field label="Name" error={errorFor("name")}>
          {(id) => <Input id={id} value={form.name} onChange={(event) => set({ name: event.target.value })} />}
        </Field>
        <Field label="Server address" error={errorFor("host")}>
          {(id) => (
            <Input
              id={id}
              inputMode="url"
              placeholder="http://provider.example:8080"
              value={form.host}
              onChange={(event) => set({ host: event.target.value })}
            />
          )}
        </Field>
        <div className="grid gap-4 sm:grid-cols-2 sm:gap-3.5">
          <Field label="Username" error={errorFor("username")}>
            {(id) => (
              <Input id={id} value={form.username} onChange={(event) => set({ username: event.target.value })} />
            )}
          </Field>
          <Field label="Password" error={errorFor("password")}>
            {(id) => (
              <Input
                id={id}
                type="password"
                autoComplete="new-password"
                placeholder={source?.has_password ? "Saved. Type to replace it." : undefined}
                value={form.password}
                onChange={(event) => set({ password: event.target.value })}
              />
            )}
          </Field>
        </div>
        {result}
        <Field
          label="Address on this server"
          error={errorFor("route")}
          help={<span className="font-mono">/{route || "…"}/player_api.php</span>}
        >
          {(id) => (
            <Input
              id={id}
              value={route}
              onChange={(event) => set({ route: source ? event.target.value.trim() : toRoute(event.target.value) })}
            />
          )}
        </Field>
        <div>
          <div className="grid gap-4 sm:grid-cols-2 sm:gap-3.5">
            <Field label="Connections allowed">
              {(id) => (
                <Input
                  id={id}
                  type="number"
                  min={1}
                  value={form.connections}
                  onChange={(event) => set({ connections: event.target.value })}
                />
              )}
            </Field>
            <Field label="Prefix added to group names">
              {(id) => (
                <Input
                  id={id}
                  placeholder="None"
                  value={form.prefix}
                  onChange={(event) => set({ prefix: event.target.value })}
                />
              )}
            </Field>
          </div>
          <p className="mt-2 text-sm text-muted-foreground">
            You are warned before playing if downloads already use every connection.
          </p>
        </div>
        <SwitchRow
          title="Use this source"
          sub="Turn it off to hide its titles without losing its settings"
          checked={form.enabled}
          onChange={(enabled) => set({ enabled })}
          className="mt-2 border-b"
        />
      </form>
    </Panel>
  );
}
