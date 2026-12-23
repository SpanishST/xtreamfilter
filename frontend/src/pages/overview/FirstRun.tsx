import { useState, type FormEvent } from "react";
import { Binoculars, Link2, ListFilter } from "lucide-react";

import { useAddSource, useTestSource } from "@/api/hooks/settings";
import { Field } from "@/components/common/fields";
import { Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { normaliseHost, suggestRoute } from "@/lib/sources";

const NEXT_STEPS = [
  { icon: ListFilter, title: "Hide what you never watch", sub: "Filters work group by group, for each source." },
  { icon: Link2, title: "Connect your player", sub: "One address for TiviMate, VLC, Kodi and others." },
  { icon: Binoculars, title: "Monitor your series", sub: "New episodes download on their own." },
];

/** Shown instead of the overview until a first source exists. */
export function FirstRun({ onConnected }: { onConnected: () => void }) {
  const test = useTestSource();
  const add = useAddSource();
  const [form, setForm] = useState({ name: "", host: "", username: "", password: "" });
  const busy = test.isPending || add.isPending;
  const ready = form.host.trim() && form.username.trim() && form.password;

  const connect = async (event: FormEvent) => {
    event.preventDefault();
    const name = form.name.trim() || "My source";
    const credentials = {
      host: normaliseHost(form.host),
      username: form.username.trim(),
      password: form.password,
    };
    try {
      const result = await test.mutateAsync(credentials);
      const allowed = Number(result.user_info?.max_connections);
      await add.mutateAsync({
        name,
        ...credentials,
        route: suggestRoute(name, []),
        max_connections: allowed > 0 ? allowed : 1,
      });
      onConnected();
    } catch {
      // Shown below the form through the mutation state.
    }
  };

  const text = (key: keyof typeof form, label: string, placeholder?: string, type = "text") => (
    <Field label={label}>
      {(id) => (
        <Input
          id={id}
          type={type}
          placeholder={placeholder}
          autoComplete={type === "password" ? "new-password" : "off"}
          value={form[key]}
          onChange={(event) => setForm({ ...form, [key]: event.target.value })}
        />
      )}
    </Field>
  );

  return (
    <>
      <header>
        <h1 className="text-[32px] leading-[1.1] font-semibold tracking-[-0.025em] md:text-[44px]">
          Add your first source
        </h1>
        <p className="mt-3 max-w-[62ch] text-[17px] text-muted-foreground">
          Enter the details your IPTV provider gave you. XtreamFilter then fetches the channels, movies and series,
          which takes a few minutes.
        </p>
      </header>
      <div className="flex max-w-[1240px] flex-wrap items-start gap-x-18 gap-y-10">
        <form onSubmit={connect} className="flex flex-[1.4_1_min(380px,100%)] flex-col gap-4">
          {text("name", "Name", "For example Living room")}
          {text("host", "Server address", "http://provider.example:8080")}
          <div className="grid gap-4 sm:grid-cols-2 sm:gap-3.5">
            {text("username", "Username")}
            {text("password", "Password", undefined, "password")}
          </div>
          <div className="mt-1.5 flex flex-wrap items-center gap-3">
            <Button type="submit" disabled={busy || !ready}>
              {busy ? "Connecting" : "Connect"}
            </Button>
            <span role="status" className="text-muted-foreground">
              {busy ? "Contacting the server." : "Nothing is saved until the connection works."}
            </span>
          </div>
          {!busy && (test.isError || add.isError) && <Problem error={test.error ?? add.error} />}
        </form>
        <section className="flex-[1_1_300px]">
          <h2 className="mb-3 text-xl font-semibold">Then</h2>
          <ul className="border-b">
            {NEXT_STEPS.map((step) => (
              <li key={step.title} className="flex gap-4 border-t py-3.5">
                <step.icon className="mt-0.5 size-5 shrink-0 text-muted-foreground" strokeWidth={1.8} aria-hidden />
                <div>
                  <div className="font-semibold">{step.title}</div>
                  <div className="text-sm text-muted-foreground">{step.sub}</div>
                </div>
              </li>
            ))}
          </ul>
        </section>
      </div>
    </>
  );
}
