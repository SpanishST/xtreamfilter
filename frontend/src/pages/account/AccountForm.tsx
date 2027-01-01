import { useState, type FormEvent } from "react";

import { useSignIn } from "@/api/hooks/auth";
import { Field } from "@/components/common/fields";
import { Problem } from "@/components/common/states";
import { Logo } from "@/components/layout/Logo";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { t } from "@/i18n";

/** As in `app/routes/auth_api.py`. */
const MIN_PASSWORD_LENGTH = 8;

/** Creates the account on the first visit, then signs in. */
export function AccountForm({ create }: { create: boolean }) {
  const signIn = useSignIn(create);
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [again, setAgain] = useState("");
  const [problem, setProblem] = useState<{ field: "password" | "again"; text: string } | null>(null);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (create && password.length < MIN_PASSWORD_LENGTH) {
      setProblem({ field: "password", text: t("Use at least {n} characters.", { n: MIN_PASSWORD_LENGTH }) });
    } else if (create && password !== again) {
      setProblem({ field: "again", text: t("The two passwords are different.") });
    } else {
      setProblem(null);
      signIn.mutate({ email: email.trim(), password });
    }
  };
  const problemOf = (field: "password" | "again") => (problem?.field === field ? problem.text : null);

  return (
    <>
      <Logo />
      <header>
        <h1 className="text-[27px] leading-[1.15] font-semibold tracking-[-0.02em] md:text-[34px]">
          {create ? t("Create your account") : t("Sign in")}
        </h1>
        {create && (
          <p className="mt-2 text-muted-foreground">
            {t("It protects these pages and your settings. Players do not use it: their addresses work without it.")}
          </p>
        )}
      </header>
      <form onSubmit={submit} className="flex flex-col gap-4">
        <Field label={t("Email")}>
          {(id) => (
            <Input
              id={id}
              type="email"
              name="email"
              autoComplete="username"
              required
              autoFocus
              value={email}
              onChange={(event) => setEmail(event.target.value)}
            />
          )}
        </Field>
        <Field
          label={t("Password")}
          help={create ? t("At least {n} characters.", { n: MIN_PASSWORD_LENGTH }) : undefined}
          error={problemOf("password")}
        >
          {(id) => (
            <Input
              id={id}
              type="password"
              name="password"
              autoComplete={create ? "new-password" : "current-password"}
              required
              aria-invalid={problemOf("password") !== null}
              value={password}
              onChange={(event) => setPassword(event.target.value)}
            />
          )}
        </Field>
        {create && (
          <Field label={t("Password again")} error={problemOf("again")}>
            {(id) => (
              <Input
                id={id}
                type="password"
                autoComplete="new-password"
                required
                aria-invalid={problemOf("again") !== null}
                value={again}
                onChange={(event) => setAgain(event.target.value)}
              />
            )}
          </Field>
        )}
        <Button type="submit" className="mt-1.5" disabled={signIn.isPending}>
          {create ? t("Create account") : t("Sign in")}
        </Button>
        {signIn.isError && <Problem error={signIn.error} />}
      </form>
      {!create && (
        <details className="text-sm text-muted-foreground">
          <summary className="flex min-h-11 cursor-pointer items-center">{t("Forgot your password?")}</summary>
          <p>{t("Run this command where XtreamFilter is installed, then come back here to create a new account:")}</p>
          <code className="mt-2 block font-mono wrap-anywhere text-foreground">
            docker exec xtreamfilter python -m app.reset_account
          </code>
        </details>
      )}
    </>
  );
}
