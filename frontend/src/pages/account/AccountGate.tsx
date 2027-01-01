import type { ReactNode } from "react";

import { useAuth } from "@/api/hooks/auth";
import { Loading, Problem } from "@/components/common/states";

import { LanguageButton } from "@/components/layout/LanguageButton";

import { AccountForm } from "./AccountForm";

/** Shows the pages to whoever is signed in, and a form to the others. */
export function AccountGate({ children }: { children: ReactNode }) {
  const auth = useAuth();
  if (auth.data?.email) return children;
  return (
    <main className="mx-auto flex min-h-dvh w-full max-w-[460px] flex-col justify-center gap-8 px-5 py-10">
      {auth.data ? (
        // Another form when the account appears: what was typed to create it does not stay.
        <AccountForm key={String(auth.data.account)} create={!auth.data.account} />
      ) : auth.isError ? (
        <Problem error={auth.error} onRetry={() => void auth.refetch()} />
      ) : (
        <Loading />
      )}
      <LanguageButton className="min-h-11 gap-3 self-start text-muted-foreground transition-colors hover:text-foreground" />
    </main>
  );
}
