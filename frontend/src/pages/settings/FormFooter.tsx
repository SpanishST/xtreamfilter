import type { ReactNode } from "react";

import { Button } from "@/components/ui/button";
import { cn } from "@/lib/utils";

export interface Outcome {
  ok: boolean;
  text: string;
}

/** Result of the last action, then "Send a test" and "Save". */
export function FormFooter({
  outcome,
  testLabel,
  onTest,
  testDisabled,
  saving,
  saveDisabled,
  children,
}: {
  outcome: Outcome | null;
  testLabel: string;
  onTest: () => void;
  testDisabled: boolean;
  saving: boolean;
  saveDisabled?: boolean;
  children?: ReactNode;
}) {
  return (
    <footer className="flex flex-wrap items-center justify-end gap-2.5">
      {children}
      <span
        role="status"
        className={cn("mr-1.5 min-w-0 break-words", outcome?.ok === false ? "text-destructive" : "text-muted-foreground")}
      >
        {outcome?.text}
      </span>
      <Button variant="outline" onClick={onTest} disabled={testDisabled}>
        {testLabel}
      </Button>
      <Button type="submit" disabled={saving || saveDisabled}>
        {saving ? "Saving" : "Save"}
      </Button>
    </footer>
  );
}
