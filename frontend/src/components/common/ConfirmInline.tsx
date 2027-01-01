import { useState } from "react";

import { Button } from "@/components/ui/button";
import { t } from "@/i18n";

/** A destructive button that asks in place, without covering the page. */
export function ConfirmInline({
  label,
  question,
  confirmLabel = label,
  keepLabel = t("Keep it"),
  onConfirm,
  busy = false,
  className,
}: {
  label: string;
  question?: string;
  confirmLabel?: string;
  keepLabel?: string;
  onConfirm: () => void;
  busy?: boolean;
  className?: string;
}) {
  const [asking, setAsking] = useState(false);
  if (!asking) {
    return (
      <Button variant="destructive" onClick={() => setAsking(true)} disabled={busy} className={className}>
        {label}
      </Button>
    );
  }
  return (
    <span data-asking className="flex flex-wrap items-center gap-2.5">
      {question && <span role="alert">{question}</span>}
      <Button variant="outline" autoFocus onClick={() => setAsking(false)}>
        {keepLabel}
      </Button>
      <Button
        variant="danger"
        onClick={() => {
          setAsking(false);
          onConfirm();
        }}
      >
        {confirmLabel}
      </Button>
    </span>
  );
}
