import { Check, Copy } from "lucide-react";
import { toast } from "sonner";

import { Button } from "@/components/ui/button";
import { t } from "@/i18n";
import { copyText } from "@/lib/clipboard";
import { useNote } from "@/lib/useNote";

export function CopyButton({ text, name }: { text: string; name: string }) {
  const [copied, say] = useNote(1800);
  return (
    <Button
      variant="outline"
      aria-label={copied ? t("{name} copied", { name }) : t("Copy {name}", { name })}
      onClick={async () => {
        if (await copyText(text)) say("yes");
        else toast.error(t("Your browser blocked the copy. Select the address and copy it by hand."));
      }}
    >
      {copied ? <Check aria-hidden /> : <Copy aria-hidden />}
      <span className="min-w-[3.4em] text-left">{copied ? t("Copied") : t("Copy")}</span>
    </Button>
  );
}
