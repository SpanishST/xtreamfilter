import type { MonitorAction } from "@/api/types";
import type { RadioOption } from "@/components/common/fields";
import { t } from "@/i18n";

export const actionOptions = (): RadioOption<MonitorAction>[] => [
  { value: "both", title: t("Download and notify"), sub: t("Adds it to the cart and sends a Telegram message") },
  { value: "download", title: t("Download only"), sub: t("Adds it to the cart quietly") },
  { value: "notify", title: t("Notify only"), sub: t("Sends a Telegram message, downloads nothing") },
];

/** The same inside a sentence. */
export function actionText(action?: string): string {
  if (action === "download") return t("download only");
  return action === "notify" ? t("notify only") : t("download and notify");
}
