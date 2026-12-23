import type { MonitorAction } from "@/api/types";
import type { RadioOption } from "@/components/common/fields";

export const ACTION_OPTIONS: RadioOption<MonitorAction>[] = [
  { value: "both", title: "Download and notify", sub: "Adds it to the cart and sends a Telegram message" },
  { value: "download", title: "Download only", sub: "Adds it to the cart quietly" },
  { value: "notify", title: "Notify only", sub: "Sends a Telegram message, downloads nothing" },
];

export function actionText(action?: string): string {
  return (ACTION_OPTIONS.find((option) => option.value === action) ?? ACTION_OPTIONS[0]).title.toLowerCase();
}
