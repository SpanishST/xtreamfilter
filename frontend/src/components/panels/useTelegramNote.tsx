import type { ReactNode } from "react";
import { Link } from "react-router-dom";

import { useNotificationSettings } from "@/api/hooks/options";
import { rich, t } from "@/i18n";

/** Says that no message will arrive, for the choices that promise one. Null when alerts work. */
export function useTelegramNote(): ReactNode {
  const settings = useNotificationSettings();
  if (settings.data?.telegram_configured !== false) return null;
  return rich("Telegram alerts are off, so no message is sent. Turn them on in {page}.", {
    page: (
      <Link to="/settings/integrations?tab=telegram" className="text-foreground underline underline-offset-2">
        {t("Integrations")}
      </Link>
    ),
  });
}
