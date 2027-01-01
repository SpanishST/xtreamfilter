import { Toaster } from "@/components/ui/sonner";
import { t, useLanguage } from "@/i18n";
import { AccountGate } from "@/pages/account/AccountGate";

import App from "./App";

/** The pages, drawn again from the start when the language changes. */
export function Root() {
  const language = useLanguage();
  return (
    <>
      <AccountGate key={language}>
        <App />
      </AccountGate>
      <Toaster
        position="bottom-center"
        closeButton
        containerAriaLabel={t("Notifications")}
        // Above the buttons of a panel and the navigation bar.
        mobileOffset={{ bottom: "calc(92px + env(safe-area-inset-bottom))" }}
      />
    </>
  );
}
