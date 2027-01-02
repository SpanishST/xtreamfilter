import { useSearchParams } from "react-router-dom";

import { PageHeader } from "@/components/common/PageHeader";
import { Segmented } from "@/components/common/Segmented";
import { t } from "@/i18n";
import { joinNames } from "@/lib/format";

import { useDraftKeys } from "./drafts";
import { JellyfinTab } from "./JellyfinTab";
import { TelegramTab } from "./TelegramTab";
import { TmdbTab } from "./TmdbTab";
import { WebhooksTab } from "./WebhooksTab";

const TABS = [
  { value: "telegram", label: "Telegram" },
  { value: "jellyfin", label: "Jellyfin" },
  { value: "tmdb", label: "TMDB" },
  { value: "webhooks", label: "Webhooks" },
];

export default function IntegrationsPage() {
  const [params, setParams] = useSearchParams();
  const requested = params.get("tab");
  const tab = TABS.some((item) => item.value === requested) ? (requested as string) : "telegram";
  const drafts = useDraftKeys();
  const waiting = TABS.filter((item) => item.value !== tab && drafts.some((key) => key.startsWith(item.value)));
  return (
    <>
      <PageHeader
        back={{ to: "/settings", label: t("Settings") }}
        title={t("Integrations")}
        sub={t("Connect Telegram, your media library and your own tools.")}
      >
        {waiting.length > 0 && (
          <span role="status" className="text-muted-foreground">
            {t("Unsaved changes in {names}", { names: joinNames(waiting.map((item) => item.label)) })}
          </span>
        )}
      </PageHeader>
      <Segmented
        label={t("Integration")}
        options={TABS}
        value={tab}
        onChange={(value) => setParams({ tab: value }, { replace: true })}
      />
      {tab === "telegram" && <TelegramTab />}
      {tab === "jellyfin" && <JellyfinTab />}
      {tab === "tmdb" && <TmdbTab />}
      {tab === "webhooks" && <WebhooksTab />}
    </>
  );
}
