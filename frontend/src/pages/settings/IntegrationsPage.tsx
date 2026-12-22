import { useSearchParams } from "react-router-dom";

import { PageHeader } from "@/components/common/PageHeader";
import { Segmented } from "@/components/common/Segmented";

import { JellyfinTab } from "./JellyfinTab";
import { TelegramTab } from "./TelegramTab";
import { WebhooksTab } from "./WebhooksTab";

const TABS = [
  { value: "telegram", label: "Telegram" },
  { value: "jellyfin", label: "Jellyfin" },
  { value: "webhooks", label: "Webhooks" },
];

export default function IntegrationsPage() {
  const [params, setParams] = useSearchParams();
  const requested = params.get("tab");
  const tab = TABS.some((item) => item.value === requested) ? (requested as string) : "telegram";
  return (
    <>
      <PageHeader
        back={{ to: "/settings", label: "Settings" }}
        title="Integrations"
        sub="Connect Telegram, your media library and your own tools."
      />
      <Segmented
        label="Integration"
        options={TABS}
        value={tab}
        onChange={(value) => setParams({ tab: value }, { replace: true })}
      />
      {tab === "telegram" && <TelegramTab />}
      {tab === "jellyfin" && <JellyfinTab />}
      {tab === "webhooks" && <WebhooksTab />}
    </>
  );
}
