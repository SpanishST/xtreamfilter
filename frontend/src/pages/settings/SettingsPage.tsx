import { useState } from "react";
import { Settings } from "lucide-react";

import { CacheStatusCard } from "./CacheStatusCard";
import { ConnectionUrlsCard } from "./ConnectionUrlsCard";
import { ContentTypesCard } from "./ContentTypesCard";
import { DatabaseMaintenanceCard } from "./DatabaseMaintenanceCard";
import { FilterRulesCard } from "./FilterRulesCard";
import { JellyfinDialog } from "./JellyfinDialog";
import { PreviewCard } from "./PreviewCard";
import { SourcesCard } from "./SourcesCard";
import { TelegramDialog } from "./TelegramDialog";
import { WebhooksDialog } from "./WebhooksDialog";

export default function SettingsPage() {
  const [telegramOpen, setTelegramOpen] = useState(false);
  const [jellyfinOpen, setJellyfinOpen] = useState(false);
  const [webhooksOpen, setWebhooksOpen] = useState(false);

  return (
    <div className="space-y-5">
      <div>
        <h1 className="flex items-center gap-2 text-2xl font-bold tracking-tight">
          <Settings className="size-6 text-primary" aria-hidden />
          Settings
        </h1>
        <p className="text-sm text-muted-foreground">
          Configure sources, filters, integrations and maintenance for your IPTV pipeline.
        </p>
      </div>

      <div className="mx-auto max-w-6xl space-y-3">
        <CacheStatusCard />
        <ConnectionUrlsCard
          onOpenTelegram={() => setTelegramOpen(true)}
          onOpenJellyfin={() => setJellyfinOpen(true)}
          onOpenWebhooks={() => setWebhooksOpen(true)}
        />
        <SourcesCard />
        <ContentTypesCard />
        <FilterRulesCard />
        <PreviewCard />
        <DatabaseMaintenanceCard />
      </div>

      <TelegramDialog open={telegramOpen} onOpenChange={setTelegramOpen} />
      <JellyfinDialog open={jellyfinOpen} onOpenChange={setJellyfinOpen} />
      <WebhooksDialog open={webhooksOpen} onOpenChange={setWebhooksOpen} />
    </div>
  );
}
