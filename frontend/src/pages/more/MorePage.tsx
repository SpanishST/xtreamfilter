import { ChevronRight, Download, Folder, Link2, ListFilter, Settings2, TextAlignStart } from "lucide-react";
import { Link } from "react-router-dom";

import { PageHeader } from "@/components/common/PageHeader";
import { LanguageButton } from "@/components/layout/LanguageButton";
import { SupportLink } from "@/components/layout/SupportLink";
import { ThemeButton } from "@/components/layout/ThemeButton";
import { VersionNote } from "@/components/layout/VersionNote";
import { phrase, t } from "@/i18n";

const LINKS = [
  { to: "/downloads", icon: Download, title: phrase("Downloads"), sub: phrase("Every file saved to your library") },
  { to: "/filters", icon: ListFilter, title: phrase("Filters"), sub: phrase("What each source sends to your players") },
  { to: "/settings", icon: Settings2, title: phrase("Settings"), sub: phrase("Refresh, content types, maintenance") },
  { to: "/settings/downloads", icon: Folder, title: phrase("Download settings"), sub: phrase("Folders, schedule and speed") },
  { to: "/settings/integrations", icon: Link2, title: phrase("Integrations"), sub: phrase("Telegram, Jellyfin and webhooks") },
  { to: "/logs", icon: TextAlignStart, title: phrase("Logs"), sub: phrase("What XtreamFilter did") },
];

/** Phone-only hub for the pages that have no tab of their own. */
export default function MorePage() {
  return (
    <>
      <PageHeader title={t("More")} />
      <nav aria-label={t("More pages")} className="border-b">
        {LINKS.map((link) => (
          <Link key={link.to} to={link.to} className="flex min-h-[68px] items-center gap-4 border-t py-2.5">
            <link.icon className="size-[22px] shrink-0 text-muted-foreground" strokeWidth={1.8} aria-hidden />
            <span className="min-w-0 flex-1">
              <span className="block text-base font-semibold">{t(link.title)}</span>
              <span className="block text-sm text-muted-foreground">{t(link.sub)}</span>
            </span>
            <ChevronRight className="size-4 text-muted-foreground" aria-hidden />
          </Link>
        ))}
      </nav>
      <ThemeButton className="-mt-6 min-h-[68px] gap-4 border-b text-base font-semibold" />
      <LanguageButton className="-mt-6 min-h-[68px] gap-4 border-b text-base font-semibold" />
      <SupportLink className="-mt-6 min-h-[68px] gap-4 border-b text-base font-semibold" />
      <VersionNote />
    </>
  );
}
