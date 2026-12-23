import { ChevronRight, Download, Folder, Link2, ListFilter, Settings2, TextAlignStart } from "lucide-react";
import { Link } from "react-router-dom";

import { PageHeader } from "@/components/common/PageHeader";
import { SupportLink } from "@/components/layout/SupportLink";
import { ThemeButton } from "@/components/layout/ThemeButton";
import { VersionNote } from "@/components/layout/VersionNote";

const LINKS = [
  { to: "/downloads", icon: Download, title: "Downloads", sub: "Every file saved to your library" },
  { to: "/filters", icon: ListFilter, title: "Filters", sub: "What each source sends to your players" },
  { to: "/settings", icon: Settings2, title: "Settings", sub: "Refresh, content types, maintenance" },
  { to: "/settings/downloads", icon: Folder, title: "Download settings", sub: "Folders, schedule and speed" },
  { to: "/settings/integrations", icon: Link2, title: "Integrations", sub: "Telegram, Jellyfin and webhooks" },
  { to: "/logs", icon: TextAlignStart, title: "Logs", sub: "What XtreamFilter did" },
];

/** Phone-only hub for the pages that have no tab of their own. */
export default function MorePage() {
  return (
    <>
      <PageHeader title="More" />
      <nav aria-label="More pages" className="border-b">
        {LINKS.map((link) => (
          <Link key={link.to} to={link.to} className="flex min-h-[68px] items-center gap-4 border-t">
            <link.icon className="size-[22px] shrink-0 text-muted-foreground" strokeWidth={1.8} aria-hidden />
            <span className="min-w-0 flex-1">
              <span className="block text-base font-semibold">{link.title}</span>
              <span className="block text-sm text-muted-foreground">{link.sub}</span>
            </span>
            <ChevronRight className="size-4 text-muted-foreground" aria-hidden />
          </Link>
        ))}
      </nav>
      <ThemeButton className="-mt-6 min-h-[68px] gap-4 border-b text-base font-semibold" />
      <SupportLink className="-mt-6 min-h-[68px] gap-4 border-b text-base font-semibold" />
      <VersionNote />
    </>
  );
}
