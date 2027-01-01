import { useEffect } from "react";
import { Ellipsis } from "lucide-react";
import { NavLink, Outlet, useLocation } from "react-router-dom";

import { useCartStatus, useFollowDownloads } from "@/api/hooks/system";
import { useLiveUpdates } from "@/api/live";
import { phrase, t, tn } from "@/i18n";
import { cn } from "@/lib/utils";

import { LanguageButton } from "./LanguageButton";
import { Logo } from "./Logo";
import { MAIN_NAV, SETUP_NAV, type NavItem } from "./navigation";
import { SupportLink } from "./SupportLink";
import { ThemeButton } from "./ThemeButton";
import { VersionNote } from "./VersionNote";

/** Files waiting or downloading. */
function useCartCount(): number {
  const { data } = useCartStatus();
  return (data?.queued ?? 0) + (data?.downloading ?? 0);
}

function SidebarLink({ item, badge = 0 }: { item: NavItem; badge?: number }) {
  return (
    <NavLink
      to={item.to}
      end={item.end}
      className={({ isActive }) =>
        cn(
          "flex min-h-11 items-center gap-3 rounded-[9px] px-3 transition-colors",
          isActive
            ? "bg-secondary font-semibold text-foreground"
            : "text-muted-foreground hover:bg-secondary/60 hover:text-foreground",
        )
      }
    >
      <item.icon className="size-5 shrink-0" strokeWidth={1.8} aria-hidden />
      {t(item.label)}
      {badge > 0 && (
        <span
          aria-label={tn(badge, "{n} waiting", "{n} waiting")}
          className="ml-auto h-6 min-w-6 rounded-xl bg-primary px-[7px] text-center text-[13px] leading-6 font-semibold text-primary-foreground tabular-nums"
        >
          {badge}
        </span>
      )}
    </NavLink>
  );
}

function PhoneTabs({ cartCount }: { cartCount: number }) {
  const { pathname } = useLocation();
  const tabs: NavItem[] = [...MAIN_NAV.slice(0, 4), { to: "/more", label: phrase("More"), icon: Ellipsis }];
  // Pages without their own tab live under "More".
  const inMore = !MAIN_NAV.slice(0, 4).some((item) => (item.end ? pathname === item.to : pathname.startsWith(item.to)));
  return (
    <nav
      aria-label={t("Main")}
      className="fixed inset-x-0 bottom-0 z-20 flex border-t bg-card px-1.5 pt-1.5 pb-[max(0.625rem,env(safe-area-inset-bottom))] md:hidden"
    >
      {tabs.map((tab) => {
        const active = tab.to === "/more" ? inMore : tab.to === "/" ? pathname === "/" : pathname.startsWith(tab.to);
        return (
          <NavLink
            key={tab.to}
            to={tab.to}
            aria-current={active ? "page" : undefined}
            className={cn(
              "relative flex min-h-[52px] flex-1 flex-col items-center justify-center gap-1 text-[13px]",
              active ? "font-semibold text-foreground" : "text-muted-foreground",
            )}
          >
            <tab.icon className="size-[22px]" strokeWidth={1.8} aria-hidden />
            {t(tab.label)}
            {tab.to === "/cart" && cartCount > 0 && (
              <span
                aria-label={tn(cartCount, "{n} waiting", "{n} waiting")}
                className="absolute top-px left-[calc(50%+5px)] h-[18px] min-w-[18px] rounded-[9px] bg-primary px-1 text-center text-xs leading-[18px] font-semibold text-primary-foreground"
              >
                {cartCount}
              </span>
            )}
          </NavLink>
        );
      })}
    </nav>
  );
}

export function AppShell() {
  const { pathname } = useLocation();
  const cartCount = useCartCount();
  useLiveUpdates();
  useFollowDownloads();

  useEffect(() => {
    // Keep the braces: recent browsers return a promise here, and React would
    // call it as a cleanup function.
    window.scrollTo(0, 0);
  }, [pathname]);

  return (
    <div className="md:flex">
      <aside className="sticky top-0 hidden h-dvh w-[212px] shrink-0 flex-col gap-5.5 overflow-y-auto border-r px-3.5 py-6 md:flex">
        <NavLink to="/" className="px-3">
          <Logo />
        </NavLink>
        <nav aria-label={t("Main")} className="flex flex-col gap-[3px]">
          {MAIN_NAV.map((item) => (
            <SidebarLink key={item.to} item={item} badge={item.to === "/cart" ? cartCount : 0} />
          ))}
          <hr className="my-2.5" />
          {SETUP_NAV.map((item) => (
            <SidebarLink key={item.to} item={item} />
          ))}
          <ThemeButton className="min-h-11 gap-3 rounded-[9px] px-3 text-muted-foreground transition-colors hover:bg-secondary/60 hover:text-foreground" />
          <LanguageButton className="min-h-11 gap-3 rounded-[9px] px-3 text-muted-foreground transition-colors hover:bg-secondary/60 hover:text-foreground" />
        </nav>
        <div className="mt-auto flex flex-col gap-2.5">
          <SupportLink className="min-h-11 gap-3 rounded-[9px] px-3 text-muted-foreground" />
          <div className="px-3">
            <VersionNote />
          </div>
        </div>
      </aside>
      <main className="min-w-0 flex-1 px-5 pt-5 pb-28 md:px-[clamp(16px,3.2vw,44px)] md:pt-9 md:pb-12">
        {/* Posters can fill any screen; text and rows stop somewhere. */}
        <div className={cn("flex flex-col gap-6 md:gap-8", pathname !== "/browse" && "max-w-[2400px]")}>
          <Outlet />
        </div>
      </main>
      <PhoneTabs cartCount={cartCount} />
    </div>
  );
}
