import { useState } from "react";
import { NavLink, Outlet, useLocation } from "react-router-dom";
import {
  ArrowUpRight,
  History as HistoryIcon,
  Menu,
  Radar,
  ScrollText,
  Settings,
  ShoppingCart,
  Tv,
} from "lucide-react";

import { useCartStatus, useVersion } from "@/api/hooks/system";
import { Button } from "@/components/ui/button";
import { Sheet, SheetContent, SheetTitle, SheetTrigger } from "@/components/ui/sheet";
import { cn } from "@/lib/utils";

const NAV_ITEMS = [
  { to: "/", label: "Settings", icon: Settings, end: true },
  { to: "/browse", label: "Browse", icon: Tv, end: false },
  { to: "/cart", label: "Cart", icon: ShoppingCart, end: false, cartBadge: true },
  { to: "/monitor", label: "Monitor", icon: Radar, end: false },
  { to: "/history", label: "History", icon: HistoryIcon, end: false },
  { to: "/logs", label: "Logs", icon: ScrollText, end: false },
] as const;

function navLinkClasses(isActive: boolean) {
  return cn(
    "inline-flex h-8 items-center gap-1.5 rounded-md px-3 text-sm font-medium transition-colors",
    isActive
      ? "bg-primary/10 text-primary"
      : "text-muted-foreground hover:bg-muted hover:text-foreground",
  );
}

function CartBadge() {
  const { data } = useCartStatus(15_000);
  const count = (data?.queued ?? 0) + (data?.downloading ?? 0);
  if (count <= 0) return null;
  return (
    <span
      className="ml-0.5 inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-destructive px-1 text-[10px] font-bold text-destructive-foreground"
      aria-label={`${count} items in cart`}
    >
      {count}
    </span>
  );
}

function VersionBadge() {
  const { data } = useVersion();
  if (!data) return null;
  if (data.update_available && data.release_url) {
    return (
      <a
        href={data.release_url}
        target="_blank"
        rel="noopener noreferrer"
        className="inline-flex items-center gap-1 rounded-full bg-primary/15 px-2.5 py-0.5 text-xs font-medium text-primary transition-colors hover:bg-primary/25"
        title={`Update available: v${data.latest}`}
      >
        v{data.current}
        <ArrowUpRight className="size-3" aria-hidden />
        <span className="sr-only">Update available</span>
      </a>
    );
  }
  return (
    <span className="rounded-full bg-muted px-2.5 py-0.5 text-xs text-muted-foreground">
      v{data.current}
    </span>
  );
}

function NavLinks({ onNavigate }: { onNavigate?: () => void }) {
  return (
    <>
      {NAV_ITEMS.map((item) => {
        const label = (
          <>
            <item.icon className="size-4" aria-hidden />
            {item.label}
            {"cartBadge" in item && item.cartBadge && <CartBadge />}
          </>
        );
        return (
          <NavLink
            key={item.to}
            to={item.to}
            end={item.end}
            onClick={onNavigate}
            className={({ isActive: active }) => navLinkClasses(active)}
          >
            {label}
          </NavLink>
        );
      })}
    </>
  );
}

export function AppShell() {
  const [mobileOpen, setMobileOpen] = useState(false);
  const location = useLocation();

  return (
    <div className="flex min-h-screen flex-col bg-background">
      <header className="sticky top-0 z-40 border-b bg-background/85 backdrop-blur supports-[backdrop-filter]:bg-background/70">
        <div className="mx-auto flex h-14 max-w-7xl items-center gap-3 px-4">
          <NavLink to="/" className="flex items-center gap-2 font-bold text-primary">
            <Tv className="size-5" aria-hidden />
            <span className="hidden sm:inline">XtreamFilter</span>
          </NavLink>
          <VersionBadge />

          <nav className="ml-auto hidden items-center gap-1 md:flex" aria-label="Main">
            <NavLinks />
          </nav>

          <Sheet open={mobileOpen} onOpenChange={setMobileOpen}>
            <SheetTrigger asChild>
              <Button variant="ghost" size="icon" className="ml-auto md:hidden" aria-label="Open menu">
                <Menu className="size-5" />
              </Button>
            </SheetTrigger>
            <SheetContent side="left" className="w-64 p-4">
              <SheetTitle className="flex items-center gap-2 text-primary">
                <Tv className="size-5" aria-hidden />
                XtreamFilter
              </SheetTitle>
              <nav className="mt-6 flex flex-col gap-1" aria-label="Main">
                <NavLinks onNavigate={() => setMobileOpen(false)} />
              </nav>
            </SheetContent>
          </Sheet>
        </div>
      </header>

      <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-6" key={location.pathname}>
        <Outlet />
      </main>

      <footer className="border-t py-5 text-center text-xs text-muted-foreground">
        <a
          href="https://github.com/SpanishST/xtreamfilter"
          target="_blank"
          rel="noopener noreferrer"
          className="opacity-60 transition-opacity hover:text-primary hover:opacity-100"
        >
          ★ XtreamFilter on GitHub
        </a>
      </footer>
    </div>
  );
}