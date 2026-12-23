import {
  Binoculars,
  Download,
  House,
  ListFilter,
  Search,
  Settings2,
  ShoppingCart,
  TextAlignStart,
  type LucideIcon,
} from "lucide-react";

export interface NavItem {
  to: string;
  label: string;
  icon: LucideIcon;
  /** Only the exact path is active. */
  end?: boolean;
}

export const MAIN_NAV: NavItem[] = [
  { to: "/", label: "Overview", icon: House, end: true },
  { to: "/browse", label: "Browse", icon: Search },
  { to: "/cart", label: "Cart", icon: ShoppingCart },
  { to: "/monitor", label: "Monitor", icon: Binoculars },
  { to: "/downloads", label: "Downloads", icon: Download },
];

export const SETUP_NAV: NavItem[] = [
  { to: "/filters", label: "Filters", icon: ListFilter },
  { to: "/settings", label: "Settings", icon: Settings2 },
  { to: "/logs", label: "Logs", icon: TextAlignStart },
];
