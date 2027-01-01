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
import { phrase, type PlainText } from "@/i18n";

export interface NavItem {
  to: string;
  label: PlainText;
  icon: LucideIcon;
  /** Only the exact path is active. */
  end?: boolean;
}

export const MAIN_NAV: NavItem[] = [
  { to: "/", label: phrase("Overview"), icon: House, end: true },
  { to: "/browse", label: phrase("Browse"), icon: Search },
  { to: "/cart", label: phrase("Cart"), icon: ShoppingCart },
  { to: "/monitor", label: phrase("Monitor"), icon: Binoculars },
  { to: "/downloads", label: phrase("Downloads"), icon: Download },
];

export const SETUP_NAV: NavItem[] = [
  { to: "/filters", label: phrase("Filters"), icon: ListFilter },
  { to: "/settings", label: phrase("Settings"), icon: Settings2 },
  { to: "/logs", label: phrase("Logs"), icon: TextAlignStart },
];
