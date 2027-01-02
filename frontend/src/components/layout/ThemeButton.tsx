import { Moon, Sun } from "lucide-react";

import { t } from "@/i18n";
import { setTheme, useTheme } from "@/lib/theme";
import { cn } from "@/lib/utils";

/** Switches between the dark and the light theme. Named after the one it leads to. */
export function ThemeButton({ className }: { className?: string }) {
  const next = useTheme() === "dark" ? "light" : "dark";
  const Icon = next === "light" ? Sun : Moon;
  return (
    <button type="button" onClick={() => setTheme(next)} className={cn("flex items-center text-left", className)}>
      <Icon className="size-5 shrink-0 text-muted-foreground" strokeWidth={1.8} aria-hidden />
      {next === "light" ? t("Light mode") : t("Dark mode")}
    </button>
  );
}
