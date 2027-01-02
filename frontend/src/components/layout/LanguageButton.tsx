import { Languages } from "lucide-react";
import { toast } from "sonner";

import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { LANGUAGES, setLanguage, t, useLanguage, type Language } from "@/i18n";
import { cn } from "@/lib/utils";

/** Shows the language of the page, and offers the others in their own words. */
export function LanguageButton({ className }: { className?: string }) {
  const language = useLanguage();
  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        aria-label={t("Language: {name}", { name: LANGUAGES[language] })}
        className={cn("flex cursor-pointer items-center text-left", className)}
      >
        <Languages className="size-5 shrink-0 text-muted-foreground" strokeWidth={1.8} aria-hidden />
        {LANGUAGES[language]}
      </DropdownMenuTrigger>
      <DropdownMenuContent className="min-w-44">
        <DropdownMenuRadioGroup
          value={language}
          onValueChange={(next) =>
            void setLanguage(next as Language).catch(() => toast.error(t("Something went wrong. Try again.")))
          }
        >
          {Object.entries(LANGUAGES).map(([code, name]) => (
            <DropdownMenuRadioItem key={code} value={code} lang={code} className="min-h-11 text-[15px]">
              {name}
            </DropdownMenuRadioItem>
          ))}
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
