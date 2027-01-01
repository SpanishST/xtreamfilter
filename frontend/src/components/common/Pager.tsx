import { ChevronLeft, ChevronRight } from "lucide-react";

import { Button } from "@/components/ui/button";
import { t } from "@/i18n";

export function Pager({ page, pages, onPage }: { page: number; pages: number; onPage: (page: number) => void }) {
  return (
    <span className="flex items-center gap-3">
      <Button
        variant="outline"
        size="icon"
        aria-label={t("Previous page")}
        disabled={page <= 1}
        onClick={() => onPage(page - 1)}
      >
        <ChevronLeft aria-hidden />
      </Button>
      <span className="tabular-nums">
        {t("Page {page} of {pages}", { page, pages })}
      </span>
      <Button
        variant="outline"
        size="icon"
        aria-label={t("Next page")}
        disabled={page >= pages}
        onClick={() => onPage(page + 1)}
      >
        <ChevronRight aria-hidden />
      </Button>
    </span>
  );
}
