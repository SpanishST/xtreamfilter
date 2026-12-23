import type { ReactNode } from "react";
import { ChevronLeft } from "lucide-react";
import { Link } from "react-router-dom";

interface PageHeaderProps {
  title: string;
  sub?: ReactNode;
  /** Buttons on the right. */
  children?: ReactNode;
  back?: { to: string; label: string };
}

export function PageHeader({ title, sub, children, back }: PageHeaderProps) {
  return (
    <header>
      {back && (
        <Link
          to={back.to}
          className="inline-flex min-h-11 items-center gap-2 text-muted-foreground hover:text-foreground"
        >
          <ChevronLeft className="size-4" aria-hidden />
          {back.label}
        </Link>
      )}
      <div className="flex flex-wrap items-center justify-between gap-x-6 gap-y-4">
        <div className="min-w-0 flex-[1_1_280px]">
          <h1 className="text-[27px] leading-[1.15] font-semibold tracking-[-0.02em] text-balance md:text-[34px]">
            {title}
          </h1>
          {sub && (
            <p aria-live="polite" className="mt-1.5 text-muted-foreground md:mt-2 md:text-base">
              {sub}
            </p>
          )}
        </div>
        {children && <div className="flex flex-wrap items-center gap-2.5">{children}</div>}
      </div>
    </header>
  );
}
