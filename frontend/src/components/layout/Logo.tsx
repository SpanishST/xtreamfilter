export function Logo() {
  return (
    <span className="flex items-center gap-[11px] text-[17px] font-semibold">
      <svg aria-hidden width="30" height="24" viewBox="0 0 30 24" className="shrink-0">
        <rect width="30" height="24" rx="6" className="fill-foreground" />
        <rect x="5" y="5" width="5" height="14" className="fill-[#8a6500] light:fill-[#f2c94c]" />
        <rect x="12.5" y="5" width="5" height="14" className="fill-[#17717d] light:fill-[#4fb0bd]" />
        <rect x="20" y="5" width="5" height="14" className="fill-[#a43a6e] light:fill-[#d0679a]" />
      </svg>
      XtreamFilter
    </span>
  );
}
