import { useVersion } from "@/api/hooks/system";

export function VersionNote() {
  const { data } = useVersion();
  if (!data) return null;
  return (
    <p className="text-[13px] text-muted-foreground">
      <a href="https://github.com/SpanishST/xtreamfilter" target="_blank" rel="noopener noreferrer" className="hover:text-foreground">
        Version {data.current}
      </a>
      {data.update_available && data.release_url && (
        <a
          href={data.release_url}
          target="_blank"
          rel="noopener noreferrer"
          className="mt-1 block font-semibold text-foreground underline underline-offset-4"
        >
          Get version {data.latest}
        </a>
      )}
    </p>
  );
}
