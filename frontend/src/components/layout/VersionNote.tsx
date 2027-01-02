import { useVersion } from "@/api/hooks/system";
import { t } from "@/i18n";

export function VersionNote() {
  const { data } = useVersion();
  if (!data) return null;
  return (
    <p className="text-[13px] text-muted-foreground">
      <a href="https://github.com/SpanishST/xtreamfilter" target="_blank" rel="noopener noreferrer" className="hover:text-foreground">
        {t("Version {version}", { version: data.current })}
      </a>
      {data.update_available && data.release_url && (
        <a
          href={data.release_url}
          target="_blank"
          rel="noopener noreferrer"
          className="mt-1 block font-semibold text-foreground underline underline-offset-4"
        >
          {t("Get version {version}", { version: data.latest })}
        </a>
      )}
    </p>
  );
}
