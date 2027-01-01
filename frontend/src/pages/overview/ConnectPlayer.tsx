import type { ReactNode } from "react";

import type { Source } from "@/api/types";
import { CopyButton } from "@/components/common/CopyButton";
import { t } from "@/i18n";

const BASE = window.location.origin;
const CREDENTIALS = "?username=USER&password=PASS";
export const PLAYER_ADDRESS = `${BASE}/merged/player_api.php${CREDENTIALS}`;

function AddressRow({ title, sub, url }: { title: string; sub: ReactNode; url: string }) {
  return (
    <li className="flex flex-wrap items-center gap-x-6 gap-y-2 border-t py-3.5">
      <div className="min-w-0 flex-[1_1_240px]">
        <div className="font-semibold">{title}</div>
        <div className="text-sm text-muted-foreground">{sub}</div>
      </div>
      <code className="min-w-0 flex-[2_1_240px] wide:order-last wide:basis-full font-mono text-[13px] break-all text-soft">{url}</code>
      <CopyButton text={url} name={t("{name} address", { name: title })} />
    </li>
  );
}

export function ConnectPlayer({ sources }: { sources: Source[] }) {
  const active = sources.filter((source) => source.enabled !== false);
  const routed = active.filter((source) => source.route);
  return (
    <section>
      <h2 className="text-lg font-semibold md:text-xl wide:pt-2">{t("Connect a player")}</h2>
      <p className="mt-1 mb-3.5 text-muted-foreground">
        {active.length > 1
          ? t("These addresses combine all your sources, with no duplicate IDs.")
          : t("Use one of these addresses in your player. Any username and password work.")}
      </p>
      <ul className="border-b">
        <AddressRow title="Xtream API" sub={t("For TiviMate, Smarters and similar")} url={PLAYER_ADDRESS} />
        <AddressRow
          title={t("M3U playlist")}
          sub={
            <>
              {t("For VLC, Kodi and others.")}{" "}
              <a href="/playlist.m3u" download className="text-foreground underline underline-offset-2">
                {t("Download")}
              </a>
            </>
          }
          url={`${BASE}/playlist.m3u`}
        />
        <AddressRow title={t("TV guide (XMLTV)")} sub={t("Adds programme listings")} url={`${BASE}/merged/xmltv.php`} />
      </ul>
      {routed.length > 0 && (
        <details className="group">
          <summary className="flex min-h-11 items-center gap-2 font-semibold">
            <span aria-hidden className="text-[10px] transition-transform group-open:rotate-90">
              ▶
            </span>
            {t("Use a single source instead")}
          </summary>
          <ul className="border-b">
            {routed.map((source) => (
              <AddressRow
                key={source.id}
                title={source.name}
                sub={t("Keeps the IDs of the provider")}
                url={`${BASE}/${source.route}/player_api.php${CREDENTIALS}`}
              />
            ))}
          </ul>
        </details>
      )}
    </section>
  );
}
