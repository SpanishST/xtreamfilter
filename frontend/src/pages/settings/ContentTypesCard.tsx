import { useSaveSetup, useSetup } from "@/api/hooks/settings";
import { useState } from "react";
import { toast } from "sonner";
import { Clapperboard, ListChecks, Monitor, Save, Tv } from "lucide-react";

import { CollapsibleCard } from "@/components/common/CollapsibleCard";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { useSyncedForm } from "@/lib/useSyncedForm";

interface ContentTypesForm {
  live: boolean;
  vod: boolean;
  series: boolean;
}

export function ContentTypesCard() {
  const setup = useSetup();
  const saveSetup = useSaveSetup();
  const [form, setForm] = useState<ContentTypesForm>({ live: true, vod: true, series: true });

  useSyncedForm(setup.data, (value) =>
    setForm({
      live: value.content_types.live,
      vod: value.content_types.vod,
      series: value.content_types.series,
    }),
  );

  const save = () => {
    if (!setup.data) return;
    // Keep the legacy single-source credentials untouched while saving the
    // content types (the old /save form silently wiped them).
    saveSetup.mutate(
      {
        host: setup.data.host,
        username: setup.data.username,
        password: setup.data.password,
        content_types: form,
      },
      {
        onSuccess: () => toast.success("Settings saved"),
        onError: (error) => toast.error(error instanceof Error ? error.message : "Failed to save settings"),
      },
    );
  };

  return (
    <CollapsibleCard
      icon={<ListChecks className="size-5 text-primary" aria-hidden />}
      title="Content Types"
      description="Choose which content types are included in the playlist and catalogue."
    >
      <div className="space-y-4">
        <div className="flex flex-wrap gap-8">
          <label className="flex cursor-pointer items-center gap-2">
            <Checkbox
              checked={form.live}
              onCheckedChange={(checked) => setForm((prev) => ({ ...prev, live: checked === true }))}
            />
            <span className="flex items-center gap-1.5">
              <Tv className="size-4 text-muted-foreground" aria-hidden /> Live TV
            </span>
          </label>
          <label className="flex cursor-pointer items-center gap-2">
            <Checkbox
              checked={form.vod}
              onCheckedChange={(checked) => setForm((prev) => ({ ...prev, vod: checked === true }))}
            />
            <span className="flex items-center gap-1.5">
              <Clapperboard className="size-4 text-muted-foreground" aria-hidden /> Movies (VOD)
            </span>
          </label>
          <label className="flex cursor-pointer items-center gap-2">
            <Checkbox
              checked={form.series}
              onCheckedChange={(checked) => setForm((prev) => ({ ...prev, series: checked === true }))}
            />
            <span className="flex items-center gap-1.5">
              <Monitor className="size-4 text-muted-foreground" aria-hidden /> TV Series
            </span>
          </label>
        </div>
        <Button size="sm" disabled={saveSetup.isPending || setup.isLoading} onClick={save}>
          <Save className="size-4" aria-hidden />
          {saveSetup.isPending ? "Saving…" : "Save Settings"}
        </Button>
      </div>
    </CollapsibleCard>
  );
}
