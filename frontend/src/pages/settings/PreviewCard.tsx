import { useState } from "react";
import { Download, Eye, EyeOff, RefreshCw } from "lucide-react";

import { usePreview } from "@/api/hooks/settings";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";

export function PreviewCard() {
  const [loaded, setLoaded] = useState(false);
  const preview = usePreview(loaded);

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center justify-between gap-2">
          <span className="flex items-center gap-2">
            <EyeOff className="size-5 text-primary" aria-hidden />
            Preview
          </span>
          <Button
            size="sm"
            variant="secondary"
            disabled={preview.isFetching}
            onClick={() => {
              setLoaded(true);
              void preview.refetch();
            }}
          >
            <RefreshCw className={`size-4 ${preview.isFetching ? "animate-spin" : ""}`} aria-hidden />
            Refresh Preview
          </Button>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-3">
        <div className="min-h-24 rounded-lg border border-border bg-black/30 p-4 text-sm">
          {!loaded && <p className="text-muted-foreground">Click refresh to see filtered playlist preview</p>}
          {loaded && preview.isPending && <p className="text-muted-foreground">Generating preview...</p>}
          {loaded && preview.isError && <p className="text-red-400">Error loading preview</p>}
          {loaded && preview.data && (
            <div className="space-y-3">
              <p className="whitespace-pre-wrap font-mono text-xs text-muted-foreground">
                {preview.data.stats || "No stats available"}
              </p>
              {preview.data.sample_channels && preview.data.sample_channels.length > 0 && (
                <div>
                  <strong className="text-sm">Sample channels:</strong>
                  <div className="mt-1 space-y-0.5">
                    {preview.data.sample_channels.map((channel, index) => (
                      <p key={index} className="truncate font-mono text-xs text-muted-foreground">
                        {channel}
                      </p>
                    ))}
                  </div>
                </div>
              )}
            </div>
          )}
        </div>
        <div className="flex flex-wrap gap-2">
          <Button size="sm" variant="default" asChild>
            <a href="/playlist.m3u" target="_blank" rel="noopener noreferrer">
              <Download className="size-4" aria-hidden /> Download Playlist
            </a>
          </Button>
          <Button size="sm" variant="secondary" asChild>
            <a href="/playlist.m3u" target="_blank" rel="noopener noreferrer">
              <Eye className="size-4" aria-hidden /> View Raw M3U
            </a>
          </Button>
        </div>
      </CardContent>
    </Card>
  );
}
