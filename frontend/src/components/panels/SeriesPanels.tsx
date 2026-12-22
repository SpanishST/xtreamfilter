import { useState } from "react";

import { useMonitoredSeries } from "@/api/hooks/monitor";
import { findMonitor, type PlayTarget, type Title } from "@/lib/titles";

import { EpisodesPanel } from "./EpisodesPanel";
import { MonitorPanel } from "./MonitorPanel";

/** Episodes of a series, with its monitoring one step away. */
export function SeriesPanels({
  title,
  onPlay,
  onClose,
}: {
  title: Title;
  onPlay: (target: PlayTarget) => void;
  onClose: () => void;
}) {
  const [monitoring, setMonitoring] = useState(false);
  const monitored = useMonitoredSeries();
  if (monitoring) {
    return (
      <MonitorPanel
        title={title}
        entry={findMonitor(monitored.data?.series ?? [], title)}
        onClose={() => setMonitoring(false)}
      />
    );
  }
  return <EpisodesPanel title={title} onPlay={onPlay} onMonitor={() => setMonitoring(true)} onClose={onClose} />;
}
