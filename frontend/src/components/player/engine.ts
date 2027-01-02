import type { ContentType, PlayerInfo } from "@/api/types";
import { locales, t, tn } from "@/i18n";

/** What both streaming libraries offer to stop playback. */
export interface StreamHandle {
  destroy: () => void;
}

export type Strategy = "native" | "hls" | "transcode";

export function pickStrategy(type: ContentType, format: string): Strategy {
  if (type === "live") return "transcode";
  if (format === "m3u8") return "hls";
  return ["mp4", "m4v", "webm", "ogg"].includes(format) ? "native" : "transcode";
}

/** Only the sound needs converting when the browser already reads the picture. */
export function transcodeUrl(path: string, ext: string, type: ContentType, info: PlayerInfo | null): string {
  const readable = ["h264", "vp8", "vp9", "av1"].includes((info?.video_codec ?? "").toLowerCase());
  const audioOnly = type !== "live" && readable ? "&audio_only=true" : "";
  return `/api/player/transcode/${path}?ext=${encodeURIComponent(ext)}${audioOnly}`;
}

/** The libraries are large, so they load with the first video that needs them. */
export async function attachMpegTs(video: HTMLVideoElement, url: string, onFail: () => void): Promise<StreamHandle> {
  const { default: mpegts } = await import("mpegts.js");
  if (!mpegts.isSupported()) {
    video.src = url;
    return { destroy: () => {} };
  }
  const player = mpegts.createPlayer(
    { type: "mpegts", isLive: true, url: new URL(url, window.location.origin).href },
    {
      enableWorker: true,
      lazyLoad: false,
      liveBufferLatencyChasing: true,
      liveBufferLatencyMaxLatency: 8,
      liveBufferLatencyMinRemain: 1.5,
      stashInitialSize: 384 * 1024,
    },
  );
  player.on(mpegts.Events.ERROR, onFail);
  player.attachMediaElement(video);
  player.load();
  return { destroy: () => player.destroy() };
}

export async function attachHls(video: HTMLVideoElement, url: string, onFail: () => void): Promise<StreamHandle> {
  const { default: Hls } = await import("hls.js");
  if (!Hls.isSupported()) {
    video.src = url;
    return { destroy: () => {} };
  }
  const hls = new Hls({ maxBufferLength: 30, maxMaxBufferLength: 60 });
  hls.on(Hls.Events.ERROR, (_event, data) => {
    if (data.fatal) onFail();
  });
  hls.loadSource(url);
  hls.attachMedia(video);
  return { destroy: () => hls.destroy() };
}

/** "0:42:12" or "3:07" */
export function clock(totalSeconds: number): string {
  const seconds = Math.max(0, Math.floor(totalSeconds));
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const rest = String(seconds % 60).padStart(2, "0");
  return hours > 0 ? `${hours}:${String(minutes).padStart(2, "0")}:${rest}` : `${minutes}:${rest}`;
}

const CHANNELS: Record<number, string> = { 1: "mono", 2: "stereo", 6: "5.1", 8: "7.1" };

export function audioLabel(track: NonNullable<PlayerInfo["audio_tracks"]>[number]): string {
  let language = track.language && track.language !== "und" ? track.language : "";
  if (language) {
    try {
      language = new Intl.DisplayNames([locales().dates], { type: "language" }).of(language) ?? language;
    } catch {
      // Not a language code: show it as it is.
    }
  }
  const channels = track.channels ? (CHANNELS[track.channels] ?? tn(track.channels, "{n} audio channel", "{n} audio channels")) : "";
  return [language || t("Track {n}", { n: track.index + 1 }), track.title, channels].filter(Boolean).join(", ");
}
