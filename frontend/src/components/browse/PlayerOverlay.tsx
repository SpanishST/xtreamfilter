import { useCallback, useEffect, useRef, useState } from "react";
import { toast } from "sonner";
import Hls from "hls.js";
import mpegts from "mpegts.js";
import { Copy, Loader2, Volume2, X } from "lucide-react";

import type { PlayerInfo } from "@/api/types";
import { apiGet } from "@/api/client";
import { Button } from "@/components/ui/button";

import type { PlayTarget } from "./types";

/** Minimal shape shared by the mpegts.js and hls.js player instances. */
interface PlayerLike {
  destroy?: () => void;
  detachMedia?: () => void;
  load?: () => void;
}

type Strategy = "transcode" | "hls" | "native";

function detectPlayerStrategy(contentType: string, fmt: string): Strategy {
  // Live streams are ALWAYS transcoded server-side via ffmpeg.
  if (contentType === "live") return "transcode";
  if (fmt === "m3u8") return "hls";
  if (["mp4", "m4v", "webm", "ogg"].includes(fmt)) return "native";
  // mkv, avi, etc. — transcode to fMP4.
  return "transcode";
}

function formatTime(seconds: number): string {
  const s = Math.floor(seconds);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  if (h > 0) return `${h}:${String(m).padStart(2, "0")}:${String(sec).padStart(2, "0")}`;
  return `${m}:${String(sec).padStart(2, "0")}`;
}

function absoluteUrl(url: string): string {
  return url.startsWith("/") ? window.location.origin + url : url;
}

/** Chrome autoplay workaround: retry muted when the direct play() is rejected. */
function safePlay(video: HTMLVideoElement): void {
  const playPromise = video.play();
  if (playPromise !== undefined) {
    playPromise.catch((err: unknown) => {
      const name = err instanceof Error ? err.name : "";
      if (name === "AbortError" || name === "NotAllowedError") {
        video.muted = true;
        video
          .play()
          .then(() => toast.info("Playback started muted — click 🔊 to unmute"))
          .catch(() => {});
      }
    });
  }
}

interface PlayerOverlayProps {
  target: PlayTarget;
  /** 0-based index of the source in the enabled sources list. */
  sourceIndex: number;
  /** Human-readable source name for the header badge. */
  sourceName?: string;
  onClose: () => void;
}

/**
 * Full-screen in-browser player. Mirrors the legacy player strategies:
 * live → ffmpeg transcode → MPEG-TS → mpegts.js; m3u8 → hls.js (native
 * fallback); native containers → <video>; anything else → fMP4 transcode.
 */
export function PlayerOverlay({ target, sourceIndex, sourceName, onClose }: PlayerOverlayProps) {
  const videoRef = useRef<HTMLVideoElement>(null);
  const wrapRef = useRef<HTMLDivElement>(null);
  const instanceRef = useRef<PlayerLike | null>(null);

  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [duration, setDuration] = useState(0);
  const [seekPos, setSeekPos] = useState(0);
  const [audioTracks, setAudioTracks] = useState<PlayerInfo["audio_tracks"]>([]);
  const [showSeekBar, setShowSeekBar] = useState(false);

  // Non-React state the playback callbacks need (legacy module-level vars).
  const streamUrlRef = useRef("");
  const transcodeBaseRef = useRef("");
  const isTranscodedVodRef = useRef(false);
  const [audioTrackIndex, setAudioTrackIndex] = useState(-1);
  const seekOffsetRef = useRef(0);
  const durationRef = useRef(0);

  const destroyInstance = useCallback(() => {
    const instance = instanceRef.current;
    if (instance) {
      try {
        if (instance.destroy) instance.destroy();
        else if (instance.detachMedia) instance.detachMedia();
      } catch {
        // Best-effort cleanup.
      }
      instanceRef.current = null;
    }
    const video = videoRef.current;
    if (video) {
      video.removeAttribute("src");
      video.load();
    }
    setShowSeekBar(false);
  }, []);

  const initTranscodedLive = useCallback((video: HTMLVideoElement, url: string) => {
    if (!mpegts.isSupported()) {
      video.src = url;
      safePlay(video);
      return;
    }
    const player = mpegts.createPlayer(
      { type: "mpegts", isLive: true, url: absoluteUrl(url) },
      {
        enableWorker: true,
        lazyLoad: false,
        liveBufferLatencyChasing: true,
        liveBufferLatencyMaxLatency: 8.0,
        liveBufferLatencyMinRemain: 1.5,
        stashInitialSize: 384 * 1024,
      },
    );
    player.attachMediaElement(video);
    player.load();
    safePlay(video);
    player.on(mpegts.Events.ERROR, (type: unknown, detail: unknown) => {
      const errorMsg = String((detail as { msg?: string })?.msg ?? detail ?? "");
      if (type === mpegts.ErrorTypes.NETWORK_ERROR || type === mpegts.ErrorTypes.MEDIA_ERROR) {
        setLoading(false);
        setError(`Stream error: ${errorMsg || String(type)}. Try Copy URL → VLC.`);
      }
    });
    instanceRef.current = player as unknown as PlayerLike;
  }, []);

  const initHls = useCallback((video: HTMLVideoElement, url: string) => {
    const absolute = absoluteUrl(url);
    if (!Hls.isSupported()) {
      // Safari has native HLS support.
      video.src = absolute;
      video.play().catch(() => {});
      return;
    }
    const hls = new Hls({ maxBufferLength: 30, maxMaxBufferLength: 60 });
    hls.loadSource(absolute);
    hls.attachMedia(video);
    hls.on(Hls.Events.MANIFEST_PARSED, () => safePlay(video));
    hls.on(Hls.Events.ERROR, (_event, data) => {
      if (data.fatal) {
        setError(`HLS error: ${data.type} - ${data.details}`);
      }
    });
    instanceRef.current = hls as unknown as PlayerLike;
  }, []);

  /** Restart transcoded-VOD playback from an absolute position. */
  const vodSeek = useCallback((targetSeconds: number) => {
    const video = videoRef.current;
    const base = transcodeBaseRef.current;
    const dur = durationRef.current;
    if (!video || !base || dur <= 0) return;
    const clamped = Math.max(0, Math.min(dur, targetSeconds));
    seekOffsetRef.current = clamped;
    setLoading(true);

    let seekUrl = `${base}&start=${clamped.toFixed(1)}`;
    if (audioTrackIndex >= 0) seekUrl += `&audio_track=${audioTrackIndex}`;

    const instance = instanceRef.current;
    if (instance) {
      try {
        if (instance.destroy) instance.destroy();
        else if (instance.detachMedia) instance.detachMedia();
      } catch {
        // Best-effort cleanup.
      }
      instanceRef.current = null;
    }
    video.src = seekUrl;
    safePlay(video);
    setSeekPos(clamped);
  }, [audioTrackIndex]);

  const switchAudioTrack = useCallback(
    (trackIndex: number) => {
      const video = videoRef.current;
      if (!video || Number.isNaN(trackIndex) || trackIndex === audioTrackIndex) return;
      setAudioTrackIndex(trackIndex);
      setLoading(true);

      let url = `${transcodeBaseRef.current}&audio_track=${trackIndex}`;
      if (isTranscodedVodRef.current) {
        const currentPos = seekOffsetRef.current + (video.currentTime || 0);
        if (currentPos > 2) {
          url += `&start=${currentPos.toFixed(1)}`;
          seekOffsetRef.current = currentPos;
        }
      }

      const instance = instanceRef.current;
      if (instance) {
        try {
          if (instance.destroy) instance.destroy();
          else if (instance.detachMedia) instance.detachMedia();
        } catch {
          // Best-effort cleanup.
        }
        instanceRef.current = null;
      }

      if (isTranscodedVodRef.current) {
        video.src = url;
        safePlay(video);
      } else {
        initTranscodedLive(video, url);
      }
    },
    [initTranscodedLive, audioTrackIndex],
  );

  // Initialisation — runs once per mount (the page mounts this conditionally).
  useEffect(() => {
    let cancelled = false;
    const fmt = (target.ext || (target.contentType === "live" ? "ts" : "mp4")).toLowerCase();

    const run = async () => {
      try {
        const info = await apiGet<PlayerInfo>(
          `/api/player/info/${target.contentType}/${sourceIndex}/${target.itemId}?ext=${encodeURIComponent(fmt)}`,
        );
        if (cancelled) return;

        const strategy = detectPlayerStrategy(target.contentType, info.format);
        const directUrl = `/api/player/stream/${target.contentType}/${sourceIndex}/${target.itemId}?ext=${encodeURIComponent(fmt)}`;
        streamUrlRef.current = directUrl;

        isTranscodedVodRef.current = false;
        transcodeBaseRef.current = "";
        seekOffsetRef.current = 0;
        setAudioTrackIndex(-1);
        durationRef.current = info.duration || 0;
        setDuration(durationRef.current);
        setSeekPos(0);
        setAudioTracks(info.audio_tracks ?? []);

        let streamUrl: string;
        if (strategy === "transcode") {
          let transcodeUrl = `/api/player/transcode/${target.contentType}/${sourceIndex}/${target.itemId}?ext=${encodeURIComponent(fmt)}`;
          if (target.contentType !== "live") {
            const vc = (info.video_codec || "").toLowerCase();
            const browserNativeVideo = ["h264", "vp8", "vp9", "av1"].includes(vc);
            if (browserNativeVideo) transcodeUrl += "&audio_only=true";
            isTranscodedVodRef.current = true;
          }
          transcodeBaseRef.current = transcodeUrl;
          streamUrl = transcodeUrl;
        } else {
          streamUrl = directUrl;
        }

        destroyInstance();

        const video = videoRef.current;
        if (!video) return;
        // Restore the saved volume before starting playback.
        video.volume = Number.parseFloat(localStorage.getItem("playerVolume") ?? "1") || 1;

        if (strategy === "transcode" && target.contentType === "live") {
          initTranscodedLive(video, streamUrl);
        } else if (strategy === "transcode") {
          video.src = streamUrl;
          safePlay(video);
          if (durationRef.current > 0) setShowSeekBar(true);
        } else if (strategy === "hls") {
          initHls(video, streamUrl);
        } else {
          video.src = streamUrl;
          safePlay(video);
        }
      } catch (err) {
        if (cancelled) return;
        setLoading(false);
        setError(`Failed to start playback: ${err instanceof Error ? err.message : "Unknown error"}`);
      }
    };

    void run();
    return () => {
      cancelled = true;
      destroyInstance();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Persist volume + track position updates.
  const handleVolumeChange = useCallback(() => {
    const video = videoRef.current;
    if (video) localStorage.setItem("playerVolume", String(video.volume));
  }, []);

  // Seek-bar position ticker (transcoded VOD only — native controls can't seek).
  useEffect(() => {
    if (!showSeekBar) return;
    const interval = setInterval(() => {
      const video = videoRef.current;
      if (video) setSeekPos(seekOffsetRef.current + (video.currentTime || 0));
    }, 500);
    return () => clearInterval(interval);
  }, [showSeekBar]);

  const copyStreamUrl = useCallback(() => {
    const url = window.location.origin + streamUrlRef.current;
    navigator.clipboard
      .writeText(url)
      .then(() => toast.success("Stream URL copied to clipboard"))
      .catch(() => {
        // Fallback
        window.prompt("Copy this URL:", url);
      });
  }, []);

  const openInVlc = useCallback(() => {
    window.open(`vlc://${window.location.origin + streamUrlRef.current}`, "_blank");
  }, []);

  const toggleFullscreen = useCallback(() => {
    if (document.fullscreenElement) {
      void document.exitFullscreen();
    } else {
      void wrapRef.current?.requestFullscreen().catch(() => {});
    }
  }, []);

  // Keyboard shortcuts: Esc close, Space play/pause, F fullscreen, M mute, ←/→ seek.
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      const video = videoRef.current;
      if (!video) return;
      switch (event.key) {
        case "Escape":
          onClose();
          event.preventDefault();
          break;
        case " ":
          if (video.paused) void video.play().catch(() => {});
          else video.pause();
          event.preventDefault();
          break;
        case "f":
        case "F":
          toggleFullscreen();
          event.preventDefault();
          break;
        case "m":
        case "M":
          video.muted = !video.muted;
          event.preventDefault();
          break;
        case "ArrowLeft":
          if (isTranscodedVodRef.current && durationRef.current > 0) {
            vodSeek(Math.max(0, seekOffsetRef.current + video.currentTime - 15));
          } else if (video.duration && Number.isFinite(video.duration)) {
            video.currentTime = Math.max(0, video.currentTime - 10);
          }
          event.preventDefault();
          break;
        case "ArrowRight":
          if (isTranscodedVodRef.current && durationRef.current > 0) {
            vodSeek(Math.min(durationRef.current, seekOffsetRef.current + video.currentTime + 15));
          } else if (video.duration && Number.isFinite(video.duration)) {
            video.currentTime = Math.min(video.duration, video.currentTime + 10);
          }
          event.preventDefault();
          break;
        default:
          break;
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, [onClose, toggleFullscreen, vodSeek]);

  const handleSeekClick = (event: React.MouseEvent<HTMLDivElement>) => {
    const rect = event.currentTarget.getBoundingClientRect();
    const pct = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width));
    vodSeek(pct * durationRef.current);
  };

  const tracks = audioTracks ?? [];
  const audioTrackValue = audioTrackIndex >= 0 ? audioTrackIndex : 0;

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/85 p-2 sm:p-6">
      <div className="flex max-h-full w-full max-w-5xl flex-col overflow-hidden rounded-lg border bg-card shadow-2xl">
        <div className="flex items-center gap-2 border-b px-4 py-2.5">
          <span className="min-w-0 flex-1 truncate text-sm font-semibold">{target.name || "Stream"}</span>
          {sourceName && (
            <span className="shrink-0 rounded bg-primary/15 px-2 py-0.5 text-xs text-primary">{sourceName}</span>
          )}
          <Button
            type="button"
            variant="ghost"
            size="icon"
            title="Close (Esc)"
            aria-label="Close player"
            onClick={onClose}
          >
            <X className="size-4" aria-hidden />
          </Button>
        </div>

        <div
          ref={wrapRef}
          className="relative aspect-video w-full bg-black"
          onDoubleClick={toggleFullscreen}
        >
          {/* eslint-disable-next-line jsx-a11y/media-has-caption */}
          <video
            ref={videoRef}
            controls
            autoPlay
            playsInline
            className="size-full"
            onVolumeChange={handleVolumeChange}
            onPlaying={() => setLoading(false)}
            onWaiting={() => setLoading(true)}
            onError={() => {
              const video = videoRef.current;
              const err = video?.error;
              setLoading(false);
              setError(`Playback error: ${err ? err.message || `Code ${err.code}` : "Unknown error"}`);
            }}
          />
          {loading && !error && (
            <div className="absolute inset-0 flex flex-col items-center justify-center gap-2 bg-black/60 text-sm text-muted-foreground">
              <Loader2 className="size-6 animate-spin text-primary" aria-hidden />
              <span>Loading stream...</span>
            </div>
          )}
          {error && (
            <div className="absolute inset-0 flex flex-col items-center justify-center gap-3 bg-black/90 p-4 text-center">
              <h3 className="text-base font-semibold text-amber-400">⚠️ Playback Error</h3>
              <p className="max-w-md text-sm text-muted-foreground">{error}</p>
              <div className="flex gap-2">
                <Button type="button" variant="secondary" size="sm" onClick={copyStreamUrl}>
                  <Copy className="size-3.5" aria-hidden /> Copy Stream URL
                </Button>
                <Button type="button" variant="secondary" size="sm" onClick={openInVlc}>
                  ▶ Open in VLC
                </Button>
              </div>
            </div>
          )}
        </div>

        {tracks.length > 1 && (
          <div className="flex items-center gap-2 border-b px-4 py-2 text-sm">
            <Volume2 className="size-4 text-primary" aria-hidden />
            <label htmlFor="player-audio-track" className="text-muted-foreground">
              Audio:
            </label>
            <select
              id="player-audio-track"
              className="rounded border bg-background px-2 py-1 text-sm"
              value={audioTrackValue}
              onChange={(event) => switchAudioTrack(Number.parseInt(event.target.value, 10))}
            >
              {tracks.map((track) => {
                let label = `Track ${track.index + 1}`;
                if (track.language) label += ` — ${track.language.toUpperCase()}`;
                if (track.title) label += ` (${track.title})`;
                const ch = track.channels;
                if (ch === 2) label += " [Stereo]";
                else if (ch === 6) label += " [5.1]";
                else if (ch === 8) label += " [7.1]";
                else if (ch && ch > 0) label += ` [${ch}ch]`;
                label += ` · ${(track.codec || "").toUpperCase()}`;
                return (
                  <option key={track.index} value={track.index}>
                    {label}
                  </option>
                );
              })}
            </select>
          </div>
        )}

        {showSeekBar && (
          <div className="flex items-center gap-3 border-b px-4 py-2">
            <span className="shrink-0 font-mono text-xs text-muted-foreground">
              {formatTime(seekPos)} / {formatTime(duration)}
            </span>
            <div
              className="group h-2 flex-1 cursor-pointer rounded-full bg-muted"
              onClick={handleSeekClick}
              role="slider"
              aria-label="Seek"
              aria-valuemin={0}
              aria-valuemax={duration}
              aria-valuenow={Math.round(seekPos)}
              tabIndex={0}
            >
              <div
                className="h-2 rounded-full bg-primary"
                style={{ width: `${duration > 0 ? Math.min(100, (seekPos / duration) * 100) : 0}%` }}
              />
            </div>
          </div>
        )}

        <div className="flex items-center justify-end gap-2 px-4 py-2.5">
          <Button type="button" variant="secondary" size="sm" title="Copy direct stream URL" onClick={copyStreamUrl}>
            <Copy className="size-3.5" aria-hidden /> Copy URL
          </Button>
          <Button type="button" variant="secondary" size="sm" onClick={onClose}>
            Close
          </Button>
        </div>
      </div>
    </div>
  );
}