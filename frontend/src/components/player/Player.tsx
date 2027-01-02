import { useCallback, useEffect, useRef, useState, type KeyboardEvent } from "react";
import { ChevronLeft, Link as LinkIcon, LoaderCircle, Maximize, Minimize, Pause, Play, Volume1, Volume2, VolumeX } from "lucide-react";
import { Dialog } from "radix-ui";
import { toast } from "sonner";

import { apiGet } from "@/api/client";
import { usePauseQueue } from "@/api/hooks/cart";
import { useSources } from "@/api/hooks/sources";
import type { ActiveSourceDownloads, PlayerInfo } from "@/api/types";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { t, tn } from "@/i18n";
import { copyText } from "@/lib/clipboard";
import { errorText, formatPercent } from "@/lib/format";
import type { PlayTarget } from "@/lib/titles";
import { cn } from "@/lib/utils";

import {
  attachHls,
  attachMpegTs,
  audioLabel,
  clock,
  pickStrategy,
  transcodeUrl,
  type StreamHandle,
  type Strategy,
} from "./engine";

const VOLUME_KEY = "playerVolume";
const HIDE_AFTER_MS = 3000;
const SEEK_STEP = 15;

type Phase = "checking" | "busy" | "loading" | "playing" | "failed";

/** Full-screen player. Mount it to open it. */
export function Player({ target, onClose }: { target: PlayTarget; onClose: () => void }) {
  const sources = useSources();
  const pauseQueue = usePauseQueue();
  const videoRef = useRef<HTMLVideoElement>(null);
  const frameRef = useRef<HTMLDivElement>(null);
  const handle = useRef<StreamHandle | null>(null);
  /** Bumped for each start, so an outdated async step can tell and stop. */
  const run = useRef(0);
  const strategy = useRef<Strategy>("native");
  /** Where the converted stream starts in the film. */
  const offset = useRef(0);

  const [phase, setPhase] = useState<Phase>("checking");
  const [problem, setProblem] = useState("");
  const [busyWith, setBusyWith] = useState(0);
  const [info, setInfo] = useState<PlayerInfo | null>(null);
  const [track, setTrack] = useState(-1);
  const [position, setPosition] = useState(0);
  const [length, setLength] = useState(0);
  const [scrub, setScrub] = useState<number | null>(null);
  const [paused, setPaused] = useState(false);
  const [muted, setMuted] = useState(false);
  const [volume, setVolume] = useState(1);
  const [autoMuted, setAutoMuted] = useState(false);
  const [fullScreen, setFullScreen] = useState(false);
  const [idle, setIdle] = useState(false);

  const list = sources.data?.sources;
  const source = list?.find((entry) => entry.id === target.sourceId);
  const number = source && source.enabled !== false ? source.number : -1;
  const path = `${target.type}/${number}/${encodeURIComponent(target.itemId)}`;
  const ext = target.ext.toLowerCase();
  const link = `${window.location.origin}/api/player/stream/${path}?ext=${encodeURIComponent(ext)}`;
  const live = target.type === "live";

  const stop = useCallback(() => {
    handle.current?.destroy();
    handle.current = null;
    const video = videoRef.current;
    if (video) {
      video.removeAttribute("src");
      video.load();
    }
  }, []);

  const fail = useCallback(
    (text: string) => {
      stop();
      setProblem(text);
      setPhase("failed");
    },
    [stop],
  );

  const play = useCallback(async () => {
    const video = videoRef.current;
    if (!video) return;
    try {
      await video.play();
    } catch (error) {
      // Browsers may refuse sound until the page is clicked: start without it.
      if (error instanceof Error && error.name === "NotAllowedError" && !video.muted) {
        video.muted = true;
        setAutoMuted(true);
        await video.play().catch(() => {});
      }
    }
  }, []);

  const attach = useCallback(
    async (next: Strategy, details: PlayerInfo | null, start = 0, audio = -1) => {
      const video = videoRef.current;
      if (!video) return;
      const mine = ++run.current;
      stop();
      strategy.current = next;
      offset.current = next === "transcode" ? start : 0;
      setPhase("loading");
      const onFail = () => {
        if (mine === run.current) {
          fail(t("The source answered with a format the browser doesn’t read, and conversion failed. A desktop player usually works."));
        }
      };
      if (next === "native") {
        video.src = link;
      } else if (next === "hls") {
        const attached = await attachHls(video, link, onFail);
        if (mine !== run.current) return attached.destroy();
        handle.current = attached;
      } else {
        let url = transcodeUrl(path, ext, target.type, details);
        if (audio >= 0) url += `&audio_track=${audio}`;
        if (start > 0) url += `&start=${start.toFixed(1)}`;
        if (live) {
          const attached = await attachMpegTs(video, url, onFail);
          if (mine !== run.current) return attached.destroy();
          handle.current = attached;
        } else {
          video.src = url;
        }
      }
      void play();
    },
    [ext, fail, link, live, path, play, stop, target.type],
  );

  const start = useCallback(async () => {
    const mine = ++run.current;
    setProblem("");
    setPhase("loading");
    try {
      const details = await apiGet<PlayerInfo>(`/api/player/info/${path}?ext=${encodeURIComponent(ext)}`);
      if (mine !== run.current) return;
      setInfo(details);
      setLength(details.duration ?? 0);
      setTrack(-1);
      setPosition(0);
      await attach(pickStrategy(target.type, details.format), details);
    } catch (error) {
      if (mine === run.current) fail(errorText(error, t("The server did not answer.")));
    }
  }, [attach, ext, fail, path, target.type]);

  // Open: is there a free connection on this account?
  const ready = list !== undefined;
  const limit = source?.max_connections || 1;
  useEffect(() => {
    if (!ready) return;
    let closed = false;
    const open = async () => {
      if (number < 0) {
        fail(t("This source is switched off. Turn it on in Overview to play its titles."));
        return;
      }
      const active = await apiGet<ActiveSourceDownloads>("/api/cart/active-source-downloads").catch(
        (): ActiveSourceDownloads => ({}),
      );
      if (closed) return;
      const used = active[target.sourceId] ?? 0;
      if (used >= limit) {
        setBusyWith(used);
        setPhase("busy");
      } else {
        void start();
      }
    };
    void open();
    return () => {
      closed = true;
      run.current += 1;
      stop();
    };
    // Runs once per target, when the source list is known.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [ready]);

  useEffect(() => {
    const video = videoRef.current;
    const saved = Number.parseFloat(localStorage.getItem(VOLUME_KEY) ?? "");
    if (video && saved >= 0 && saved <= 1) video.volume = saved;
    const onChange = () => setFullScreen(document.fullscreenElement !== null);
    document.addEventListener("fullscreenchange", onChange);
    return () => document.removeEventListener("fullscreenchange", onChange);
  }, []);

  // Controls fade while the film plays and nothing moves.
  const idleTimer = useRef<number | undefined>(undefined);
  const wake = useCallback(() => {
    setIdle(false);
    window.clearTimeout(idleTimer.current);
    idleTimer.current = window.setTimeout(() => setIdle(true), HIDE_AFTER_MS);
  }, []);
  useEffect(() => () => window.clearTimeout(idleTimer.current), []);

  const seek = useCallback(
    (to: number) => {
      const video = videoRef.current;
      if (!video || length <= 0) return;
      const goal = Math.max(0, Math.min(length - 1, to));
      setPosition(goal);
      if (strategy.current === "transcode") void attach("transcode", info, goal, track);
      else video.currentTime = goal;
    },
    [attach, info, length, track],
  );

  // A drag sends many values; only seek once it settles.
  useEffect(() => {
    if (scrub === null) return;
    const timer = window.setTimeout(() => {
      seek(scrub);
      setScrub(null);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [scrub, seek]);

  const togglePlay = () => {
    const video = videoRef.current;
    if (!video) return;
    if (video.paused) void play();
    else video.pause();
  };
  const toggleMute = () => {
    const video = videoRef.current;
    if (!video) return;
    if (video.volume === 0) changeVolume(0.5);
    else video.muted = !video.muted;
    setAutoMuted(false);
  };
  /** Asking for some volume also turns the sound back on. */
  const changeVolume = (to: number) => {
    const video = videoRef.current;
    // Lower than muted: keep the volume to come back to.
    if (!video || (video.muted && to <= 0)) return;
    video.volume = Math.round(Math.max(0, Math.min(1, to)) * 100) / 100;
    if (video.volume > 0) {
      video.muted = false;
      setAutoMuted(false);
    }
  };
  const toggleFullScreen = () => {
    if (document.fullscreenElement) void document.exitFullscreen();
    else void frameRef.current?.requestFullscreen().catch(() => {});
  };
  const copyLink = async () => {
    if (await copyText(link)) toast.success(t("Link copied"));
    else toast.error(t("Your browser blocked the copy."));
  };

  const now = scrub ?? position;
  const heard = muted ? 0 : volume;
  const VolumeIcon = heard === 0 ? VolumeX : heard < 0.5 ? Volume1 : Volume2;
  const usable = phase === "loading" || phase === "playing";

  const onKeyDown = (event: KeyboardEvent) => {
    if (!usable || event.ctrlKey || event.metaKey || event.altKey) return;
    wake();
    const onControl = (event.target as HTMLElement).closest("button, select, input, a");
    const key = event.key.toLowerCase();
    if (key === "f") toggleFullScreen();
    else if (key === "m") toggleMute();
    else if (onControl) return;
    else if (key === " ") togglePlay();
    else if (key === "arrowleft") seek(now - SEEK_STEP);
    else if (key === "arrowright") seek(now + SEEK_STEP);
    else if (key === "arrowup") changeVolume(heard + 0.1);
    else if (key === "arrowdown") changeVolume(heard - 0.1);
    else return;
    event.preventDefault();
  };

  const tracks = info?.audio_tracks ?? [];
  const hidden = idle && phase === "playing" && !paused;
  const bar = cn(
    "absolute inset-x-0 z-10 bg-[rgba(6,6,9,0.82)] transition-opacity duration-300 focus-within:opacity-100",
    hidden && "opacity-0",
  );
  const sourceName = source?.name ?? target.sourceName;

  return (
    <Dialog.Root open onOpenChange={(open) => !open && onClose()}>
      <Dialog.Portal>
        <Dialog.Content
          ref={frameRef}
          aria-describedby={undefined}
          onKeyDown={onKeyDown}
          onPointerMove={wake}
          onPointerDown={wake}
          onOpenAutoFocus={(event) => {
            // Focus the frame, so the space bar plays and pauses.
            event.preventDefault();
            frameRef.current?.focus();
          }}
          className={cn("dark fixed inset-0 z-50 bg-[#08080a] text-foreground outline-none", hidden && "cursor-none")}
        >
          <video
            ref={videoRef}
            playsInline
            className={cn("size-full bg-black", !usable && "invisible")}
            onClick={togglePlay}
            onDoubleClick={toggleFullScreen}
            onPlaying={() => {
              setPhase("playing");
              setPaused(false);
              wake();
            }}
            onPlay={() => setPaused(false)}
            onPause={() => setPaused(true)}
            onWaiting={() => setPhase((current) => (current === "playing" ? "loading" : current))}
            onVolumeChange={(event) => {
              setMuted(event.currentTarget.muted);
              setVolume(event.currentTarget.volume);
              localStorage.setItem(VOLUME_KEY, String(event.currentTarget.volume));
            }}
            onDurationChange={(event) => {
              const { duration } = event.currentTarget;
              if (strategy.current !== "transcode" && Number.isFinite(duration)) setLength(duration);
            }}
            onTimeUpdate={(event) => setPosition(offset.current + event.currentTarget.currentTime)}
            onError={(event) => {
              if (!event.currentTarget.getAttribute("src") || handle.current) return;
              // The file may hold sound or video the browser can't read: convert it once.
              if (strategy.current === "native") void attach("transcode", info, position);
              else fail(t("The source answered with a format the browser doesn’t read, and conversion failed. A desktop player usually works."));
            }}
          />

          <div className={cn(bar, "top-0 flex min-h-20 items-center gap-3 px-3 py-3 md:px-6")}>
            <Dialog.Close asChild>
              <Button variant="ghost" size="icon" aria-label={t("Close the player")} className="text-foreground">
                <ChevronLeft aria-hidden />
              </Button>
            </Dialog.Close>
            <div className="min-w-0 flex-1">
              <Dialog.Title className="truncate text-lg leading-tight font-semibold">{target.name}</Dialog.Title>
              <p className="truncate text-sm text-soft">{t("From {source}", { source: sourceName })}</p>
            </div>
            {number >= 0 && (
              <Button variant="outline" onClick={() => void copyLink()}>
                <LinkIcon aria-hidden />
                {t("Copy link")}
              </Button>
            )}
          </div>

          {(phase === "checking" || phase === "loading") && (
            <p role="status" className="pointer-events-none absolute inset-0 grid place-items-center">
              <span className="flex items-center gap-3 rounded-lg bg-[rgba(6,6,9,0.82)] px-4 py-3">
                <LoaderCircle className="size-5 animate-spin" aria-hidden />
                {phase === "checking" ? t("Opening") : t("Loading the video")}
              </span>
            </p>
          )}

          {phase === "busy" && (
            <div role="alert" className="absolute inset-0 grid place-items-center p-5">
              <div className="w-full max-w-[500px] rounded-2xl bg-card p-6 md:p-7.5">
                <h2 className="text-2xl leading-tight font-semibold">{t("{source} has no free connection", { source: sourceName })}</h2>
                <p className="mt-2.5 text-soft">
                  {tn(limit, "Your account allows {n} connection.", "Your account allows {n} connections.")}{" "}
                  {tn(busyWith, "{n} download is in progress.", "{n} downloads are in progress.")}{" "}
                  {t("If you play now, the download may fail.")}
                </p>
                <div className="mt-6 flex flex-wrap gap-2.5">
                  <Button
                    disabled={pauseQueue.isPending}
                    onClick={() =>
                      pauseQueue.mutate(undefined, {
                        onSuccess: () => void start(),
                        onError: (error) => toast.error(errorText(error, t("The downloads could not be paused."))),
                      })
                    }
                  >
                    {t("Pause downloads and play")}
                  </Button>
                  <Button variant="outline" onClick={() => void start()}>
                    {t("Play anyway")}
                  </Button>
                  <Button variant="outline" onClick={onClose}>
                    {t("Cancel")}
                  </Button>
                </div>
              </div>
            </div>
          )}

          {phase === "failed" && (
            <div role="alert" className="absolute inset-0 grid place-items-center p-5">
              <div className="w-full max-w-[500px]">
                <h2 className="text-2xl leading-tight font-semibold">{t("This video can’t play in your browser")}</h2>
                <p className="mt-2.5 text-soft">{problem}</p>
                {number >= 0 && (
                  <div className="mt-6 flex flex-wrap gap-2.5">
                    <Button asChild>
                      <a href={`vlc://${link}`}>{t("Open in VLC")}</a>
                    </Button>
                    <Button variant="outline" onClick={() => void copyLink()}>
                      {t("Copy link")}
                    </Button>
                    <Button variant="outline" onClick={() => void start()}>
                      {t("Try again")}
                    </Button>
                  </div>
                )}
              </div>
            </div>
          )}

          {usable && (
            <div className={cn(bar, "bottom-0 px-4 pt-4 pb-5 md:px-6")}>
              {!live && length > 0 && (
                <input
                  type="range"
                  aria-label={t("Position")}
                  aria-valuetext={t("{done} of {total}", { done: clock(now), total: clock(length) })}
                  min={0}
                  max={Math.floor(length)}
                  step={1}
                  value={Math.min(now, length)}
                  onChange={(event) => setScrub(Number(event.target.value))}
                  className="mb-3 block h-6 w-full cursor-pointer accent-vod"
                />
              )}
              <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
                <Button size="icon" aria-label={paused ? t("Play") : t("Pause")} onClick={togglePlay}>
                  {paused ? <Play aria-hidden /> : <Pause aria-hidden />}
                </Button>
                <span className="tabular-nums">
                  {live
                    ? t("Live")
                    : length > 0
                      ? t("{done} of {total}", { done: clock(now), total: clock(length) })
                      : clock(now)}
                </span>
                <span className="ml-auto flex min-w-0 items-center gap-1">
                  {tracks.length > 1 && (
                    <label className="mr-1.5 flex min-w-0 items-center gap-2.5 text-soft">
                      <span className="max-md:sr-only">{t("Audio")}</span>
                      <NativeSelect
                        value={Math.max(0, track)}
                        onChange={(event) => {
                          const next = Number(event.target.value);
                          setTrack(next);
                          void attach("transcode", info, live ? 0 : position, next);
                        }}
                      >
                        {tracks.map((entry) => (
                          <option key={entry.index} value={entry.index}>
                            {audioLabel(entry)}
                          </option>
                        ))}
                      </NativeSelect>
                    </label>
                  )}
                  {autoMuted ? (
                    <Button variant="outline" onClick={toggleMute}>
                      <VolumeX aria-hidden />
                      {t("Turn sound on")}
                    </Button>
                  ) : (
                    <Button
                      variant="ghost"
                      size="icon"
                      className="text-foreground"
                      aria-label={heard === 0 ? t("Turn sound on") : t("Mute")}
                      onClick={toggleMute}
                    >
                      <VolumeIcon aria-hidden />
                    </Button>
                  )}
                  {/* Phones and tablets have their own volume keys, and iOS ignores this setting. */}
                  <input
                    type="range"
                    aria-label={t("Volume")}
                    aria-valuetext={formatPercent(Math.round(heard * 100))}
                    min={0}
                    max={100}
                    step={1}
                    value={Math.round(heard * 100)}
                    onChange={(event) => changeVolume(Number(event.target.value) / 100)}
                    // Hand the keys back to the film, and let the controls fade again.
                    onPointerUp={() => frameRef.current?.focus()}
                    className="mr-2 h-6 w-28 cursor-pointer accent-vod pointer-coarse:hidden"
                  />
                  <Button
                    variant="ghost"
                    size="icon"
                    className="text-foreground"
                    aria-label={fullScreen ? t("Leave full screen") : t("Full screen")}
                    onClick={toggleFullScreen}
                  >
                    {fullScreen ? <Minimize aria-hidden /> : <Maximize aria-hidden />}
                  </Button>
                </span>
              </div>
            </div>
          )}
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
