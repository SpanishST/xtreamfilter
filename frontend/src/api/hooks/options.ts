import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend } from "../client";
import type {
  DownloadDestinations,
  DownloadPathResponse,
  DownloadSchedule,
  FolderListing,
  NotificationSettings,
  PathTestResult,
  PlayerProfiles,
  SchedulePatch,
  ThrottleSettings,
} from "../types";

/** Download-path options used by the cart settings bar. */

export function useDownloadPath() {
  return useQuery({
    queryKey: ["options", "download-path"],
    queryFn: () => apiGet<DownloadPathResponse>("/api/options/download_path"),
    staleTime: 30_000,
    retry: 1,
  });
}

export function useSaveDownloadPath() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (path: string) =>
      apiSend<{ status: string; download_path: string }>(
        "POST",
        "/api/options/download_path",
        { download_path: path },
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options", "download-path"] });
    },
  });
}

export function useDownloadTempPath() {
  return useQuery({
    queryKey: ["options", "download-temp-path"],
    queryFn: () => apiGet<{ download_temp_path: string }>("/api/options/download_temp_path"),
    staleTime: 30_000,
    retry: 1,
  });
}

export function useSaveDownloadTempPath() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (path: string) =>
      apiSend<{ status: string; download_temp_path: string }>(
        "POST",
        "/api/options/download_temp_path",
        { download_temp_path: path },
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options", "download-temp-path"] });
    },
  });
}

export function useDownloadDestinations() {
  return useQuery({
    queryKey: ["options", "download-destinations"],
    queryFn: () => apiGet<DownloadDestinations>("/api/options/download_destinations"),
    staleTime: 30_000,
    retry: 1,
  });
}

export function useSaveDownloadDestinations() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: { movie_destination?: string; series_destination?: string }) =>
      apiSend<DownloadDestinations & { status: string }>(
        "POST",
        "/api/options/download_destinations",
        payload,
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options", "download-destinations"] });
    },
  });
}

export function useDownloadFolders(path: string | null) {
  return useQuery({
    queryKey: ["options", "download-folders", path],
    queryFn: () =>
      apiGet<FolderListing>(`/api/options/download_folders?path=${encodeURIComponent(path ?? "")}`),
    enabled: path !== null,
    retry: 1,
  });
}

export function useCreateDownloadFolder() {
  return useMutation({
    mutationFn: (path: string) =>
      apiSend<{ status: string; path: string }>("POST", "/api/options/download_folders", {
        path,
      }),
  });
}

export function useTestPath() {
  return useMutation({
    mutationFn: (path: string) => apiSend<PathTestResult>("POST", "/api/options/test_path", { path }),
  });
}

export function usePlayerProfiles() {
  return useQuery({
    queryKey: ["options", "player-profiles"],
    queryFn: () => apiGet<PlayerProfiles>("/api/options/player_profiles"),
    staleTime: 5 * 60_000,
    retry: 1,
  });
}

export function useDownloadThrottle() {
  return useQuery({
    queryKey: ["options", "download-throttle"],
    queryFn: () => apiGet<ThrottleSettings>("/api/options/download_throttle"),
    staleTime: 30_000,
    retry: 1,
  });
}

export function useSaveDownloadThrottle() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: Partial<ThrottleSettings>) =>
      apiSend<ThrottleSettings & { status: string }>(
        "POST",
        "/api/options/download_throttle",
        payload,
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options", "download-throttle"] });
    },
  });
}

export function useNotificationSettings() {
  return useQuery({
    queryKey: ["options", "download-notifications"],
    queryFn: () => apiGet<NotificationSettings>("/api/options/download_notifications"),
    staleTime: 30_000,
    retry: 1,
  });
}

export function useSaveNotificationSettings() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: Partial<Omit<NotificationSettings, "telegram_configured">>) =>
      apiSend<NotificationSettings & { status: string }>(
        "POST",
        "/api/options/download_notifications",
        payload,
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options", "download-notifications"] });
    },
  });
}

export function useDownloadSchedule() {
  return useQuery({
    queryKey: ["options", "download-schedule"],
    queryFn: () => apiGet<DownloadSchedule>("/api/options/download_schedule"),
    staleTime: 30_000,
    retry: 1,
  });
}

export function useSaveDownloadSchedule() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: SchedulePatch) =>
      apiSend<{ status: string; schedule: DownloadSchedule }>(
        "POST",
        "/api/options/download_schedule",
        payload,
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options", "download-schedule"] });
      void queryClient.invalidateQueries({ queryKey: ["cart-status"] });
    },
  });
}