import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend } from "../client";
import type { CartResponse } from "../types";

/** The cart list refreshes every 2s while the page is open, like the legacy UI. */
const CART_POLL_MS = 2_000;

function useCartInvalidation() {
  const queryClient = useQueryClient();
  return () => {
    void queryClient.invalidateQueries({ queryKey: ["cart"] });
    void queryClient.invalidateQueries({ queryKey: ["cart-status"] });
  };
}

export function useCart() {
  return useQuery({
    queryKey: ["cart"],
    queryFn: () => apiGet<CartResponse>("/api/cart"),
    refetchInterval: CART_POLL_MS,
  });
}

export function useRemoveCartItem() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: (id: string) => apiSend<{ status: string }>("DELETE", `/api/cart/${id}`),
    onSuccess: invalidate,
  });
}

export function useRetryCartItem() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: (id: string) =>
      apiSend<{ status: string; message?: string }>("POST", `/api/cart/${id}/retry`),
    onSuccess: invalidate,
  });
}

/** Files already downloaded are only moved. The server decides, as for scripts. */
export function useRetryAll() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: () =>
      apiSend<{ status: string; queued: number; moved: number; failed: number }>("POST", "/api/cart/retry-all"),
    onSettled: invalidate,
  });
}

export function useMoveCartItem() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: (id: string) =>
      apiSend<{ status: string; message?: string }>("POST", `/api/cart/${id}/move`),
    onSuccess: invalidate,
  });
}

export function useUpdateItemDestination() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: ({ id, destination }: { id: string; destination: string }) =>
      apiSend<{ status: string }>("PATCH", `/api/cart/${encodeURIComponent(id)}/destination`, {
        destination,
      }),
    onSuccess: invalidate,
  });
}

export function useReorderCart() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: (itemIds: string[]) =>
      apiSend<{ status: string; item_ids: string[] }>("POST", "/api/cart/reorder", {
        item_ids: itemIds,
      }),
    onSuccess: invalidate,
  });
}

export function useClearCart() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: (mode: "completed" | "all") =>
      apiSend<{ status: string; remaining: number }>("POST", "/api/cart/clear", { mode }),
    onSuccess: invalidate,
  });
}

export function useStartDownloads() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: () => apiSend<{ status: string; message: string }>("POST", "/api/cart/start"),
    onSuccess: invalidate,
  });
}

export function useCancelDownload() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: () => apiSend<{ status: string; message?: string }>("POST", "/api/cart/cancel"),
    onSuccess: invalidate,
  });
}

export function usePauseQueue() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: () => apiSend<{ status: string; message?: string }>("POST", "/api/cart/pause"),
    onSuccess: invalidate,
  });
}

export function useResumeQueue() {
  const invalidate = useCartInvalidation();
  return useMutation({
    mutationFn: () => apiSend<{ status: string; message?: string }>("POST", "/api/cart/resume"),
    onSuccess: invalidate,
  });
}