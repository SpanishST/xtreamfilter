import { useQuery } from "@tanstack/react-query";

import { apiGet } from "../client";
import type { AppVersion, CartStatus } from "../types";

export function useVersion() {
  return useQuery({
    queryKey: ["version"],
    queryFn: () => apiGet<AppVersion>("/api/version"),
    staleTime: 60_000,
    retry: 1,
  });
}

export function useCartStatus(refetchMs?: number) {
  return useQuery({
    queryKey: ["cart-status"],
    queryFn: () => apiGet<CartStatus>("/api/cart/status"),
    refetchInterval: refetchMs ?? 10_000,
  });
}