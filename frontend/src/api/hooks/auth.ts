import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend } from "../client";
import type { AuthState, Credentials } from "../types";

const AUTH = ["auth"];

/** Whether the account exists, and who is signed in. Asked again when the server refuses a request. */
export function useAuth() {
  return useQuery({
    queryKey: AUTH,
    queryFn: () => apiGet<AuthState>("/api/auth"),
    staleTime: Infinity,
  });
}

/** Signs in, or creates the account first. */
export function useSignIn(create: boolean) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (credentials: Credentials) =>
      apiSend<AuthState>("POST", create ? "/api/auth/setup" : "/api/auth/login", credentials),
    onSuccess: (state) => {
      // What was read before the last sign-out may be old.
      queryClient.removeQueries({ predicate: (query) => query.queryKey[0] !== AUTH[0] });
      queryClient.setQueryData(AUTH, state);
    },
    // Someone else created the account in the meantime: the page must ask to sign in.
    onError: () => void queryClient.invalidateQueries({ queryKey: AUTH }),
  });
}

export function useSignOut() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () => apiSend("POST", "/api/auth/logout"),
    onSuccess: () => queryClient.setQueryData<AuthState>(AUTH, { account: true, email: null }),
  });
}
