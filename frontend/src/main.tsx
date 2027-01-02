import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";

import { ApiError, whenSignedOut } from "@/api/client";
import { startLanguage } from "@/i18n";
import "./index.css";
import { Root } from "./Root.tsx";

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // A 4xx answer stays the same on a second try.
      retry: (failures, error) => failures < 1 && !(error instanceof ApiError && error.status < 500),
      refetchOnWindowFocus: false,
      staleTime: 5_000,
    },
  },
});

whenSignedOut(() => void queryClient.invalidateQueries({ queryKey: ["auth"] }));

await startLanguage();

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <BrowserRouter>
        <Root />
      </BrowserRouter>
    </QueryClientProvider>
  </StrictMode>,
);