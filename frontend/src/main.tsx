import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";

import { ApiError, whenSignedOut } from "@/api/client";
import { Toaster } from "@/components/ui/sonner";
import { AccountGate } from "@/pages/account/AccountGate";
import "./index.css";
import App from "./App.tsx";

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

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <BrowserRouter>
        <AccountGate>
          <App />
        </AccountGate>
        <Toaster
          position="bottom-center"
          closeButton
          // Above the buttons of a panel and the navigation bar.
          mobileOffset={{ bottom: "calc(92px + env(safe-area-inset-bottom))" }}
        />
      </BrowserRouter>
    </QueryClientProvider>
  </StrictMode>,
);