import { lazy, Suspense, type ComponentType } from "react";
import { Navigate, Route, Routes } from "react-router-dom";

import { Loading } from "@/components/common/states";
import { AppShell } from "@/components/layout/AppShell";

/** Route component in its own chunk. */
function page(load: () => Promise<{ default: ComponentType }>) {
  const Page = lazy(load);
  return (
    <Suspense fallback={<Loading />}>
      <Page />
    </Suspense>
  );
}

// Keep in sync with the explicit routes in `app/routes/ui.py`.
const ROUTES = [
  { path: "browse", element: page(() => import("@/pages/browse/BrowsePage")) },
  { path: "cart", element: page(() => import("@/pages/cart/CartPage")) },
  { path: "monitor", element: page(() => import("@/pages/monitor/MonitorPage")) },
  { path: "downloads", element: page(() => import("@/pages/downloads/DownloadsPage")) },
  { path: "filters", element: page(() => import("@/pages/filters/FiltersPage")) },
  { path: "settings", element: page(() => import("@/pages/settings/SettingsPage")) },
  { path: "settings/downloads", element: page(() => import("@/pages/settings/DownloadSettingsPage")) },
  { path: "settings/integrations", element: page(() => import("@/pages/settings/IntegrationsPage")) },
  { path: "logs", element: page(() => import("@/pages/logs/LogsPage")) },
  { path: "more", element: page(() => import("@/pages/more/MorePage")) },
];
const OVERVIEW = page(() => import("@/pages/overview/OverviewPage"));

export default function App() {
  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route index element={OVERVIEW} />
        {ROUTES.map((route) => (
          <Route key={route.path} path={route.path} element={route.element} />
        ))}
        <Route path="history" element={<Navigate to="/downloads" replace />} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Route>
    </Routes>
  );
}
