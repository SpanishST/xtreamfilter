import { lazy, Suspense, type ReactNode } from "react";
import { Navigate, Route, Routes } from "react-router-dom";

import { AppShell } from "@/components/layout/AppShell";
import { PageLoader } from "@/components/common/PageLoader";

const SettingsPage = lazy(() => import("@/pages/settings/SettingsPage"));
const BrowsePage = lazy(() => import("@/pages/browse/BrowsePage"));
const CartPage = lazy(() => import("@/pages/cart/CartPage"));
const MonitorPage = lazy(() => import("@/pages/monitor/MonitorPage"));
const HistoryPage = lazy(() => import("@/pages/history/HistoryPage"));
const LogsPage = lazy(() => import("@/pages/logs/LogsPage"));

function withSuspense(node: ReactNode) {
  return <Suspense fallback={<PageLoader />}>{node}</Suspense>;
}

export default function App() {
  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route index element={withSuspense(<SettingsPage />)} />
        <Route path="browse" element={withSuspense(<BrowsePage />)} />
        <Route path="cart" element={withSuspense(<CartPage />)} />
        <Route path="monitor" element={withSuspense(<MonitorPage />)} />
        <Route path="history" element={withSuspense(<HistoryPage />)} />
        <Route path="logs" element={withSuspense(<LogsPage />)} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Route>
    </Routes>
  );
}