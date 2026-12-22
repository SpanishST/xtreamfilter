import { useMemo } from "react";

import { useCart } from "@/api/hooks/cart";
import { useCartStatus } from "@/api/hooks/system";
import { useDownloadDestinations } from "@/api/hooks/options";
import { useSources } from "@/api/hooks/sources";
import { EmptyState } from "@/components/common/EmptyState";
import { CartSettings } from "@/components/cart/CartSettings";
import { CartSummary } from "@/components/cart/CartSummary";
import { CartTable } from "@/components/cart/CartTable";
import { CurrentDownload } from "@/components/cart/CurrentDownload";
import { Link } from "react-router-dom";
import { ShoppingCart } from "lucide-react";

export default function CartPage() {
  const cart = useCart();
  // Match the legacy 2s polling cadence on this page.
  const status = useCartStatus(2_000);
  const sources = useSources();
  const destinations = useDownloadDestinations();

  const sourceNames = useMemo(() => {
    const map: Record<string, string> = {};
    for (const source of sources.data?.sources ?? []) {
      map[source.id] = source.name;
    }
    return map;
  }, [sources.data]);

  const items = cart.data?.items ?? [];

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-2xl font-bold tracking-tight">Download Cart</h1>
        <p className="text-sm text-muted-foreground">
          Queue, reorder and download films and series episodes.
        </p>
      </div>

      <CartSettings status={status.data} />

      <CartSummary status={status.data} />

      <CurrentDownload status={status.data} />

      {cart.isLoading ? (
        <div className="space-y-2" role="status" aria-label="Loading cart">
          {Array.from({ length: 3 }).map((_, index) => (
            <div key={index} className="h-16 w-full animate-pulse rounded-lg bg-muted/40" />
          ))}
        </div>
      ) : cart.isError ? (
        <div className="rounded-lg border border-destructive/30 bg-destructive/10 p-6 text-center">
          <p className="text-sm text-destructive">Failed to load the cart.</p>
          <button
            type="button"
            onClick={() => void cart.refetch()}
            className="mt-3 text-sm text-primary hover:underline"
          >
            Retry
          </button>
        </div>
      ) : items.length === 0 ? (
        <EmptyState
          icon={ShoppingCart}
          title="Your cart is empty"
          description={
            <>
              Go to the{" "}
              <Link to="/browse" className="text-primary hover:underline">
                Browse page
              </Link>{" "}
              to add films and series to your download cart.
            </>
          }
        />
      ) : (
        <CartTable
          items={items}
          sourceNames={sourceNames}
          destinationDefaults={{
            movie: destinations.data?.movie ?? "Films",
            series: destinations.data?.series ?? "Series",
          }}
        />
      )}
    </div>
  );
}