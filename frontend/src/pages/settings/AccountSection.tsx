import { toast } from "sonner";

import { useAuth, useSignOut } from "@/api/hooks/auth";
import { Row, SettingsSection } from "@/components/common/Section";
import { Button } from "@/components/ui/button";
import { errorText } from "@/lib/format";

export function AccountSection() {
  const { data } = useAuth();
  const signOut = useSignOut();
  return (
    <SettingsSection title="Account" sub="Protects these pages. Players do not use it.">
      <Row title={data?.email} sub="Signed in on this browser">
        <Button
          variant="outline"
          disabled={signOut.isPending}
          onClick={() =>
            signOut.mutate(undefined, {
              onError: (error) => toast.error(errorText(error, "You could not be signed out.")),
            })
          }
        >
          Sign out
        </Button>
      </Row>
    </SettingsSection>
  );
}
