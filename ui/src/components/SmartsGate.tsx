import { useEffect, useRef } from "react";
import { EmptyState } from "@/components/EmptyState";
import { QueryErrorState } from "@/components/QueryView";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { useSmartsEnabled } from "@/hooks/useSmartsEnabled";
import { Outlet } from "@/lib/router";

function SmartsOff({ recheck }: { recheck: () => void }) {
  const { setBreadcrumbs } = useBreadcrumbs();
  useEffect(() => { setBreadcrumbs([{ label: "Smarts" }]); }, [setBreadcrumbs]);
  // The saved settings can be minutes old. Ask once more before a person is left with a no.
  const first = useRef(recheck);
  useEffect(() => { first.current(); }, []);
  return <EmptyState title="Smarts are off" message="An administrator can turn them on in Settings, under Experimental." />;
}

/** Someone with a saved address learns that the switch is off, not that their Smart is gone. */
export function SmartsGate() {
  const { enabled, loaded, error, retry } = useSmartsEnabled();
  if (error) return <QueryErrorState error={error} size="page" action="load your settings" onRetry={retry} />;
  if (!loaded) return null;
  return enabled ? <Outlet /> : <SmartsOff recheck={retry} />;
}
