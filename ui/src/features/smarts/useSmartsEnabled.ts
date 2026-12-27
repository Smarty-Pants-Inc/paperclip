import { useQuery } from "@tanstack/react-query";
import { experimentalSettingsQueryOptions } from "@/api/companies-query";

/** The switch "Smarts" (Settings, Experimental). Off, unknown or not loaded yet: nothing of it shows. */
export function useSmartsEnabled(): boolean {
  const { data } = useQuery(experimentalSettingsQueryOptions);
  return (data as { enableSmarts?: boolean } | undefined)?.enableSmarts === true;
}
