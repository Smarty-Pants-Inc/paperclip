import { useEffect, useRef } from "react";
import { useQuery } from "@tanstack/react-query";
import { ApiError } from "@/api/client";
import { experimentalSettingsQueryOptions } from "@/api/companies-query";

/** The switch "Smarts" (`enableSmarts`), from the settings the shell has already loaded. */
export function useSmartsEnabled() {
  const { data, error, refetch } = useQuery(experimentalSettingsQueryOptions);
  return {
    enabled: data?.enableSmarts === true,
    loaded: data !== undefined,
    error: data === undefined ? error : null,
    retry: () => void refetch(),
  };
}

/** The server says that Smarts are off, though the saved settings said on. */
export const saysSmartsOff = (error: unknown) =>
  error instanceof ApiError && (error.body as { code?: unknown } | null)?.code === "smarts_disabled";

/** Reads the switch again after such an answer, so that the page says what is really the matter. */
export function useRecheckSwitch(error: unknown) {
  const { retry } = useSmartsEnabled();
  const recheck = useRef(retry);
  recheck.current = retry;
  const off = saysSmartsOff(error);
  useEffect(() => { if (off) recheck.current(); }, [off]);
}
