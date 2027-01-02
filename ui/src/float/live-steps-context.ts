import { createContext, useContext } from "react";

/** The run that works now, and whether its steps are shown. */
export const LiveSteps = createContext<{ runId: string; open: boolean } | null>(null);

/**
 * While a turn runs its steps stay behind the live activity's upper row: false hides them, true shows them where they
 * happened. Null for every other run, and where nothing runs.
 */
export function useLiveSteps(runId: string | null | undefined): boolean | null {
  const live = useContext(LiveSteps);
  return live && runId === live.runId ? live.open : null;
}
