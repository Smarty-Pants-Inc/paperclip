import type { heartbeatRuns } from "@paperclipai/db";

// Keep this module free of runtime imports. native-session-resume.ts reads the marker, and
// native-startup-cleanup.ts's service imports lead back to native-session-resume.ts.
type Run = typeof heartbeatRuns.$inferSelect;
export interface NativeStartupCleanup {
  schema: "paperclip.native-startup-cleanup.v1";
  companyId: string; agentId: string; runId: string;
  contextId: string; deadlineAtMs: number; leaseOwner: string;
  controllerGeneration: number; attempt: number; leaseId: string; taskId: string;
  requiresPreparationStop: boolean; state: "pending" | "complete"; auditId: string;
  beforeProviderWork?: boolean;
}

export function readNativeStartupCleanup(run: Pick<Run, "id" | "companyId" | "agentId" | "resultJson">): NativeStartupCleanup | null {
  const marker = run.resultJson?.nativeStartupCleanup as NativeStartupCleanup | undefined;
  return marker?.schema === "paperclip.native-startup-cleanup.v1" && marker.companyId === run.companyId &&
    marker.runId === run.id && marker.agentId === run.agentId && ["contextId", "leaseOwner", "leaseId", "taskId", "auditId"].every(key =>
      typeof marker[key as keyof NativeStartupCleanup] === "string" && String(marker[key as keyof NativeStartupCleanup]).length > 0) &&
    Number.isSafeInteger(marker.deadlineAtMs) && Number.isSafeInteger(marker.controllerGeneration) && marker.controllerGeneration > 0 &&
    Number.isSafeInteger(marker.attempt) && marker.attempt > 0 && typeof marker.requiresPreparationStop === "boolean" &&
    ["pending", "complete"].includes(marker.state) ? marker : null;
}
