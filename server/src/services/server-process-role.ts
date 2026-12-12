import { controllerInstanceLeaseEnabled } from "./controller-instance-lease.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";

export function readServerProcessRole(): "api" | "controller" | undefined {
  if (!crossProcessWorkEnabled()) return undefined;
  const role = process.env.PAPERCLIP_SERVER_ROLE;
  if (role !== undefined && role !== "api" && role !== "controller") {
    throw new Error("PAPERCLIP_SERVER_ROLE must be api or controller, or be left unset");
  }
  // Peers recover a stopped process's work (its runs, or an api process's import claims) only once
  // its instance lease fences it, so every process that can claim work keeps the lease.
  if (!controllerInstanceLeaseEnabled()) {
    throw new Error("PAPERCLIP_CROSS_PROCESS_WORK=true needs the controller instance lease on every process:"
      + " remove PAPERCLIP_CONTROLLER_INSTANCE_LEASE=off");
  }
  return role;
}

export function processMayOwnRuns(): boolean {
  return readServerProcessRole() !== "api";
}

/**
 * With cross-process work, every process that owns runs also runs the heartbeat
 * scheduler: agent timers go to the oldest ready controller, and each controller
 * watches its own runs. An api process owns no runs and is exempt.
 */
export function assertRunOwnerSchedulerEnabled(): void {
  if (!crossProcessWorkEnabled()) return;
  if (processMayOwnRuns() && process.env.HEARTBEAT_SCHEDULER_ENABLED === "false") {
    throw new Error("PAPERCLIP_CROSS_PROCESS_WORK=true requires the heartbeat scheduler on a process that owns runs; "
      + "enable it (unset HEARTBEAT_SCHEDULER_ENABLED=false) or set PAPERCLIP_SERVER_ROLE=api.");
  }
}
