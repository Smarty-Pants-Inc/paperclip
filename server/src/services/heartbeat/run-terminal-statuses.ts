/** Every status a heartbeat run ends in. Dependency-free, so light modules can share the one list. */
export const HEARTBEAT_RUN_TERMINAL_STATUSES = [
  "succeeded",
  "interrupted",
  "failed",
  "cancelled",
  "timed_out",
] as const;
