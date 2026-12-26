/** Ours (fork). Run event types that can carry a provider process identity.
 * A leaf module with no service imports, so modules reached while restart
 * recovery is still loading can spread it at load time. */
export const NATIVE_PROVIDER_PROCESS_EVENT_TYPES = [
  "harness.ready",
  "session.started",
  "session.resumed",
  "session.updated",
  "turn.started",
  "provider.event",
  "provider.rpc_result",
] as const;
