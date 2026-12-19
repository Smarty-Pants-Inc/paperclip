// The source-server supervisor loads checkpoint readers before it builds the plugin SDK.
// Share the evidence list without importing the session resume machinery there.
export const NATIVE_SESSION_PROVIDER_EVENT_TYPES = [
  "harness.ready",
  "session.started",
  "session.resumed",
  "session.updated",
  "turn.started",
  "provider.event",
  "provider.rpc_result",
];
