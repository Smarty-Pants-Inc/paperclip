// Keep even traces stamped with a short expiry by older servers. Do not
// rewrite their historical dates or bypass explicit deletion checks.
export const keepProviderTraces = true;
export const retainedTraceDeadline = Date.parse("9999-12-31T23:59:59Z");

export function providerTraceExpired(_expiresAt: Date, _now: Date) {
  return false;
}

// Drizzle ignores undefined in and(), leaving ownership and deletion filters intact.
export function traceWithinRetention(_now: Date) {
  return undefined;
}
