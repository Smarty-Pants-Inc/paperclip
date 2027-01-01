import { providerTraceRecords } from "@paperclipai/db";
import { gt } from "drizzle-orm";

// Older servers stamped even retained traces with a short expiry. The current
// server's policy controls those rows too; do not rewrite historical evidence.
const override = process.env.PAPERCLIP_PROVIDER_TRACE_RETENTION_MS?.trim();
export const PROVIDER_TRACE_RETENTION_MS = override ? Number(override) : 0;
if (!Number.isSafeInteger(PROVIDER_TRACE_RETENTION_MS) || PROVIDER_TRACE_RETENTION_MS < 0)
  throw new Error("PAPERCLIP_PROVIDER_TRACE_RETENTION_MS must be a whole number of milliseconds (0 keeps traces)");

export const keepProviderTraces = PROVIDER_TRACE_RETENTION_MS === 0;
export const retainedTraceDeadline = Date.parse("9999-12-31T23:59:59Z");

export function providerTraceExpired(expiresAt: Date, now: Date) {
  return !keepProviderTraces && expiresAt <= now;
}

// Drizzle ignores undefined in and(). Keep the independent deletedAt and
// ownership checks in place on every read, claim and conditional write.
export function traceWithinRetention(now: Date) {
  return keepProviderTraces ? undefined : gt(providerTraceRecords.expiresAt, now);
}
