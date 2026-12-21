import { and, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agentRuntimeState, agents } from "@paperclipai/db";
import {
  PROVIDER_RATE_LIMITS_STATE_KEY,
  mergeProviderRateLimitSnapshots,
  providerRateLimitSnapshotFromNotice,
  readProviderRateLimits,
  type ProviderRateLimitProvider,
  type ProviderRateLimitSnapshot,
  type ProviderRateLimitWindow,
} from "@paperclipai/shared";
import { publishLiveEvent } from "./live-events.js";

/** Per-window observation times, stored beside the snapshot in runtime state. */
const PROVIDER_RATE_LIMITS_WINDOW_OBSERVED_AT_STATE_KEY = "providerRateLimitsWindowObservedAt";
/** Optional notice detail carrying each window's actual observation time. */
const PROVIDER_RATE_LIMITS_OBSERVED_AT_DETAIL = "rateLimitsObservedAt";

interface ProviderRateLimitsWindowObservedAt {
  provider: ProviderRateLimitProvider;
  windows: Record<string, string>;
}

function readWindowObservationOrder(
  stateJson: Record<string, unknown> | null | undefined,
  snapshot: ProviderRateLimitSnapshot,
): Map<string, string> | null {
  const raw = stateJson?.[PROVIDER_RATE_LIMITS_WINDOW_OBSERVED_AT_STATE_KEY];
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return null;
  const stored = raw as Record<string, unknown>;
  if (stored.provider !== snapshot.provider) return null;
  if (stored.windows === null || typeof stored.windows !== "object" || Array.isArray(stored.windows)) return null;
  const storedWindows = stored.windows as Record<string, unknown>;
  const order = new Map<string, string>();
  for (const window of snapshot.windows) {
    const observedAt = storedWindows[window.id];
    if (typeof observedAt !== "string" || !Number.isFinite(Date.parse(observedAt))) return null;
    order.set(window.id, observedAt);
  }
  return order;
}

function fallbackWindowObservationOrder(
  snapshot: ProviderRateLimitSnapshot,
): Map<string, string> {
  return new Map(snapshot.windows.map((window) => [window.id, snapshot.observedAt]));
}

/**
 * Read the optional per-window observation times a new Runner attaches to its
 * notice. Old notices without it (or a mismatched provider) return null, so
 * their windows keep using the snapshot's own observation time as before.
 */
function windowObservationFromNotice(
  eventType: string,
  payload: Record<string, unknown>,
  snapshot: ProviderRateLimitSnapshot,
): Map<string, string> | null {
  if (eventType !== "provider.notice.recorded") return null;
  if (payload.schema !== "paperclip.provider.notice.v1" || payload.category !== "provider.rate_limits") return null;
  const details = Array.isArray(payload.details) ? payload.details : [];
  const detail = details
    .map((entry) => (entry !== null && typeof entry === "object" && !Array.isArray(entry)
      ? entry as Record<string, unknown>
      : null))
    .find((entry) => entry?.name === PROVIDER_RATE_LIMITS_OBSERVED_AT_DETAIL);
  if (typeof detail?.value !== "string") return null;
  try {
    const parsed: unknown = JSON.parse(detail.value);
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    const raw = parsed as Record<string, unknown>;
    if (raw.provider !== snapshot.provider) return null;
    if (raw.windows === null || typeof raw.windows !== "object" || Array.isArray(raw.windows)) return null;
    const observations = new Map<string, string>();
    for (const [id, value] of Object.entries(raw.windows as Record<string, unknown>)) {
      if (typeof value === "string" && Number.isFinite(Date.parse(value))) observations.set(id, value);
    }
    return observations;
  } catch {
    return null;
  }
}

function sameProviderRateLimitWindow(
  left: ProviderRateLimitWindow,
  right: ProviderRateLimitWindow,
): boolean {
  return left.id === right.id
    && left.label === right.label
    && left.shortLabel === right.shortLabel
    && left.windowMinutes === right.windowMinutes
    && left.usedPercent === right.usedPercent
    && left.resetsAt === right.resetsAt
    && left.status === right.status;
}

/**
 * Merge snapshots in per-window observation order. A late report for one
 * window updates only that window when it is newer than the stored report for
 * that window, while the newest snapshot still owns credits, rejection
 * metadata and the snapshot's overall observedAt.
 */
function mergeProviderRateLimitsByWindow(
  stored: ProviderRateLimitSnapshot | null,
  storedOrder: Map<string, string>,
  next: ProviderRateLimitSnapshot,
  reportedOrder: Map<string, string> | null,
): { snapshot: ProviderRateLimitSnapshot; observations: Map<string, string> } {
  // A marked notice lists each window whose observation time is known. A
  // window omitted from a partial marker (for example a cached window after
  // a Runner upgrade) has no observation time and must not inherit the
  // enclosing snapshot time. Unmarked notices keep the legacy fallback.
  const reportedAt = (windowId: string): string | null =>
    reportedOrder === null ? next.observedAt : reportedOrder.get(windowId) ?? null;
  if (!stored || stored.provider !== next.provider) {
    const windows = next.windows.filter((window) => reportedAt(window.id) !== null);
    return {
      snapshot: { ...next, windows },
      observations: new Map(windows.map((window) => [window.id, reportedAt(window.id)!])),
    };
  }
  const storedAt = Date.parse(stored.observedAt);
  const nextAt = Date.parse(next.observedAt);
  const observations = new Map<string, string>();
  for (const window of stored.windows) {
    observations.set(window.id, storedOrder.get(window.id) ?? stored.observedAt);
  }
  // An older unmarked multi-window snapshot may carry cached windows stamped
  // with the snapshot time. Without per-window times we cannot tell which
  // windows actually changed, so keep the previous snapshot-level guard for
  // this ambiguous legacy shape instead of advancing a stored newer value.
  if (reportedOrder === null && next.windows.length > 1 && nextAt < storedAt) {
    return { snapshot: stored, observations };
  }
  const ambiguousUnmarked = reportedOrder === null && next.windows.length > 1;
  const acceptedWindows: ProviderRateLimitWindow[] = [];
  for (const window of next.windows) {
    const reported = reportedAt(window.id);
    // A window missing from a partial marker was not observed by this notice:
    // keep the stored window and its known observation time instead of
    // treating the cached value as freshly measured.
    if (reported === null) continue;
    const priorObservedAt = observations.get(window.id);
    const priorWindow = stored.windows.find((candidate) => candidate.id === window.id);
    // An unmarked multi-window snapshot can carry a cached copy of a stored
    // window. When that window is unchanged, keep its stored observation time
    // rather than advancing it to the snapshot time.
    const observedAt = ambiguousUnmarked
      && priorObservedAt !== undefined
      && priorWindow !== undefined
      && sameProviderRateLimitWindow(priorWindow, window)
      ? priorObservedAt
      : reported;
    if (priorObservedAt !== undefined && Date.parse(observedAt) < Date.parse(priorObservedAt)) continue;
    acceptedWindows.push(window);
    observations.set(window.id, observedAt);
  }
  const nextIsNewer = nextAt >= storedAt;
  // Let the shared merge own sparse fields, metadata fallback and the
  // eight-window bound; this layer only decides which window reports are new
  // enough for their own window and which snapshot supplies the metadata.
  const candidate: ProviderRateLimitSnapshot = {
    ...(nextIsNewer ? next : stored),
    schema: next.schema,
    provider: next.provider,
    windows: acceptedWindows,
    credits: nextIsNewer ? next.credits : stored.credits,
    limitReached: nextIsNewer ? next.limitReached : stored.limitReached,
    observedAt: nextIsNewer ? next.observedAt : stored.observedAt,
  };
  const merged = mergeProviderRateLimitSnapshots(stored, candidate);
  if (!nextIsNewer || acceptedWindows.length === next.windows.length) {
    return { snapshot: merged, observations };
  }
  // Keep the shared merge's metadata decision for every reported window even
  // when a malformed saved order made one of them too old to apply.
  return {
    snapshot: {
      ...mergeProviderRateLimitSnapshots(stored, next),
      windows: merged.windows,
    },
    observations,
  };
}

function sameWindowObservationOrder(
  storedOrder: Map<string, string>,
  snapshot: ProviderRateLimitSnapshot,
  observations: Map<string, string>,
): boolean {
  const ids = new Set(snapshot.windows.map((window) => window.id));
  if (storedOrder.size !== ids.size) return false;
  for (const id of ids) {
    if (storedOrder.get(id) !== (observations.get(id) ?? snapshot.observedAt)) return false;
  }
  return true;
}

/**
 * Keep the latest provider rate-limit snapshot an agent's harness reported.
 * The snapshot is account data the harness observed while running this agent;
 * it lives in the agent's company-scoped runtime state and never drives
 * execution (the provider-limit wait reads typed run failures instead).
 *
 * Windows merge in their own observation order, so a late report for one
 * window still lands after a newer report for another window.
 *
 * Safe to repeat: replaying the same notice merges to the same snapshot.
 * Returns true when the stored snapshot changed.
 */
export async function recordAgentProviderRateLimits(
  db: Db,
  binding: { companyId: string; agentId: string },
  event: { eventType: string; payload: Record<string, unknown> },
): Promise<boolean> {
  const next = providerRateLimitSnapshotFromNotice(event.eventType, event.payload);
  if (!next) return false;
  const changed = await db.transaction(async (tx) => {
    const agent = await tx
      .select({ adapterType: agents.adapterType })
      .from(agents)
      .where(and(eq(agents.id, binding.agentId), eq(agents.companyId, binding.companyId)))
      .then((rows) => rows[0] ?? null);
    if (!agent) return false;
    await tx
      .insert(agentRuntimeState)
      .values({ agentId: binding.agentId, companyId: binding.companyId, adapterType: agent.adapterType, stateJson: {} })
      .onConflictDoNothing({ target: agentRuntimeState.agentId });
    // Lock the row so concurrent runs merge in order instead of overwriting.
    const existing = await tx
      .select({ stateJson: agentRuntimeState.stateJson })
      .from(agentRuntimeState)
      .where(and(eq(agentRuntimeState.agentId, binding.agentId), eq(agentRuntimeState.companyId, binding.companyId)))
      .for("update")
      .then((rows) => rows[0] ?? null);
    if (!existing) return false;
    const stored = readProviderRateLimits(existing.stateJson);
    const persistedOrder = stored
      ? readWindowObservationOrder(existing.stateJson, stored)
      : null;
    const storedOrder = persistedOrder ?? (stored ? fallbackWindowObservationOrder(stored) : new Map());
    const reportedOrder = windowObservationFromNotice(event.eventType, event.payload, next);
    const { snapshot: merged, observations } = mergeProviderRateLimitsByWindow(stored, storedOrder, next, reportedOrder);
    const snapshotUnchanged = stored !== null && JSON.stringify(stored) === JSON.stringify(merged);
    if (snapshotUnchanged && sameWindowObservationOrder(storedOrder, merged, observations)) return false;
    const windowObservedAt: ProviderRateLimitsWindowObservedAt = {
      provider: merged.provider,
      windows: Object.fromEntries(merged.windows.map((window) => [
        window.id,
        observations.get(window.id) ?? merged.observedAt,
      ])),
    };
    const patch = JSON.stringify({
      [PROVIDER_RATE_LIMITS_STATE_KEY]: merged,
      [PROVIDER_RATE_LIMITS_WINDOW_OBSERVED_AT_STATE_KEY]: windowObservedAt,
    });
    await tx
      .update(agentRuntimeState)
      .set({ stateJson: sql`coalesce(${agentRuntimeState.stateJson}, '{}'::jsonb) || ${patch}::jsonb` })
      .where(and(eq(agentRuntimeState.agentId, binding.agentId), eq(agentRuntimeState.companyId, binding.companyId)));
    return true;
  });
  if (changed) {
    publishLiveEvent({
      companyId: binding.companyId,
      type: "agent.runtime_state.updated",
      payload: { agentId: binding.agentId },
    });
  }
  return changed;
}

/** Runtime state keys that describe the provider account, not the session. */
export function preservedAccountRuntimeState(stateJson: Record<string, unknown> | null | undefined): Record<string, unknown> {
  const preserved: Record<string, unknown> = {};
  const snapshot = stateJson?.[PROVIDER_RATE_LIMITS_STATE_KEY];
  if (snapshot !== undefined) preserved[PROVIDER_RATE_LIMITS_STATE_KEY] = snapshot;
  const observedAt = stateJson?.[PROVIDER_RATE_LIMITS_WINDOW_OBSERVED_AT_STATE_KEY];
  if (observedAt !== undefined) preserved[PROVIDER_RATE_LIMITS_WINDOW_OBSERVED_AT_STATE_KEY] = observedAt;
  return preserved;
}
