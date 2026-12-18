import { HEARTBEAT_RUN_STATUSES } from "@paperclipai/shared";
import { api } from "@/api/client";

/**
 * What the chat page held while a person's message stayed pinned although a run linked to it had drawn work.
 * Ids, flags and one small number: never message text. The server logs these fields and stores nothing.
 */
export interface PinnedMessageBeacon {
  commentId: string;
  runId: string;
  linkedByWindow: boolean;
  linkedBySnapshot: boolean;
  openingReadSeen: boolean;
  outputSeen: boolean;
  windowRowStatus: (typeof HEARTBEAT_RUN_STATUSES)[number] | "none" | "other";
  windowRowStartedAt: boolean;
  socketConnected: boolean;
  visibilityState: "visible" | "hidden" | "prerender" | "other";
  secondsPinned: number;
}

/** How long a message stays visibly pinned before the page reports it once, if a linked run has drawn work by then. */
export const PINNED_MESSAGE_BEACON_AFTER_MS = 15_000;

// Messages already reported by this document. Module scope, not a component's: leaving an issue and coming back
// without a reload mounts the thread again, and must not report the same message twice.
const reportedCommentIds = new Set<string>();

/** True the first time this document reports a message, false after; the caller sends only on true. */
export function claimPinnedMessageBeacon(commentId: string): boolean {
  if (reportedCommentIds.has(commentId)) return false;
  reportedCommentIds.add(commentId);
  return true;
}

export function pinnedMessageBeaconClaimed(commentId: string): boolean {
  return reportedCommentIds.has(commentId);
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isBeaconId(value: string | null | undefined): value is string {
  return typeof value === "string" && UUID.test(value);
}

export function beaconRunStatus(status: string | null | undefined): PinnedMessageBeacon["windowRowStatus"] {
  if (!status) return "none";
  return (HEARTBEAT_RUN_STATUSES as readonly string[]).includes(status) ? status as PinnedMessageBeacon["windowRowStatus"] : "other";
}

export function beaconVisibilityState(): PinnedMessageBeacon["visibilityState"] {
  const state: string = typeof document === "undefined" ? "other" : document.visibilityState;
  return state === "visible" || state === "hidden" || state === "prerender" ? state : "other";
}

export function sendPinnedMessageBeacon(companyId: string, issueId: string, beacon: PinnedMessageBeacon) {
  return api.post<void>(`/companies/${encodeURIComponent(companyId)}/issues/${encodeURIComponent(issueId)}/pinned-message-beacon`, beacon);
}
