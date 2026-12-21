import type {
  IssueComment,
  IssueQueuedCommentProtocol,
  IssueQueuedCommentQueue,
  IssueQueuedCommentQueueState,
  IssueQueuedCommentSteeringDisposition,
} from "@paperclipai/shared";
import type { RunForIssue } from "../api/activity";

// Only filtered GETs stamp a row. The stamp survives row spreads, not JSON or a mutation reply.
const issueRead = Symbol("issue comment read");
export function markIssueReadComment(comment: IssueComment): IssueComment {
  return Object.assign(comment, { bodySource: issueRead });
}
export function hasIssueReadBody(comment: IssueComment) {
  return "bodySource" in comment && comment.bodySource === issueRead;
}

/** The run facts that decide whether a queued wake's messages are starting. */
export type QueuedStartRun = Pick<RunForIssue, "runId" | "status" | "startedAt" | "createdAt"> &
  Partial<Pick<RunForIssue, "contextIssueId" | "wakeupRequestId" | "retryOfRunId" | "wakeCommentIds" |
    "wakeCommentId" | "contextCommentId">>;

/** Presentation only. Admission has accepted these inputs, but has not consumed them. */
export function startingQueuedCommentIds(
  queue: IssueQueuedCommentQueue | null | undefined,
  runs: readonly QueuedStartRun[],
): ReadonlySet<string> {
  // The user's Interrupt is delivering this queue. Every page load, not only
  // the tab that clicked, shows its messages as sent.
  if (queue?.queueId && isQueuedInterruptHandoff(queue)) {
    return new Set(queue.entries.flatMap(entry =>
      !entry.source && !entry.comment.authorAgentId && !entry.comment.deletedAt ? [entry.comment.id] : []));
  }
  if (!queue?.queueId || queue.state !== "queued" || queue.targetRunId) return new Set();
  // The server says "queued" only while the wake's run is still queued, so a
  // run of this wake that has started is a newer read than the queue: its
  // first turn is taking these messages.
  const owners = runs.filter(run => run.contextIssueId === queue.issueId &&
    run.wakeupRequestId === queue.queueId && !run.retryOfRunId &&
    ((run.status === "queued" && !run.startedAt) || run.status === "running"));
  if (owners.length !== 1 || runs.some(run => run.contextIssueId === queue.issueId &&
    run.runId !== owners[0]!.runId && run.status === "running")) return new Set();
  const run = owners[0]!;
  const inputs = new Set(run.wakeCommentIds?.length ? run.wakeCommentIds
    : [run.wakeCommentId ?? run.contextCommentId]);
  const createdAt = new Date(run.createdAt).getTime();
  return new Set(queue.entries.flatMap(entry =>
    !entry.source && !entry.comment.authorAgentId && !entry.comment.deletedAt &&
    inputs.has(entry.comment.id) && new Date(entry.comment.createdAt).getTime() <= createdAt
      ? [entry.comment.id] : []));
}

export function messagesAfterStop(queue: IssueQueuedCommentQueue | null, runs: readonly RunForIssue[]) {
  const ids = new Set<string>();
  if (queue?.state !== "deferred" || queue.executionWait || !queue.entries.length) return ids;
  let previous: RunForIssue | undefined;
  for (const run of runs) {
    if (run.contextIssueId !== queue.issueId || (queue.targetRunId && queue.targetRunId !== run.runId)) continue;
    if (!previous || Date.parse(run.createdAt) > Date.parse(previous.createdAt)) previous = run;
  }
  const stop = record(previous?.resultJson?.personStop);
  if (!previous || typeof stop?.requestedAt !== "string") return ids;
  const pressedAt = Date.parse(stop.requestedAt);
  const finishedAt = previous.finishedAt ? Date.parse(previous.finishedAt) : Infinity;
  const returned = new Set(Array.isArray(stop.returned) ? stop.returned : []);
  for (const { comment, source } of queue.entries) {
    if (source || comment.authorType !== "user" || comment.deletedAt || comment.chatDeliveryIntent || returned.has(comment.id)) continue;
    const sentAt = new Date(comment.createdAt).getTime();
    if (sentAt > pressedAt && sentAt <= finishedAt) ids.add(comment.id);
  }
  return ids;
}

function record(value: unknown): Record<string, unknown> | null {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

/** A queued edit can withdraw a saved Interrupt without removing the message. */
export function queuedInterruptUnavailableReason(intent: unknown): string | null {
  return record(intent)?.state === "withdrawn"
    ? "Interrupt was withdrawn when you edited this message."
    : null;
}

const STEERING_DISPOSITIONS = new Set<IssueQueuedCommentSteeringDisposition>([
  "available",
  "unsupported",
  "temporarily_unavailable",
]);
const QUEUE_STATES = new Set<IssueQueuedCommentQueueState>([
  "deferred",
  "queued",
]);

/** Defensive boundary shared by IssueDetail and Storybook queue fixtures. */
export function normalizeIssueQueuedCommentQueue(
  value: unknown,
  fallbackIssueId: string,
): IssueQueuedCommentQueue {
  const source = record(value);
  const seen = new Set<string>();
  const entries = (Array.isArray(source?.entries) ? source.entries : [])
    .flatMap((candidate, sourcePosition) => {
      const entry = record(candidate);
      const comment = record(entry?.comment);
      const id = typeof comment?.id === "string" ? comment.id : "";
      const body = typeof comment?.body === "string" ? comment.body : null;
      if (!id || body === null || seen.has(id)) return [];
      seen.add(id);
      const position =
        typeof entry?.position === "number" && Number.isFinite(entry.position)
          ? entry.position
          : sourcePosition;
      const response = record(entry?.source);
      return [
        {
          comment: comment as unknown as IssueComment,
          position,
          ...(response?.kind === "interaction" && typeof response.interactionId === "string"
            && typeof response.interactionKind === "string" ? { source: {
              kind: "interaction" as const, interactionId: response.interactionId,
              interactionKind: response.interactionKind,
              requiresFreshSession: response.requiresFreshSession === true,
              // The server's one readable line for the receipt ("Answered: <card title>").
              ...(typeof response.summary === "string" && response.summary.trim() ? { summary: response.summary } : {}),
            } } : {}),
          canEdit: entry?.canEdit === true,
          canDiscard: entry?.canDiscard === true,
          ...(entry?.steeringPending === true ? { steeringPending: true as const } : {}),
          ...(entry?.automaticHold === "next_run" || entry?.automaticHold === "behind_held"
            ? { automaticHold: entry.automaticHold as "next_run" | "behind_held" } : {}),
        },
      ];
    })
    .sort((left, right) => left.position - right.position)
    .map((entry, position) => ({ ...entry, position }));
  const disposition = source?.steeringDisposition;
  const state = source?.state;
  const wait = record(source?.executionWait);

  return {
    issueId:
      typeof source?.issueId === "string" ? source.issueId : fallbackIssueId,
    queueId: typeof source?.queueId === "string" ? source.queueId : null,
    state:
      typeof state === "string" &&
      QUEUE_STATES.has(state as IssueQueuedCommentQueueState)
        ? (state as IssueQueuedCommentQueueState)
        : null,
    targetRunId:
      typeof source?.targetRunId === "string" ? source.targetRunId : null,
    revision:
      typeof source?.revision === "string" ? source.revision : "unavailable",
    protocol:
      source?.protocol === "paperclip_runner_v1"
        ? "paperclip_runner_v1"
        : "legacy",
    steeringDisposition:
      typeof disposition === "string" &&
      STEERING_DISPOSITIONS.has(
        disposition as IssueQueuedCommentSteeringDisposition,
      )
        ? (disposition as IssueQueuedCommentSteeringDisposition)
        : "unsupported",
    entries,
    executionWait: typeof wait?.reason === "string" && typeof wait?.message === "string"
      ? { reason: wait.reason, message: wait.message }
      : null,
    ...(Array.isArray(source?.firstTurnCommentIds) ? {
      firstTurnCommentIds: source.firstTurnCommentIds.filter((id): id is string => typeof id === "string" && id.length > 0),
    } : {}),
    ...(typeof source?.sendWouldSteer === "boolean" ? { sendWouldSteer: source.sendWouldSteer } : {}),
  };
}

export interface PendingIssueQueuedComment {
  comment: IssueComment;
  targetRunId: string | null;
}

export type DisplayIssueQueuedCommentQueue = IssueQueuedCommentQueue & {
  afterStopCommentIds?: ReadonlySet<string>;
  /** Later wakes are visible, but never mutate or inherit the head's receipt. */
  pendingQueue?: IssueQueuedCommentQueue | null;
};

/** Keep the authoritative head actionable while later wakes await their own receipt. */
export function mergePendingIssueQueuedComments(params: {
  issueId: string;
  authoritativeQueue: IssueQueuedCommentQueue | null | undefined;
  pendingComments: PendingIssueQueuedComment[];
  fallbackProtocol: IssueQueuedCommentProtocol;
  /** The server's queue, which these later wakes follow, holds a message for its own run. */
  behindHeld?: boolean;
  /** The server's read said a plain Send would not steer (sendWouldSteer false). */
  wontSteer?: boolean;
}): DisplayIssueQueuedCommentQueue | null {
  const authoritativeEntries = params.authoritativeQueue?.entries ?? [];
  const authoritativeIds = new Set(
    authoritativeEntries.map((entry) => entry.comment.id),
  );
  // A message sent behind one the server holds for its own run waits behind it, as the server then marks it.
  const behindHeld = params.behindHeld === true || authoritativeEntries.some((entry) => entry.automaticHold);
  // A plain Send that the server's own read said would not steer is held for its own turn, as the server then marks it.
  const wontSteer = params.wontSteer ?? params.authoritativeQueue?.sendWouldSteer === false;
  const pendingEntries = params.pendingComments
    .filter(({ comment }) => !authoritativeIds.has(comment.id))
    .map(({ comment }, position) => ({
      comment,
      position: authoritativeEntries.length + position,
      canEdit: false,
      canDiscard: true,
      ...(behindHeld || (wontSteer && !comment.chatDeliveryIntent?.mode && !(comment as { chatDeliveryPreview?: string }).chatDeliveryPreview)
        ? { automaticHold: "behind_held" as const } : {}),
    }));
  const entries = [...authoritativeEntries, ...pendingEntries].map(
    (entry, position) => ({ ...entry, position }),
  );
  if (entries.length === 0) return null;

  const authoritativeOwnsQueue = Boolean(params.authoritativeQueue?.queueId);
  const fallbackTargetRunId =
    params.pendingComments.find((entry) => entry.targetRunId)?.targetRunId ??
    null;
  // An empty snapshot predating this submission does not own its runtime.
  // Use the active run until the server acknowledges an actual queue.
  const protocol = authoritativeOwnsQueue
    ? params.authoritativeQueue!.protocol
    : params.fallbackProtocol;
  const targetRunId = authoritativeOwnsQueue
    ? (params.authoritativeQueue?.targetRunId ?? null)
    : fallbackTargetRunId;

  return {
    issueId: params.authoritativeQueue?.issueId ?? params.issueId,
    queueId: params.authoritativeQueue?.queueId ?? null,
    state:
      params.authoritativeQueue?.state ?? (targetRunId ? "deferred" : null),
    targetRunId,
    revision: params.authoritativeQueue?.revision ?? "awaiting-server",
    protocol,
    steeringDisposition:
      (authoritativeOwnsQueue ? params.authoritativeQueue?.steeringDisposition : undefined) ??
      (protocol === "paperclip_runner_v1" && targetRunId
        ? "temporarily_unavailable"
        : "unsupported"),
    // In particular, /new owns a reset boundary, not the messages behind it.
    entries: authoritativeOwnsQueue ? authoritativeEntries : entries,
    pendingQueue: authoritativeOwnsQueue && pendingEntries.length ? mergePendingIssueQueuedComments({
      ...params, authoritativeQueue: null, behindHeld, wontSteer,
      pendingComments: params.pendingComments.filter(({ comment }) => !authoritativeIds.has(comment.id)),
    }) : null,
    executionWait: params.authoritativeQueue?.executionWait ?? null,
    ...(params.authoritativeQueue?.firstTurnCommentIds ? { firstTurnCommentIds: params.authoritativeQueue.firstTurnCommentIds } : {}),
  };
}

/**
 * The user's Interrupt is delivering this deferred queue while the turn it
 * stopped settles. Its messages count as sent, not as waiting.
 */
export function isQueuedInterruptHandoff(queue: Pick<IssueQueuedCommentQueue, "state" | "executionWait"> | null | undefined) {
  return queue?.state === "deferred" && queue.executionWait?.reason === "interrupt_handoff";
}

/**
 * Whether the server's queue keeps this comment from the live reply: steering is unsupported there, or the
 * comment is held for its own run (`automaticHold`). Steering that is only temporarily unavailable (the reply's
 * session is still starting, or waits to retry) holds nothing: the server steers the comment once the reply can take it.
 */
export function queuedCommentHeldFromLiveReply(queue: IssueQueuedCommentQueue | null | undefined, commentId: string): boolean {
  const entry = queue?.entries.find(item => item.comment.id === commentId);
  return Boolean(entry && (queue!.steeringDisposition === "unsupported" || entry.automaticHold));
}

/**
 * Whether a steer of this comment is under way: the server's queue records a Steer waiting for a safe send.
 * Steering being available is not enough, since the live reply may end before it takes the message.
 */
export function queuedCommentSteerUnderway(queue: IssueQueuedCommentQueue | null | undefined, commentId: string): boolean {
  return Boolean(queue?.entries.some(item => item.comment.id === commentId && item.steeringPending));
}
