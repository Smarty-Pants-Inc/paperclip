import type { IssueQueuedCommentEntry, IssueQueuedCommentQueue } from "@paperclipai/shared";

/**
 * A plain Send the server steers into the live reply: the queue targets the running native reply with no countdown
 * (joinsLiveReply), steering is not unsupported, nothing holds the queue or this message, and the message asks for no
 * other delivery. The tray, the message's own footer and the status line say "Sending into this reply" for it.
 */
export function queuedMessageSteersIntoLiveReply({ queue, entry, joinsLiveReply }: {
  queue: Pick<IssueQueuedCommentQueue, "protocol" | "steeringDisposition" | "executionWait">;
  entry: Pick<IssueQueuedCommentEntry, "automaticHold" | "steeringPending"> & {
    comment: { chatDeliveryIntent?: { mode?: string | null } | null; chatDeliveryPreview?: string };
  };
  joinsLiveReply?: boolean;
}): boolean {
  // The saved intent, or for a send still in flight the delivery it asked for.
  const mode = entry.comment.chatDeliveryIntent?.mode ?? entry.comment.chatDeliveryPreview;
  return Boolean(joinsLiveReply) && queue.protocol === "paperclip_runner_v1" && queue.steeringDisposition !== "unsupported" &&
    !queue.executionWait && !entry.automaticHold && !entry.steeringPending && (!mode || mode === "steer");
}

type DeliveryQueue = Pick<IssueQueuedCommentQueue, "protocol" | "steeringDisposition" | "executionWait" | "targetRunId" | "state">;
export type QueuedDeliveryAction = "steer" | "interrupt" | "send";

/**
 * Fork: which delivery a message drawn in the log offers by hand, or null while it goes by itself, is held, or waits behind
 * another. The guards are those of the strip's row (TaskChatQueuedMessages, SortableQueuedMessage), with one exception below.
 */
export function queuedMessageDeliveryAction({ queue, entry, stopPending, waitingForRun, agentStarting, conversationMode, joinsLiveReply, countingDown, canInterrupt }: {
  queue: DeliveryQueue;
  entry: Parameters<typeof queuedMessageSteersIntoLiveReply>[0]["entry"] & Pick<IssueQueuedCommentEntry, "source">;
  stopPending?: boolean; waitingForRun?: boolean; agentStarting?: boolean; conversationMode?: boolean; joinsLiveReply?: boolean;
  countingDown?: boolean; canInterrupt?: boolean;
}): QueuedDeliveryAction | null {
  if (stopPending || waitingForRun || queue.executionWait || entry.steeringPending) return null;
  if (entry.automaticHold && entry.automaticHold !== "next_run") return null;
  // Nothing runs, for example after Stop: there is no reply to steer into, so whether steering is ready says nothing. The
  // strip offers nothing here while steering is not ready, and the messages then wait without a way on.
  if (!queue.targetRunId) return queue.state === "deferred" ? "send" : null;
  // A message held for the next run may still be delivered by hand; any other goes by itself while the reply gets ready.
  if (!entry.automaticHold) {
    const joins = conversationMode && !agentStarting && queuedMessageSteersIntoLiveReply({ queue, entry, joinsLiveReply });
    if (joins ? queue.steeringDisposition !== "available"
      : (conversationMode && queue.steeringDisposition === "temporarily_unavailable") || countingDown) return null;
  }
  return queuedMessageHandsOff({ queue, entry, canInterrupt }) ? "interrupt" : "steer";
}

/** The message needs a run of its own, or the running reply cannot take one in: only ending that reply delivers it now. */
export function queuedMessageHandsOff({ queue, entry, canInterrupt }: {
  queue: Pick<DeliveryQueue, "protocol" | "steeringDisposition" | "targetRunId">; entry: Pick<IssueQueuedCommentEntry, "source">; canInterrupt?: boolean;
}) {
  return !queue.targetRunId || queue.protocol === "legacy" || Boolean(entry.source?.requiresFreshSession) ||
    (queue.steeringDisposition !== "available" && Boolean(canInterrupt));
}
