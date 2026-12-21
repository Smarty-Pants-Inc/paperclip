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
