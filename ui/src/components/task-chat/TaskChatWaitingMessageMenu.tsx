import { useState } from "react";
import type { IssueQueuedCommentEntry, IssueQueuedCommentQueue } from "@paperclipai/shared";
import { ArrowDown, ArrowUp, CornerDownRight, Loader2, MoreHorizontal, Pencil, Trash2 } from "lucide-react";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { queuedInterruptUnavailableReason } from "@/lib/issue-queued-comment-queue";
import type { TaskChatQueuedMessageState } from "./queued-message-state";

export interface TaskChatWaitingMessageMenuProps {
  entry: IssueQueuedCommentEntry;
  queue: IssueQueuedCommentQueue;
  /** The queue's sent messages, in delivery order. */
  peers: readonly string[];
  /** A Stop is under way: nothing is delivered now. */
  stopPending?: boolean;
  /** A change to the queue, or a Stop, is under way: no other change now. */
  blocked: boolean;
  /** Next in line after a Stop: its own line offers the delivery, without opening the menu. */
  offerSendNow?: boolean;
  /** The opt-in timer's countdown, or its failed send, for this message. */
  automatic?: TaskChatQueuedMessageState;
  /** The last action's failure. The thread keeps it: the message is redrawn while an action is under way. */
  error?: string | null;
  onError: (message: string | null) => void;
  onEdit: (commentId: string) => void;
  onReorder?: (orderedCommentIds: string[]) => Promise<unknown>;
  onSteer?: (commentId: string) => Promise<unknown>;
  onInterrupt?: (commentId: string) => Promise<unknown>;
  onDiscard: (commentId: string) => Promise<unknown>;
}

/** The words for a failed action; none when the message has already gone on its way. */
function failureWords(error: unknown, fallback: string): string | null {
  const body = (error as { body?: { code?: unknown; details?: { code?: unknown } } } | null)?.body;
  const code = body?.code ?? body?.details?.code;
  if (code === "queued_comment_not_pending" || code === "queued_comment_already_dispatching") return null;
  if (code === "queued_comment_revision_conflict") return "The queue changed in another session. Try again.";
  if (code === "queued_comment_order_mismatch") return "An earlier message is waiting. Send or delete it first.";
  return fallback;
}

const linkClass = "rounded-sm underline underline-offset-2 hover:text-foreground disabled:opacity-40";

/** What a person can do with a message the agent has not read: on the message itself, never in a second list. */
export function TaskChatWaitingMessageMenu({ entry, queue, peers, stopPending, blocked, offerSendNow, automatic, error, onError, onEdit, onReorder, onSteer, onInterrupt, onDiscard }: TaskChatWaitingMessageMenuProps) {
  const [busy, setBusy] = useState(false);
  const id = entry.comment.id;
  const run = (fallback: string, action: () => Promise<unknown>) => {
    setBusy(true);
    onError(null);
    void action().catch(failure => onError(failureWords(failure, fallback))).finally(() => setBusy(false));
  };
  const deliverable = Boolean(queue.queueId) && !stopPending && !queue.executionWait && entry.automaticHold !== "behind_held";
  const steers = deliverable && Boolean(queue.targetRunId) && queue.protocol !== "legacy" && queue.steeringDisposition === "available" &&
    !entry.steeringPending && !entry.source?.requiresFreshSession;
  // The server delivers the message next in line, whichever one is asked: only that one offers it.
  const delivers = deliverable && !steers && queue.entries[0]?.comment.id === id && Boolean(onInterrupt) &&
    (Boolean(queue.targetRunId) || queue.state === "deferred");
  const interruptUnavailable = queue.targetRunId ? queuedInterruptUnavailableReason(entry.comment.chatDeliveryIntent) : null;
  const index = peers.indexOf(id);
  const canMove = Boolean(onReorder && queue.queueId && !entry.source && index >= 0 && peers.length > 1);
  const move = (to: number) => {
    const order = peers.filter(peer => peer !== id);
    order.splice(to, 0, id);
    run("Couldn’t move it.", () => onReorder!(order));
  };
  const sendNow = () => run("Couldn’t send it now.", () => onInterrupt!(id));
  const failure = error ?? automatic?.failure;
  return <>
    {automatic?.cancel ? <button type="button" className={linkClass} onClick={automatic.cancel}>Cancel</button> : null}
    {offerSendNow && delivers && !interruptUnavailable
      ? <button type="button" className={linkClass} disabled={busy || blocked} onClick={sendNow}>Send now</button> : null}
    {failure ? <span role="alert" className="text-destructive">{failure}</span> : null}
    {automatic?.retry ? <button type="button" className={linkClass} onClick={automatic.retry}>Retry</button> : null}
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button type="button" disabled={busy} aria-label="Message actions" data-testid={`task-chat-waiting-menu-${id}`}
          className="-my-1 inline-flex size-6 items-center justify-center rounded-md transition-colors hover:bg-accent hover:text-foreground disabled:opacity-40 pointer-coarse:-my-2.5 pointer-coarse:size-9">
          {busy ? <Loader2 className="size-3.5 animate-spin" aria-hidden /> : <MoreHorizontal className="size-3.5" aria-hidden />}
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-56">
        {steers && onSteer ? <DropdownMenuItem disabled={blocked} onSelect={() => run("Couldn’t send it into this reply.", () => onSteer(id))}>
          <CornerDownRight className="size-4" aria-hidden />Steer into this reply</DropdownMenuItem> : null}
        {delivers && interruptUnavailable ? <DropdownMenuItem disabled className="whitespace-normal">{interruptUnavailable}</DropdownMenuItem>
          : delivers ? <DropdownMenuItem disabled={blocked} onSelect={sendNow}>
            <CornerDownRight className="size-4" aria-hidden />{queue.targetRunId ? "Interrupt and send now" : "Send now"}</DropdownMenuItem> : null}
        {entry.source ? null : <DropdownMenuItem disabled={blocked || !entry.canEdit} onSelect={() => onEdit(id)}>
          <Pencil className="size-4" aria-hidden />Edit</DropdownMenuItem>}
        {canMove && index > 0 ? <DropdownMenuItem disabled={blocked} onSelect={() => move(index - 1)}><ArrowUp className="size-4" aria-hidden />Move earlier</DropdownMenuItem> : null}
        {canMove && index < peers.length - 1 ? <DropdownMenuItem disabled={blocked} onSelect={() => move(index + 1)}><ArrowDown className="size-4" aria-hidden />Move later</DropdownMenuItem> : null}
        <DropdownMenuItem variant="destructive" disabled={blocked || !entry.canDiscard} onSelect={() => run("Couldn’t delete it.", () => onDiscard(id))}>
          <Trash2 className="size-4" aria-hidden />Delete</DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  </>;
}
