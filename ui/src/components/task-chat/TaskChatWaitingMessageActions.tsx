import { useEffect, useState } from "react";
import { ArrowUp, CornerDownRight, Pencil, SendHorizontal, Trash2, type LucideIcon } from "lucide-react";

const ICON_BUTTON = "inline-flex h-7 w-7 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50";
const TEXT_BUTTON = "inline-flex h-7 items-center gap-1.5 rounded-md px-2 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50";

/** Resolves to the words that say why it did not happen, or to null (TaskChatQueuedMessages, QueuedRowActions). */
type Action = () => Promise<string | null>;

function Failure({ words }: { words: string | null }) {
  return words ? <span role="alert" className="px-1 text-(length:--text-micro) text-destructive">{words}</span> : null;
}

/** Fork: what a person can still do with their own message while the agent does not have it yet. The test ids are the
 * strip's own: the actions are the same, only their place is the message itself. */
export function TaskChatWaitingMessageActions({ messageId, busy, onSteer, onInterrupt, onMoveUp, onEdit, onDelete }: {
  messageId: string;
  /** An action on any waiting message is under way. */
  busy: boolean;
  /** The running reply takes this message in. */
  onSteer?: Action;
  /** Ends the running reply, so that this message is answered next. */
  onInterrupt?: Action;
  /** The agent gets this message before the one above it. */
  onMoveUp?: Action;
  onEdit?: () => void;
  onDelete?: Action;
}) {
  const [failed, setFailed] = useState<string | null>(null);
  if (!failed && !onSteer && !onInterrupt && !onMoveUp && !onEdit && !onDelete) return null;
  const run = (action: Action) => { setFailed(null); void action().then(setFailed); };
  const button = (name: string, label: string, Icon: LucideIcon, onClick: () => void) => <button type="button" className={ICON_BUTTON}
    data-testid={`task-chat-queued-${name}-${messageId}`} title={label} aria-label={label} disabled={busy} onClick={onClick}><Icon className="h-3.5 w-3.5" aria-hidden /></button>;
  return <>
    <Failure words={failed} />
    {onSteer ? button("steer", "Send this message into the running reply", CornerDownRight, () => run(onSteer)) : null}
    {onInterrupt ? button("interrupt", "Stop this reply and answer this message now", SendHorizontal, () => run(onInterrupt)) : null}
    {onMoveUp ? button("move-up", "Move message up", ArrowUp, () => run(onMoveUp)) : null}
    {onEdit ? button("edit", "Edit message", Pencil, onEdit) : null}
    {onDelete ? button("discard", "Delete message", Trash2, () => run(onDelete)) : null}
  </>;
}

/** Fork: the opt-in timer runs for this message. It says when the message goes into the running reply, and keeps it back on Cancel. */
export function TaskChatSendCountdown({ messageId, deadline, onCancel }: { messageId: string; deadline: number; onCancel: () => void }) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 250);
    return () => window.clearInterval(timer);
  }, []);
  return <span className="inline-flex items-center gap-1" data-testid={`task-chat-queued-auto-steer-${messageId}`}>
    <span className="px-1 text-xs text-muted-foreground tabular-nums">Sending in {Math.max(0, Math.ceil((deadline - now) / 1_000))}s</span>
    <button type="button" className={TEXT_BUTTON} data-testid={`task-chat-queued-auto-steer-cancel-${messageId}`} title="Keep this message waiting" onClick={onCancel}>Cancel</button>
  </span>;
}

/** Fork: nothing runs and the message waits for the person, so the way on is always on screen: after Stop at once, otherwise
 * only when the message has not gone out by itself, as it does within moments between two replies. */
export function TaskChatSendWaitingMessage({ messageId, busy, atOnce, onSend }: { messageId: string; busy: boolean; atOnce: boolean; onSend: Action }) {
  const [failed, setFailed] = useState<string | null>(null);
  const [overdue, setOverdue] = useState(false);
  useEffect(() => {
    const timer = window.setTimeout(() => setOverdue(true), 8_000);
    return () => window.clearTimeout(timer);
  }, []);
  if (!atOnce && !overdue) return null;
  return <>
    <Failure words={failed} />
    <button type="button" className={TEXT_BUTTON} data-testid={`task-chat-queued-interrupt-${messageId}`} aria-label="Send queued messages" disabled={busy}
      onClick={() => { setFailed(null); void onSend().then(setFailed); }}>
      <SendHorizontal className="h-3.5 w-3.5" aria-hidden />{failed ? "Try again" : "Send now"}
    </button>
  </>;
}
