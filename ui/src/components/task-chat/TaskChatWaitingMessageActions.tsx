import { useEffect, useState } from "react";
import { ArrowDown, ArrowUp, CornerDownRight, MoreHorizontal, Pencil, SendHorizontal, Trash2, type LucideIcon } from "lucide-react";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";

const MENU_BUTTON = "-my-1 inline-flex size-6 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50 pointer-coarse:-my-2.5 pointer-coarse:size-9";
const TEXT_BUTTON = "inline-flex h-7 items-center gap-1.5 rounded-md px-2 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50";

/** Resolves to the words that say why it did not happen, or to null (TaskChatQueuedMessages, QueuedRowActions). */
type Action = () => Promise<string | null>;

function Failure({ words }: { words: string | null }) {
  return words ? <span role="alert" className="px-1 text-(length:--text-micro) text-destructive">{words}</span> : null;
}

/** Fork: what a person can still do with their own message while the agent does not have it yet, in one menu on the
 * message. The test ids are the strip's own: the actions are the same, only their place is the message itself. */
export function TaskChatWaitingMessageActions({ messageId, busy, onSteer, onInterrupt, onMoveUp, onMoveDown, onEdit, onDelete }: {
  messageId: string;
  /** An action on any waiting message is under way. */
  busy: boolean;
  /** The running reply takes this message in. */
  onSteer?: Action;
  /** Ends the running reply, so that this message is answered next. */
  onInterrupt?: Action;
  /** The agent gets this message before the one above it. */
  onMoveUp?: Action;
  /** The agent gets the one below it first. */
  onMoveDown?: Action;
  onEdit?: () => void;
  onDelete?: Action;
}) {
  const [failed, setFailed] = useState<string | null>(null);
  if (!failed && !onSteer && !onInterrupt && !onMoveUp && !onMoveDown && !onEdit && !onDelete) return null;
  const run = (action: Action) => { setFailed(null); void action().then(setFailed); };
  const item = (name: string, label: string, Icon: LucideIcon, onSelect: () => void, variant?: "destructive") =>
    <DropdownMenuItem data-testid={`task-chat-queued-${name}-${messageId}`} variant={variant} disabled={busy} onSelect={onSelect}>
      <Icon className="size-4" aria-hidden />{label}</DropdownMenuItem>;
  return <>
    <Failure words={failed} />
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button type="button" className={MENU_BUTTON} data-testid={`task-chat-waiting-menu-${messageId}`} aria-label="Message actions" disabled={busy}>
          <MoreHorizontal className="size-3.5" aria-hidden />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-72">
        {onSteer ? item("steer", "Send this message into the running reply", CornerDownRight, () => run(onSteer)) : null}
        {onInterrupt ? item("interrupt", "Stop this reply and answer this message now", SendHorizontal, () => run(onInterrupt)) : null}
        {onEdit ? item("edit", "Edit message", Pencil, onEdit) : null}
        {onMoveUp ? item("move-up", "Move earlier", ArrowUp, () => run(onMoveUp)) : null}
        {onMoveDown ? item("move-down", "Move later", ArrowDown, () => run(onMoveDown)) : null}
        {onDelete ? item("discard", "Delete message", Trash2, () => run(onDelete), "destructive") : null}
      </DropdownMenuContent>
    </DropdownMenu>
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
export function TaskChatSendWaitingMessage({ messageId, busy, atOnce, onSend }: { messageId: string; busy: boolean; atOnce: boolean; onSend?: Action }) {
  const [failed, setFailed] = useState<string | null>(null);
  const [overdue, setOverdue] = useState(false);
  const offered = Boolean(onSend);
  useEffect(() => {
    if (!offered) {
      setOverdue(false);
      return;
    }
    setFailed(null);
    const timer = window.setTimeout(() => setOverdue(true), 8_000);
    return () => window.clearTimeout(timer);
  }, [offered]);
  // A newly discovered hold removes the button, not the answer to the press.
  if (!onSend) return <Failure words={failed} />;
  if (!atOnce && !overdue) return null;
  return <>
    <Failure words={failed} />
    <button type="button" className={TEXT_BUTTON} data-testid={`task-chat-queued-interrupt-${messageId}`} aria-label="Send queued messages" disabled={busy}
      onClick={() => { setFailed(null); void onSend().then(setFailed); }}>
      <SendHorizontal className="h-3.5 w-3.5" aria-hidden />{failed ? "Try again" : "Send now"}
    </button>
  </>;
}
