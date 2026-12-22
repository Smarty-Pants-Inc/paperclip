import { useEffect, useState } from "react";
import { CornerDownRight, Pencil, SendHorizontal, Trash2, type LucideIcon } from "lucide-react";

const ICON_BUTTON = "inline-flex h-7 w-7 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50";
const TEXT_BUTTON = "inline-flex h-7 items-center gap-1.5 rounded-md px-2 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50";

type Action = () => Promise<unknown>;

/** Fork: what a person can still do with their own message while the agent does not have it yet. The test ids are the
 * tray's own: the actions are the same, only their place is the message itself. */
export function TaskChatWaitingMessageActions({ messageId, onSteer, onInterrupt, onEdit, onDelete }: {
  messageId: string;
  /** The running reply takes this message in. */
  onSteer?: Action;
  /** Ends the running reply, so that this message is answered next. */
  onInterrupt?: Action;
  onEdit?: () => void;
  onDelete?: Action;
}) {
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState<string | null>(null);
  if (!onSteer && !onInterrupt && !onEdit && !onDelete) return null;
  const run = (action: Action, failure: string) => {
    setBusy(true); setFailed(null);
    action().catch(() => setFailed(failure)).finally(() => setBusy(false));
  };
  const button = (name: string, label: string, Icon: LucideIcon, onClick: () => void) => <button type="button" className={ICON_BUTTON}
    data-testid={`task-chat-queued-${name}-${messageId}`} title={label} aria-label={label} disabled={busy} onClick={onClick}><Icon className="h-3.5 w-3.5" aria-hidden /></button>;
  return <>
    {failed ? <span role="alert" className="px-1 text-(length:--text-micro) text-destructive">{failed}</span> : null}
    {onSteer ? button("steer", "Send this message into the running reply", CornerDownRight, () => run(onSteer, "Couldn’t send it into this reply. It is still next.")) : null}
    {onInterrupt ? button("interrupt", "Stop this reply and answer this message now", SendHorizontal, () => run(onInterrupt, "Couldn’t stop the reply. Your message is still next.")) : null}
    {onEdit ? button("edit", "Edit message", Pencil, onEdit) : null}
    {onDelete ? button("discard", "Delete message", Trash2, () => run(onDelete, "Couldn’t delete. The agent may have it already.")) : null}
  </>;
}

/** Fork: nothing runs and the message waits for the person, so the way on is always on screen: after Stop at once, otherwise
 * only when the message has not gone out by itself, as it does within moments between two replies. */
export function TaskChatSendWaitingMessage({ messageId, atOnce, onSend }: { messageId: string; atOnce: boolean; onSend: Action }) {
  const [state, setState] = useState<"idle" | "busy" | "failed">("idle");
  const [overdue, setOverdue] = useState(false);
  useEffect(() => {
    const timer = window.setTimeout(() => setOverdue(true), 8_000);
    return () => window.clearTimeout(timer);
  }, []);
  if (!atOnce && !overdue) return null;
  return <>
    {state === "failed" ? <span role="alert" className="px-1 text-(length:--text-micro) text-destructive">Couldn’t send. Your message is saved.</span> : null}
    <button type="button" className={TEXT_BUTTON} data-testid={`task-chat-queued-interrupt-${messageId}`} aria-label="Send queued messages" disabled={state === "busy"}
      onClick={() => { setState("busy"); onSend().then(() => setState("idle"), () => setState("failed")); }}>
      <SendHorizontal className="h-3.5 w-3.5" aria-hidden />{state === "failed" ? "Try again" : "Send now"}
    </button>
  </>;
}
