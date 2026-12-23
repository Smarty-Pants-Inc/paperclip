import { and, eq, inArray, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import type { ClientScopes } from "@paperclipai/shared";

/**
 * The kind of sign-in that sent a message in a person's chat with an agent. The comment routes save it on the message
 * when it is sent (issue_comments.sender_credential), from the request's authenticated actor: no request sets it, and
 * nothing raises it later. It is lowered when a sign-in that may not answer changes something in the chat while the
 * message waits (beforeChatChange). A message is written as the person whichever of these sent it, so a check that needs the
 * person's own word reads this mark by its own rule. A message with no mark (another sender, or one from before the mark
 * existed) is nobody's word.
 */
export const MESSAGE_CREDENTIALS = [
  /** The person, in a browser session. */
  "session",
  /** The person, in a Cloud workspace session. */
  "cloud_tenant",
  /** A support login in a Cloud workspace. */
  "cloud_support",
  /** The implicit local board's own person. */
  "local_implicit",
  /** A board key of the person's with full access. */
  "board_key",
  /** A board key limited to some channels or actions. */
  "board_key_limited",
  /** An assistant the person connected (public MCP). */
  "mcp_oauth",
] as const;

export type MessageCredential = (typeof MESSAGE_CREDENTIALS)[number];

/** Whether a board key's scopes limit it to some channels or actions. The company routes refuse such a key. */
export function boardKeyIsLimited(scopes: ClientScopes | null | undefined): boolean {
  if (!scopes) return false;
  return Array.isArray(scopes.channels)
    || (Array.isArray(scopes.actions) && !scopes.actions.some((action) => action.trim() === "*"));
}

/** The mark for a message that this request sends, or null when no person's sign-in sends it. */
export function messageCredentialOf(actor: {
  type?: string | null;
  source?: string | null;
  supportSession?: boolean;
  keyScopes?: ClientScopes | null;
}): MessageCredential | null {
  if (actor.type !== "board") return null;
  switch (actor.source) {
    case "session":
    case "cloud_tenant":
      return actor.supportSession === true ? "cloud_support" : actor.source;
    case "board_key":
      return boardKeyIsLimited(actor.keyScopes) ? "board_key_limited" : "board_key";
    case "local_implicit":
    case "mcp_oauth":
      return actor.source;
    default:
      return null;
  }
}

/**
 * A message's row without its mark, for every answer or export that carries the row. How a person signed in to write a
 * message is theirs; the mark is for the server's own checks.
 */
export function withoutSenderCredential<T extends object>(comment: T): T {
  if (!("senderCredential" in comment)) return comment;
  const visible = { ...comment };
  delete (visible as { senderCredential?: unknown }).senderCredential;
  return visible;
}

const MAY_ANSWER: ReadonlySet<string> = new Set<MessageCredential>([
  "session", "cloud_tenant", "local_implicit", "board_key",
]);

/**
 * Whether this sign-in can speak for the person. A support login is not the person, an assistant connection
 * cannot answer cards or approvals, and the answer routes refuse a limited board key.
 */
export function credentialMayAnswer(credential: string | null | undefined): boolean {
  return Boolean(credential && MAY_ANSWER.has(credential));
}

/**
 * Before a sign-in that may not answer (a support login, a connected assistant) changes something in a person's chat other
 * than by sending a message, every message that still waits there takes that sign-in's mark, and so does the message whose
 * files it changes. Whatever the change is, an edit, a discard, another order, a steer, a file, the turn that comes no
 * longer reads just what the person wrote. The person's own change lowers nothing, and nobody's raises a mark.
 *
 * Called before the change, in a statement of its own: a turn that starts in between is lowered too, and a change that is
 * then refused only asks the person to write again. A message waits until a run that its wake started has begun.
 */
export async function beforeChatChange(
  db: Db,
  actor: Parameters<typeof messageCredentialOf>[0],
  chat: { id: string; companyId: string; conversationUserId?: string | null },
  changedMessageId?: string | null,
): Promise<void> {
  if (!chat.conversationUserId || actor.type !== "board") return;
  const credential = messageCredentialOf(actor);
  if (credentialMayAnswer(credential)) return;
  const waits = sql`not exists (select 1 from ${agentWakeupRequests} join ${heartbeatRuns}
      on ${heartbeatRuns.id} = ${agentWakeupRequests.runId} and ${heartbeatRuns.companyId} = ${agentWakeupRequests.companyId}
    where ${agentWakeupRequests.companyId} = ${chat.companyId} and ${heartbeatRuns.startedAt} is not null
      and ${agentWakeupRequests.idempotencyKey} = 'conversation-comment:' || ${issueComments.id}::text)`;
  await db.update(issueComments).set({ senderCredential: credential }).where(and(
    eq(issueComments.companyId, chat.companyId), eq(issueComments.issueId, chat.id),
    inArray(issueComments.senderCredential, [...MAY_ANSWER]),
    changedMessageId ? or(eq(issueComments.id, changedMessageId), waits) : waits,
  ));
}
