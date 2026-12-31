import { sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import type { ClientScopes } from "@paperclipai/shared";

/**
 * The kind of sign-in that sent a message in a person's chat with an agent. The comment routes save it on the message
 * when it is sent (issue_comments.sender_credential), from the request's authenticated actor: no request sets it, and
 * nothing raises it later. It ends when somebody who may not answer for the person changes something in the chat
 * (beforeChatChange, beforeCardDecision) or, by a support session, anything at all (beforeChangeUnderTheirName), and when the
 * turn that had the message is stopped or paused (beforeTurnStops). A message is written as the person whichever of these sent
 * it, so a check that needs the person's own word reads this mark by its own rule. A message with no mark (another sender, or one
 * from before the mark existed) is nobody's word.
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

/** The bare form, with no version named: a check that names one would pass over a real id that has another. */
const isUuid = (id: string) => /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(id);

/** What a mark says once the turn that had its message was stopped or paused. */
const STOPPED = ":stopped";

/** Whether this message's right ended because its turn was stopped or paused. */
export function endedByStop(credential: string | null | undefined): boolean {
  return Boolean(credential?.endsWith(STOPPED));
}

/**
 * From now on none of these messages can answer for the person. Each keeps its own mark, with `:changed` or `:stopped` behind
 * it, so it still says who sent it. Nobody raises a mark again, and what the person writes afterwards counts. It is not asked which
 * message is meant or still waits: a message can wait again after it had a turn, alone or in one request with others.
 *
 * Called before the change itself: a turn that starts in between is covered too, and a change that is then refused only asks
 * the person to write again. The rows are locked in one order, so two such changes at once cannot block each other.
 */
async function endMarks(db: Db, companyIds: string[], messages: SQL, why = ":changed"): Promise<void> {
  // Company ids are UUIDs. Any other text names no company, so no message has a mark to end, and the database would refuse it.
  if (!companyIds.some(isUuid)) return;
  await db.execute(sql`
    with held as (
      select message.id from issue_comments message
        join issues chat on chat.id = message.issue_id and chat.company_id = message.company_id
        where message.company_id = any(${sql.param(companyIds)}::uuid[]) and ${messages}
          and message.sender_credential = any(${sql.param([...MAY_ANSWER])}::text[])
        order by message.id for update of message
    )
    update issue_comments message set sender_credential = message.sender_credential || ${why}::text
      from held where message.id = held.id and message.company_id = any(${sql.param(companyIds)}::uuid[])`);
}

/**
 * Before a support session, which works under the person's own name, writes anything at all, or a plugin decides an approval
 * under that name: no message in the person's chats in these companies can answer for them any more.
 */
export async function beforeChangeUnderTheirName(db: Db, userId: string, companyIds: string[]): Promise<void> {
  if (companyIds.length > 0) await endMarks(db, companyIds, sql`chat.conversation_user_id = ${userId}`);
}

/**
 * Before a sign-in that may not answer (a connected assistant; a support session's writes all end the marks already) changes
 * something in a person's chat other than by sending a message, or something on a run of it. Whatever the change is, an edit,
 * a discard, another order, a steer, a file, a Stop, no turn that has begun or is still to come reads just what the person
 * wrote. The person's own change ends no mark.
 */
export async function beforeChatChange(
  db: Db,
  actor: Parameters<typeof messageCredentialOf>[0],
  chat: { id: string; companyId: string },
): Promise<void> {
  if (actor.type === "board" && !credentialMayAnswer(messageCredentialOf(actor))) await endMarks(db, [chat.companyId], sql`chat.id = ${chat.id}::uuid`);
}

/**
 * Before a Stop or a Pause reaches these runs, whoever pressed it: no message that one of them had can answer for the person any
 * more. The press counts and not what becomes of it: when the interrupt fails, the run's own mark of the Stop goes away again
 * while the turn may still run. A message that waits behind the turn keeps its right, and what the person writes afterwards counts.
 * Not called when the person sends a waiting message at once: that is no Stop, and the new turn takes over what the old one had.
 */
export async function beforeTurnStops(db: Db, companyId: string, runIds: string[]): Promise<void> {
  if (!isUuid(companyId) || !runIds.some(isUuid)) return;
  const ids = sql`any(${sql.param(runIds.filter(isUuid))}::uuid[])`;
  // What the turn began with, what joined it and what was steered in, by each record that names it.
  const rows = await db.execute(sql`
    select jsonb_build_array(run.context_snapshot -> 'wakeCommentId', run.context_snapshot -> 'wakeCommentIds',
        run.context_snapshot -> 'carriedQuestionCommentIds', run.context_snapshot #> '{firstTurnQueuedInput,commentIds}',
        run.result_json -> 'queuedSteeringAcknowledgements') as had
      from heartbeat_runs run where run.company_id = ${companyId}::uuid and run.id = ${ids}
    union all select jsonb_build_array(identity.message_id)
      from run_identity_contexts identity where identity.company_id = ${companyId}::uuid and identity.run_id = ${ids}
    union all select jsonb_build_array(wake.payload -> 'commentId')
      from agent_wakeup_requests wake where wake.company_id = ${companyId}::uuid and wake.run_id = ${ids}`) as unknown as Array<{ had: unknown[] }>;
  const named = (value: unknown): string[] => typeof value === "string" ? [value]
    : Array.isArray(value) ? value.flatMap(named) : value && typeof value === "object" ? Object.keys(value) : [];
  const messages = [...new Set(rows.flatMap(({ had }) => named(had)))].filter(isUuid);
  if (messages.length) await endMarks(db, [companyId], sql`message.id = any(${sql.param(messages)}::uuid[])`, STOPPED);
}

const signIns = new WeakMap<object, MessageCredential>();

/**
 * The actor of a decision, with the sign-in of the request behind it. It travels beside the object and not in it: no log, record
 * or answer that takes the actor says how the person signed in. A copy of the object has no sign-in, and so may not answer.
 */
export function signedBy<T extends object>(request: Parameters<typeof messageCredentialOf>[0], actor: T): T {
  const credential = messageCredentialOf(request);
  if (credential) signIns.set(actor, credential);
  return actor;
}

/**
 * Before a card is decided under a person's name: the turn that runs can take the answer, or read the outcome and its reason,
 * as the person's. It is theirs only with a sign-in that may answer: the one its actor was signed by, unless the caller names
 * it. A caller that knows no more than the person's id (a voice call, a chat channel, a plugin) has none. An agent's own
 * answer ends no mark. A card can stand on another task than the chat: then the person's chat with the agent that asked there is
 * the one whose turn goes by the answer.
 */
export async function beforeCardDecision(
  db: Db,
  actor: { userId?: string | null; agentId?: string | null },
  task: { id: string; companyId: string },
  credential: string | null | undefined = signIns.get(actor),
): Promise<void> {
  if (!actor.userId || actor.agentId || credentialMayAnswer(credential)) return;
  await endMarks(db, [task.companyId], sql`(chat.id = ${task.id}::uuid or (chat.conversation_user_id = ${actor.userId} and exists (
    select 1 from issue_thread_interactions card where card.company_id = chat.company_id and card.issue_id = ${task.id}::uuid
      and card.status = 'pending' and card.created_by_agent_id = chat.conversation_agent_id)))`);
}

/**
 * Before a full board key takes something back, decides something or changes the chat under the person's name. Such a key may
 * answer the person's own cards here, so the messages keep that right and take the key's mark. An act over a link reaches
 * another company and counts only the person signed in: their newer "Stop" may be what the key takes away. `chatId` names the
 * one chat that is changed; without it, all chats of the person in these companies.
 */
export async function beforeKeyChange(db: Db, companyIds: string[], scope: { chatId: string } | { userId: string }): Promise<void> {
  if (!companyIds.some(isUuid)) return;
  const chats = "chatId" in scope ? sql`chat.id = ${scope.chatId}::uuid` : sql`chat.conversation_user_id = ${scope.userId}`;
  await db.execute(sql`
    with held as (
      select message.id from issue_comments message
        join issues chat on chat.id = message.issue_id and chat.company_id = message.company_id
        where message.company_id = any(${sql.param(companyIds)}::uuid[]) and ${chats} and message.sender_credential in ('session', 'cloud_tenant')
        order by message.id for update of message
    )
    update issue_comments message set sender_credential = 'board_key'
      from held where message.id = held.id and message.company_id = any(${sql.param(companyIds)}::uuid[])`);
}

/**
 * Before a change of a person's chat that no route under /issues/:id makes, where the gate already asks: a file or a work product
 * there is added, changed or taken away. The person's own change ends nothing.
 */
export async function beforeChatPartChange(
  db: Db,
  actor: Parameters<typeof messageCredentialOf>[0],
  task: { id: string; companyId: string; conversationUserId: string | null },
): Promise<void> {
  if (!task.conversationUserId) return;
  if (messageCredentialOf(actor) === "board_key") await beforeKeyChange(db, [task.companyId], { chatId: task.id });
  else await beforeChatChange(db, actor, task);
}

/**
 * Whether the person sent the message themself, signed in: the saved form of `isSignedInPerson`
 * (routes/primary-agent-listing.ts). An act over a primary agent link counts no other message, as it reaches another
 * company, which a key, an assistant or a support login for this one does not. A mark that has ended (`:changed`, `:stopped`) is
 * neither of these two.
 */
export function credentialIsSignedInPerson(credential: string | null | undefined): boolean {
  return credential === "session" || credential === "cloud_tenant";
}

/**
 * The mark of a message after its text or its files were changed by this sign-in. A mark that has ended stays as it is, and the
 * person's own change leaves theirs, whichever of their own sign-ins made it. A full board key's change lowers a signed-in
 * person's mark to the key's: it may still answer cards here, and it starts no act over a link. Any other change leaves nobody's word.
 */
export function markAfterChange(mark: string | null, by: string | null | undefined): string | null {
  if (!mark || mark.includes(":") || mark === by) return mark;
  if (credentialIsSignedInPerson(by) && (credentialIsSignedInPerson(mark) || mark === "board_key")) return mark;
  if (by === "board_key" && credentialIsSignedInPerson(mark)) return "board_key";
  return null;
}
