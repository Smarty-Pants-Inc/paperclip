import { and, eq, inArray, ne, or } from "drizzle-orm";
import { companyMemberships, connectionGrants, heartbeatRuns, issueComments, issues, personalCredentialHolders, runIdentityContexts, type Db } from "@paperclipai/db";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";
import { HttpError } from "../errors.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { peopleWhoEverHeldPersonalCredentials } from "./managed-ai-session-personal-use.js";

/**
 * Fork: which messages join a running turn. Another person's message joins when nobody else whom the turn or its conversation
 * worked for ever held a sign-in of their own (a personal AI account is one). Otherwise a run of its own answers it after this turn.
 * The writer's own sign-ins are no reason to wait, nor is a connection of the company. An agent's message brings no person.
 * Nor, for a writer on the server's list PAPERCLIP_JOINED_TURN_USER_IDS, are the sign-ins of the others on it.
 */
export class AnsweredAfterThisTurnError extends HttpError {
  constructor() { super(409, "This message is answered after the current turn.", { code: "queued_comment_answered_after_turn" }); }
}

/** Accounts whose sign-ins hold back no message of each other. Read once, when the server starts: no page and no agent changes it. */
const joinEachOther: ReadonlySet<string> = new Set((process.env.PAPERCLIP_JOINED_TURN_USER_IDS ?? "").split(/[\s,]+/).filter(Boolean));

type Reads = Pick<Db, "select">;
type RunningTurn = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "nativeSessionId">;

/** Everyone each of these runs worked for, a joined message's author included. A run that names nobody has an empty set. */
async function peopleOfRuns(db: Reads, companyId: string, which: ReturnType<typeof and>): Promise<Map<string, Set<string>>> {
  const runs = await db.select({ id: heartbeatRuns.id, person: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), which));
  const people = new Map(runs.map(run => [run.id, new Set(run.person ? [run.person] : [])]));
  // A message that was turned away before it was sent has brought nobody.
  const joined = runs.length ? await db.select({ run: runIdentityContexts.runId, person: runIdentityContexts.responsibleUserId }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, companyId), inArray(runIdentityContexts.runId, [...people.keys()]), ne(runIdentityContexts.status, "rejected"))) : [];
  for (const { run, person } of joined) if (person) people.get(run)!.add(person);
  return people;
}

/** Everyone who is a member of the company, or ever held a sign-in there. */
async function peopleOfCompany(db: Reads, companyId: string): Promise<string[]> {
  const members = await db.select({ person: companyMemberships.principalId }).from(companyMemberships)
    .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user")));
  const holders = await db.select({ person: personalCredentialHolders.userId }).from(personalCredentialHolders).where(eq(personalCredentialHolders.companyId, companyId));
  const owners = await db.select({ person: connectionGrants.subjectUserId }).from(connectionGrants).where(eq(connectionGrants.companyId, companyId));
  return [...members, ...holders, ...owners].flatMap(row => row.person ? [row.person] : []);
}

/** Whether a message of `person` is answered after the running turn instead of in it. */
export async function answeredAfterThisTurn(db: Reads, run: RunningTurn, issueId: string, person: string | null | undefined): Promise<boolean> {
  if (!person) return false;
  const own = (await peopleOfRuns(db, run.companyId, eq(heartbeatRuns.id, run.id))).get(run.id);
  // The turn is the writer's alone: whether it could go on with the conversation before it was asked when it opened.
  if (own?.size === 1 && own.has(person)) return false;
  // Until the turn's conversation is known, every run of this agent on the task can belong to it.
  const conversation = await peopleOfRuns(db, run.companyId, and(eq(heartbeatRuns.agentId, run.agentId), or(eq(heartbeatRuns.id, run.id),
    run.nativeSessionId ? eq(heartbeatRuns.nativeSessionId, run.nativeSessionId) : eq(boundRunIssueIdSql(), issueId))));
  const known = [...conversation.values()].flatMap(people => [...people]);
  // Where a run names nobody, it can have worked for anybody in the company.
  const everybody = !conversation.size || [...conversation.values()].some(people => !people.size) ? await peopleOfCompany(db, run.companyId) : [];
  const others = [...new Set([...known, ...everybody])].filter(other => other !== person && !(joinEachOther.has(person) && joinEachOther.has(other)));
  return others.length > 0 && (await peopleWhoEverHeldPersonalCredentials(db as unknown as Db, run.companyId, others)).size > 0;
}

type Author = { authorUserId?: string | null; authorAgentId?: string | null; authorType?: string | null };
/** The person whose message it is. An agent's message works for the run's person and brings nobody. */
export const personOfMessage = (message: Author | undefined) => message && !(message.authorType === "agent" && message.authorAgentId) ? message.authorUserId ?? null : null;

const authorOf = { id: issueComments.id, authorUserId: issueComments.authorUserId, authorAgentId: issueComments.authorAgentId, authorType: issueComments.authorType };

async function waiting<T extends Author>(db: Reads, run: RunningTurn, issueId: string, messages: T[]): Promise<T[]> {
  const waits = new Map<string, boolean>();
  for (const person of messages.map(personOfMessage)) if (person && !waits.has(person)) waits.set(person, await answeredAfterThisTurn(db, run, issueId, person));
  return messages.filter(message => waits.get(personOfMessage(message) ?? ""));
}

/** The saved messages among `ids` that are answered after the running turn. */
export async function messagesAnsweredAfterThisTurn(db: Reads, run: RunningTurn, issueId: string, ids: string[]): Promise<Set<string>> {
  if (!ids.length) return new Set();
  const messages = await db.select(authorOf).from(issueComments)
    .where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids)));
  return new Set((await waiting(db, run, issueId, messages)).map(message => message.id));
}

/** Marks the queue's messages that are answered after the running turn: the page says that they wait for the next run, and offers no Steer. */
export async function markAnsweredAfterTurn(db: Reads, task: { id: string; companyId: string }, activeRunId: string, queue: Pick<IssueQueuedCommentQueue, "entries">) {
  const entries = queue.entries.filter(entry => !entry.steeringPending);
  if (!entries.length) return;
  const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeSessionId: heartbeatRuns.nativeSessionId })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, activeRunId), eq(heartbeatRuns.companyId, task.companyId)));
  if (!run) return;
  const held = new Set(await waiting(db, run, task.id, entries.map(entry => entry.comment)));
  for (const entry of entries) if (held.has(entry.comment)) entry.automaticHold = "behind_held";
}

/**
 * Whether this saved comment may go into what the task's agent works on now. A message that brings no person may. Without a turn a
 * person's message waits: nothing else asks on this way in.
 */
export async function commentJoinsRunningTurn(db: Reads, comment: { companyId: string; issueId: string; commentId: string }): Promise<boolean> {
  const [message] = await db.select(authorOf).from(issueComments)
    .where(and(eq(issueComments.id, comment.commentId), eq(issueComments.companyId, comment.companyId), eq(issueComments.issueId, comment.issueId)));
  const person = personOfMessage(message);
  if (!person) return true;
  const [task] = await db.select({ runId: issues.executionRunId }).from(issues).where(and(eq(issues.id, comment.issueId), eq(issues.companyId, comment.companyId)));
  const [run] = task?.runId ? await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeSessionId: heartbeatRuns.nativeSessionId })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, task.runId), eq(heartbeatRuns.companyId, comment.companyId))) : [];
  return run !== undefined && !await answeredAfterThisTurn(db, run, comment.issueId, person);
}
