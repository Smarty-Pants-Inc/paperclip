import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRuns, issueComments, type Db } from "@paperclipai/db";

/** The context keys a kept-session continuation carries (retry-keeps-session.ts, heartbeat/queue.ts). */
const KEPT = "keptSessionContinuation";
const KEPT_PERSON = "keptSessionPerson";

/**
 * Ours. A continuation that keeps the task's Pi session continues ONE person's conversation, so it never delivers another
 * PERSON's message into it: a delivered comment written by a person other than the kept person starts a new session.
 * Everything else is judged as the ordinary resume judges it, no stricter and no looser: the ordinary path
 * (heartbeat/session-preparation.ts:310-320 at 79c279b3) resumes the task's session whatever the delivered messages are,
 * and only a change of the run's person (its person-named credential identity) gives a new one. So a message an agent wrote,
 * and one that cannot be read (deleted, or not on this task), do not affect the keep. With no kept person known, any
 * person's message starts a new session.
 */
export async function keptDeliveryIsOnlyBy(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; person: string | null | undefined; commentIds: readonly string[];
}): Promise<boolean> {
  const ids = [...new Set(input.commentIds)];
  if (ids.length === 0) return true;
  const rows = await db.select({ authorType: issueComments.authorType, authorUserId: issueComments.authorUserId,
    authorAgentId: issueComments.authorAgentId }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), inArray(issueComments.id, ids)));
  const people = rows.filter(row => !row.authorAgentId && row.authorType !== "agent" && row.authorUserId).map(row => row.authorUserId!);
  return people.every(author => Boolean(input.person) && author === input.person);
}

/** The person a kept continuation was decided for: the one it names, else the responsible person of the run it continues. */
export async function keptSessionPerson(db: Pick<Db, "select">, input: { companyId: string; context: Record<string, unknown> })
  : Promise<string | null> {
  const named = input.context[KEPT_PERSON];
  if (typeof named === "string" && named.length > 0) return named;
  const sourceRunId = [input.context.retryOfRunId, input.context.previousRunId].find((id): id is string => typeof id === "string" && id.length > 0);
  if (!sourceRunId) return null;
  const [source] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, sourceRunId))).limit(1);
  return source?.responsibleUserId ?? null;
}

/** Whether a run context carries a kept-session stamp. */
export function keepsSessionStamp(context: Record<string, unknown>): boolean {
  return context[KEPT] === true;
}

/**
 * Turn a kept continuation into a fresh one, keeping every delivery: the keep stamps go, a fresh session is asked for.
 * Returns the context it changed (the same object).
 */
export function dropKeptSession<T extends Record<string, unknown>>(context: T): T {
  delete context[KEPT];
  delete context[KEPT_PERSON];
  (context as Record<string, unknown>).forceFreshSession = true;
  return context;
}
