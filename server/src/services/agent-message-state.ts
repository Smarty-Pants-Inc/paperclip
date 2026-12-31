import { and, eq, isNotNull, sql, type SQL } from "drizzle-orm";
import { agentMessages as messages, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";

export type AgentMessage = typeof messages.$inferSelect;
export const nextMessageCheck = () => new Date(Date.now() + 30_000);

/** How far the sender of a returned request has heard of it. It lies beside the task's old state and leaves that alone. */
export type ReturnNews = {
  /** The sender's turn that was given it: in the answer to his own call, or while it ran. */
  turn?: string;
  /** The word on the sender's task, whose it is, and how many starts it has had. */
  commentId?: string; issueId?: string; agentId?: string; starts?: number;
  /** Agents who were started for it three times and never read it. */
  passedOver?: string[];
  /** Since when a pause holds it up. */
  pausedSince?: string;
};
export const returnNews = (message: Pick<AgentMessage, "previous">) => (message.previous?.news ?? {}) as ReturnNews;
export const withReturnNews = (news: ReturnNews): SQL<Record<string, unknown>> =>
  sql`coalesce(${messages.previous}, '{}'::jsonb) || jsonb_build_object('news', ${JSON.stringify(news)}::jsonb)`;

// No sender-side work while the target task is locked.
export async function returnAgentMessage(tx: Pick<Db, "update">, commentId: string, reason: string) {
  await tx.update(messages).set({ state: "returned", reason, dueAt: new Date() })
    .where(and(eq(messages.commentId, commentId), eq(messages.state, "waiting")));
}

/**
 * The sender reads the refusal in the answer to his own call, so nobody tells him a second time. It stays due until that turn
 * has ended well. A caller without a turn has read it, and there is no turn that could die with it.
 */
export async function refusalReadInCall(db: Pick<Db, "update">, { commentId, senderRunId }: AgentMessage) {
  await db.update(messages).set(senderRunId ? { previous: withReturnNews({ turn: senderRunId }) } : { dueAt: null }).where(and(
    eq(messages.commentId, commentId), eq(messages.state, "returned"), isNotNull(messages.dueAt), sql`${messages.previous}->'news' is null`,
    // A later repeat of the same call comes from another turn, which this row doesn't know.
    senderRunId ? sql`exists (select 1 from ${heartbeatRuns} reading where reading.id = ${senderRunId}::uuid and reading.status = 'running'
      and not exists (select 1 from ${nativeRunResults} accepted where accepted.run_id = reading.id and accepted.schema_status = 'accepted'))` : undefined));
}

// A failed run counts once. Clearing runId fences duplicate end reports.
export async function failAgentMessageStart(tx: Pick<Db, "update">, commentId: string, runId: string | null) {
  await tx.update(messages).set({ runId: null, tries: sql`${messages.tries} + 1`,
    state: sql`case when ${messages.tries} >= 2 then 'returned' else 'waiting' end`,
    reason: sql`case when ${messages.tries} >= 2 then 'starts_failed' else 'start_failed' end`,
    dueAt: sql`case when ${messages.tries} >= 2 then now() else now() + interval '30 seconds' end`,
  }).where(and(eq(messages.commentId, commentId), eq(messages.state, "waiting"),
    sql`${messages.runId} is not distinct from ${runId}::uuid`));
}
