import { and, eq, sql } from "drizzle-orm";
import { agentMessages as messages, type Db } from "@paperclipai/db";

export type AgentMessage = typeof messages.$inferSelect;
export const nextMessageCheck = () => new Date(Date.now() + 30_000);

// No sender-side work while the target task is locked.
export async function returnAgentMessage(tx: Pick<Db, "update">, commentId: string, reason: string) {
  await tx.update(messages).set({ state: "returned", reason, dueAt: new Date() })
    .where(and(eq(messages.commentId, commentId), eq(messages.state, "waiting")));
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
