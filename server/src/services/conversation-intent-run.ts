import { randomUUID } from "node:crypto";
import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import { agents, agentTaskSessions, environmentLeases, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import type { WakeupOptions } from "./heartbeat/run-preparation.js";
import { resolveSessionContinuity } from "./native-runtime/continued-session.js";
import { sandboxPrewarmEnabled } from "./sandbox-prewarm.js";

export const CONVERSATION_INTENT_REASON = "conversation_intent";
export type ConversationIntent = {
  state: "waiting" | "attached" | "expired";
  reservedAt: string;
  deadlineAt: string;
  intentId: string;
};
export type ConversationIntentBinding = {
  companyId: string; issueId: string; agentId: string; userId: string;
  generation: number; taskSessionId: string; normalizedSessionId: string;
  sourceRunId: string; leaseId: string; environmentId: string; providerLeaseId: string;
};
/** In-memory admission capability. JSON wake payloads cannot manufacture one. */
export type ConversationIntentAuthority = Readonly<{
  intent: ConversationIntent;
  binding: ConversationIntentBinding;
}>;
const authorities = new WeakSet<object>();
function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}
export function conversationIntentBudgetMs(): number {
  const value = Number(process.env.PAPERCLIP_INTENT_RUN_BUDGET_MS);
  return Number.isSafeInteger(value) && value > 0 && value <= 90_000 ? value : 90_000;
}
export function readConversationIntent(context: unknown): ConversationIntent | null {
  const intent = record(record(context).conversationIntent);
  return ["waiting", "attached", "expired"].includes(String(intent.state)) &&
    typeof intent.intentId === "string" && typeof intent.reservedAt === "string" && typeof intent.deadlineAt === "string" &&
    Number.isFinite(Date.parse(intent.reservedAt)) && Number.isFinite(Date.parse(intent.deadlineAt))
    ? intent as ConversationIntent : null;
}
export function readConversationIntentBinding(context: unknown): ConversationIntentBinding | null {
  if (!readConversationIntent(context)) return null;
  const binding = record(record(context).conversationIntentBinding);
  return ["companyId", "issueId", "agentId", "userId", "taskSessionId", "normalizedSessionId", "sourceRunId", "leaseId", "environmentId", "providerLeaseId"]
    .every(key => typeof binding[key] === "string" && binding[key] !== "") && Number.isInteger(binding.generation)
    ? binding as ConversationIntentBinding : null;
}
export function isConversationIntentAuthority(value: unknown): value is ConversationIntentAuthority {
  return sandboxPrewarmEnabled() && typeof value === "object" && value !== null && authorities.has(value);
}

/** Pure DB eligibility, repeated under the queue's issue lock. No provider I/O. */
export async function conversationIntentBindingCurrent(db: Db, binding: ConversationIntentBinding,
  issue: typeof issues.$inferSelect): Promise<boolean> {
  if (issue.companyId !== binding.companyId || issue.id !== binding.issueId ||
      issue.conversationUserId !== binding.userId || issue.conversationAgentId !== binding.agentId ||
      issue.assigneeAgentId !== binding.agentId || issue.conversationSessionGeneration !== binding.generation ||
      ["done", "cancelled"].includes(issue.status)) return false;
  const [agent] = await db.select().from(agents).where(and(eq(agents.id, binding.agentId), eq(agents.companyId, binding.companyId)));
  if (!agent || agent.adapterType !== "paperclip_runner" || agent.adapterConfig.provider !== "pi_rpc" ||
      resolveSessionContinuity("pi_rpc", agent.adapterConfig.sessionContinuity) !== "continuous" ||
      ["paused", "terminated", "pending_approval"].includes(agent.status)) return false;
  const [session] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.id, binding.taskSessionId),
    eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
    eq(agentTaskSessions.taskKey, binding.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner")));
  if (!session || record(session.sessionParamsJson).sessionId !== binding.normalizedSessionId) return false;
  const [source] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, binding.sourceRunId),
    eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId)));
  const checkpoint = record(record(source?.runnerProfileJson).sessionCheckpoint);
  if (!source || source.nativeIssueId !== binding.issueId || source.nativeSessionId !== binding.normalizedSessionId ||
      !["succeeded", "cancelled"].includes(source.status) ||
      source.contextSnapshot?.conversationSessionGeneration !== binding.generation ||
      record(checkpoint.identity).sessionId !== binding.normalizedSessionId || !checkpoint.providerSessionId || checkpoint.activeTurnId) return false;
  const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.id, binding.leaseId),
    eq(environmentLeases.companyId, binding.companyId), eq(environmentLeases.issueId, binding.issueId)));
  return Boolean(lease && ["released", "retained"].includes(lease.status) && lease.leasePolicy === "reuse_by_environment" &&
    lease.environmentId === binding.environmentId && lease.providerLeaseId === binding.providerLeaseId &&
    lease.metadata?.agentId === binding.agentId && record(lease.metadata?.remoteExecutionTermination).state === "stopped");
}

/** The authenticated wake route is the only caller. Admission still owns all normal gates. */
export async function requestConversationIntentRun(input: {
  db: Db; companyId: string; issueId: string; userId: string;
  wakeup: (agentId: string, options: WakeupOptions) => Promise<unknown>;
}): Promise<{ outcome: "skipped"; reason: string } | { outcome: "admitted"; runId: string }> {
  if (!sandboxPrewarmEnabled()) return { outcome: "skipped", reason: "disabled" };
  const [issue] = await input.db.select().from(issues).where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId)));
  if (!issue || issue.conversationUserId !== input.userId || !issue.conversationAgentId ||
      issue.assigneeAgentId !== issue.conversationAgentId) return { outcome: "skipped", reason: "conversation_not_owned" };
  // Repeats adopt the durable owner, including across service instances. They
  // do not mint a new budget and never become deferred speculative work.
  const [live] = await input.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
    or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`))).limit(1);
  if (live) return { outcome: "skipped", reason: "live_run" };
  const [session] = await input.db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.companyId),
    eq(agentTaskSessions.agentId, issue.conversationAgentId), eq(agentTaskSessions.taskKey, issue.id), eq(agentTaskSessions.adapterType, "paperclip_runner")));
  const sessionId = record(session?.sessionParamsJson).sessionId;
  const [lease] = await input.db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.issueId, issue.id), sql`${environmentLeases.metadata}->>'agentId' = ${issue.conversationAgentId}`))
    .orderBy(desc(environmentLeases.lastUsedAt), desc(environmentLeases.createdAt)).limit(1);
  if (!session?.lastRunId || typeof sessionId !== "string" || !lease?.providerLeaseId || !lease.environmentId) return { outcome: "skipped", reason: "no_saved_session" };
  const binding: ConversationIntentBinding = { companyId: input.companyId, issueId: issue.id, agentId: issue.conversationAgentId,
    userId: issue.conversationUserId!, generation: issue.conversationSessionGeneration, taskSessionId: session.id,
    normalizedSessionId: sessionId, sourceRunId: session.lastRunId, leaseId: lease.id, environmentId: lease.environmentId,
    providerLeaseId: lease.providerLeaseId };
  if (!await conversationIntentBindingCurrent(input.db, binding, issue)) return { outcome: "skipped", reason: "ineligible_session" };
  const now = Date.now();
  const authority: ConversationIntentAuthority = Object.freeze({ binding: Object.freeze(binding), intent: Object.freeze({
    state: "waiting", intentId: randomUUID(), reservedAt: new Date(now).toISOString(), deadlineAt: new Date(now + conversationIntentBudgetMs()).toISOString(),
  }) });
  authorities.add(authority);
  const result = record(await input.wakeup(binding.agentId, { conversationIntentAuthority: authority,
    source: "on_demand", triggerDetail: "system", reason: CONVERSATION_INTENT_REASON,
    requestedByActorType: "user", requestedByActorId: binding.userId, allowRunCoalescing: false,
    payload: { issueId: issue.id }, contextSnapshot: { issueId: issue.id, taskId: issue.id },
  }));
  return typeof result.id === "string" ? { outcome: "admitted", runId: result.id } : { outcome: "skipped", reason: "not_admitted" };
}
