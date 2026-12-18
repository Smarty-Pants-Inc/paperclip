import { and, eq, inArray } from "drizzle-orm";
import { chatConversations, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { hasRecordedUserStopRequest } from "../acknowledged-native-stop.js";
import { nativeSessionUntouchedByRun } from "../fresh-continuation-fallback.js";
import { recordedUserStop } from "../run-cancellation.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

const UNFINISHED_STATUSES = ["failed", "timed_out", "interrupted", "cancelled"];

/**
 * A person's message that continues a stopped native run starts the task's session fresh (the run it continues is
 * unverified), except here: the stopped run failed only on a controller's lease or hand-over before any provider
 * work (`nativeSessionUntouchedByRun`), so nothing ran in the task's saved session and the message resumes it, as the
 * automatic Retry and the system continuations do. Never when:
 *  - a person stopped that run (a Stop before the message is new direction, and the stopped work is unverified);
 *  - the run left ANY provider-work event (a session or harness opening, a turn, a tool or item, a provider call):
 *    the event proof is stricter than the attempt outcome, which counts only accepted turns;
 *  - the task is bound to an external chat (its message continues in a fresh session as the person who wrote it).
 * The caller holds the issue lock and has already authenticated the person's message.
 */
export async function personMessageKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; adapterType: string; sourceRunId: string;
}): Promise<boolean> {
  if (input.adapterType !== "paperclip_runner") return false;
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  if (!source || !UNFINISHED_STATUSES.includes(source.status) || (source.nativeIssueId ?? source.issueId) !== input.issueId) return false;
  if (recordedUserStop(source) || hasRecordedUserStopRequest(source)) return false;
  if (!await nativeSessionUntouchedByRun(tx, source)) return false;
  const [work] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, source.id),
    inArray(heartbeatRunEvents.eventType, [...PROVIDER_WORK_EVENT_TYPES]))).limit(1);
  if (work) return false;
  const [connected] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, input.companyId), eq(chatConversations.issueId, input.issueId))).limit(1);
  return !connected;
}
