import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRunEvents, heartbeatRuns, type Db, type issues } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { validatePrpEvent } from "../../vendor/paperclip-runner/index.js";
import { nativeSha256 } from "./canonical.js";

const prefix = "pi_session_checkpoint: ";
type Reader = Pick<Db, "select">;
type Checkpoint = {
  state: "none" | "readable" | "opaque" | "unknown";
  provider?: string;
  api?: string;
  model?: string;
  baseUrl?: string;
  reportedByRunId: string;
};

// Keep only the driver's identity fields, never arbitrary notice text or a URL with credentials.
export function piCheckpoint(value: unknown, reportedByRunId: string): Checkpoint {
  const unknown = { state: "unknown" as const, reportedByRunId };
  if (!value || typeof value !== "object") return unknown;
  const { state, provider, api, model, baseUrl } = value as Record<string, unknown>;
  if (state === "none" || state === "readable") {
    if (Object.keys(value).some(key => key !== "state" && key !== "reportedByRunId")) return unknown;
    return { state, reportedByRunId };
  }
  if (state !== "opaque" || typeof provider !== "string" || typeof api !== "string" ||
      typeof model !== "string" || typeof baseUrl !== "string" ||
      ![provider, api, model, baseUrl].every(s => s.length > 0 && s.length <= 1024 && !/\s/.test(s))) return unknown;
  const url = URL.parse(baseUrl);
  if (!url || !["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash) return unknown;
  return { state, provider, api, model, baseUrl, reportedByRunId };
}

type Session = { companyId: string; agentId: string; issueId: string; sessionId: string; runId: string };

/** Resolve only a Pi runner receipt from the last turn. A later turn without a
 * receipt is unknown, not a replay of an earlier (possibly readable) report. */
export async function readPiCheckpoint(db: Reader, input: Session): Promise<Checkpoint | null> {
  const run = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.nativeIssueId, input.issueId),
    eq(heartbeatRuns.nativeSessionId, input.sessionId), eq(heartbeatRuns.driverKind, "pi_rpc"));
  const event = sql`${heartbeatRunEvents.payload}->'prpEvent'`;
  const scope = and(eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
    eq(heartbeatRunEvents.agentId, input.agentId), sql`${heartbeatRunEvents.sourceInstanceId} = ${heartbeatRuns.runnerInstanceId}::text`);
  const [turn] = await db.select({ turnId: sql<string>`${event}->>'turnId'` }).from(heartbeatRuns)
    .innerJoin(heartbeatRunEvents, scope).where(and(run,
      inArray(heartbeatRunEvents.eventType, ["turn.started", "turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled"])))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  if (!turn?.turnId) return null;
  const [row] = await db.select({ receipt: heartbeatRunEvents }).from(heartbeatRuns)
    .innerJoin(heartbeatRunEvents, scope).where(and(run, eq(heartbeatRunEvents.eventType, "provider.notice.recorded"),
      sql`${event}->>'turnId' = ${turn.turnId}`, sql`${event}#>>'{payload,category}' = 'warning'`,
      sql`starts_with(${event}#>>'{payload,summary}', ${prefix})`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const receipt = row?.receipt;
  const unknown: Checkpoint = { state: "unknown", reportedByRunId: input.runId };
  if (!receipt) return unknown;
  const parsed = validatePrpEvent(receipt.payload?.prpEvent);
  if (!parsed.ok) return unknown;
  const e = parsed.event;
  if (e.sourceKind !== "runner" || e.normalizedSessionId !== input.sessionId || e.runId !== input.runId ||
      e.sourceInstanceId !== receipt.sourceInstanceId || e.sourceSeq !== receipt.sourceSeq ||
      e.eventType !== receipt.eventType || e.sourceEventId !== receipt.sourceEventId ||
      e.payload.scope !== "turn" || typeof e.payload.summary !== "string" || nativeSha256(e) !== receipt.sourcePayloadSha256) return unknown;
  try { return piCheckpoint(JSON.parse(e.payload.summary.slice(prefix.length)), input.runId); }
  catch { return unknown; }
}

/** Both the early native publication and heartbeat's goal and late writers
 * use this under the lock that protects the session pointer. */
export async function withPiCheckpoint(db: Reader, input: {
  companyId: string; agentId: string; taskKey: string; lastRunId: string | null;
  sessionParamsJson: Record<string, unknown> | null;
}, previous: Record<string, unknown> | null) {
  const params = input.sessionParamsJson;
  if (!input.lastRunId || typeof params?.sessionId !== "string" || !isUuidLike(params.sessionId)) return params;
  const checkpoint = await readPiCheckpoint(db, { companyId: input.companyId, agentId: input.agentId,
    issueId: input.taskKey, runId: input.lastRunId, sessionId: params.sessionId });
  // A failure before the turn must not replace the saved branch's checkpoint.
  const saved = checkpoint ?? (previous?.sessionId === params.sessionId ? previous.paperclipPiCheckpoint : null);
  return saved ? { ...params, paperclipPiCheckpoint: saved } : params;
}

// Failure settlement already holds the issue lock. Check its generation there,
// then compare the writer in the UPDATE itself: a session can span many turns.
export async function bindRefusedPiSession(
  tx: Pick<Db, "update">,
  run: typeof heartbeatRuns.$inferSelect,
  issue: typeof issues.$inferSelect | undefined,
) {
  if (!issue || issue.companyId !== run.companyId || issue.id !== run.nativeIssueId || !run.nativeSessionId ||
      (issue.conversationAgentId && issue.conversationAgentId !== run.agentId)) return "session_changed";
  if (issue.conversationAgentId && run.contextSnapshot?.conversationSessionGeneration !== issue.conversationSessionGeneration) {
    return "generation_changed";
  }
  const writer = run.runnerProfileJson?.piResumeSourceRunId;
  if (typeof writer !== "string" || !isUuidLike(writer) || writer === run.id) return "writer_unknown";

  const params = agentTaskSessions.sessionParamsJson;
  const mark = { state: "opaque", reportedByRunId: run.id };
  const [bound] = await tx.update(agentTaskSessions).set({
    sessionParamsJson: sql`jsonb_set(${params}, '{paperclipPiCheckpoint}', ${JSON.stringify(mark)}::jsonb)`,
  }).where(and(
    eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId),
    eq(agentTaskSessions.taskKey, issue.id), eq(agentTaskSessions.adapterType, "paperclip_runner"),
    sql`${params}->>'sessionId' = ${run.nativeSessionId}`,
    eq(agentTaskSessions.lastRunId, writer),
    // A legacy row may have no report. Never replace a different report, even if the pointer did not move.
    sql`(${params}->'paperclipPiCheckpoint' is null or ${params}#>>'{paperclipPiCheckpoint,reportedByRunId}' = ${writer})`,
  )).returning({ id: agentTaskSessions.id });
  return bound ? "bound" : "checkpoint_changed";
}
