import { and, desc, eq, ne, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRuns, toolConnections, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { piCheckpoint, readPiCheckpoint } from "./native-runtime/pi-checkpoint.js";

export const PI_NEW_SESSION_NOTICE =
  "Switching starts a new session. It gets a summary of the conversation (up to 24 KB), not earlier tool results or files.";
export const PI_NEW_SESSION_REASON =
  "The selected model or connection cannot reuse the saved summary. This session got a summary of the conversation (up to 24 KB), not earlier tool results or files.";

type Destination = { connectionId: string | null; model: string | null };
type CarryState = Destination & { bound: boolean };
const readable: CarryState = { bound: false, connectionId: null, model: null };
const refused: CarryState = { bound: true, connectionId: null, model: null };

function bare(model: string | null) {
  return model?.replace(/^paperclip\//, "") || null;
}

/** This tests readability only. Eligibility and permission to resume are separate gates. */
export function piCheckpointAllowsCarry(state: CarryState, destination: Destination): boolean {
  return !state.bound || (!!state.connectionId && !!state.model &&
    state.connectionId === destination.connectionId && state.model === bare(destination.model));
}

/** List callers read once before grouping the eligible rows. Dispatch can pass
 * its locked-in pointer and the actual checkpoint source, not the last attempt. */
export async function piSessionCarryState(db: Db, input: {
  companyId: string; agentId: string; issueId: string;
  sessionParamsJson?: Record<string, unknown> | null;
  sourceRunId?: string | null; currentRunId?: string;
}): Promise<CarryState> {
  const { companyId, agentId, issueId, sourceRunId } = input;
  const params = input.sessionParamsJson !== undefined ? input.sessionParamsJson
    : (await db.select({ params: agentTaskSessions.sessionParamsJson }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, issueId))).limit(1))[0]?.params;
  const sessionId = params?.sessionId;
  if (typeof sessionId !== "string" || !isUuidLike(sessionId)) return readable;
  const saved = parseObject(params?.paperclipPiCheckpoint);
  const reported = typeof saved.reportedByRunId === "string" && isUuidLike(saved.reportedByRunId)
    ? piCheckpoint(saved, saved.reportedByRunId) : null;
  // A resume refusal gives us a positive stop but no verified destination.
  if (saved.state === "opaque" && reported?.state !== "opaque") return refused;
  const checkpoint = sourceRunId && sourceRunId !== reported?.reportedByRunId
    ? await readPiCheckpoint(db, { companyId, agentId, issueId, sessionId, runId: sourceRunId }) : reported;
  if (checkpoint?.state === "readable" || checkpoint?.state === "none") return readable;

  // Before selection snapshots existed, the run kept its actual connection
  // attribution. That connection's routing is immutable across reconnects.
  const connectionId = sql<string | null>`coalesce(${heartbeatRuns.contextSnapshot}#>>'{aiSelection,connectionId}',
    ${heartbeatRuns.contextSnapshot}#>>'{aiConnection,connectionId}')`;
  const model = sql<string | null>`coalesce(${heartbeatRuns.contextSnapshot}#>>'{aiSelection,model}',
    ${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,model}')`;
  const opaque = checkpoint?.state === "opaque";
  const [writer] = await db.select({ connectionId, model }).from(heartbeatRuns)
    .leftJoin(toolConnections, and(eq(toolConnections.companyId, companyId), sql`${toolConnections.id}::text = ${connectionId}`))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId),
      input.currentRunId ? ne(heartbeatRuns.id, input.currentRunId) : undefined,
      opaque ? eq(heartbeatRuns.id, checkpoint.reportedByRunId)
        : sql`coalesce(${heartbeatRuns.contextSnapshot}#>>'{aiSelection,protocol}',
            ${toolConnections.config}#>>'{ai,routing,protocol}') = 'responses'`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!writer) return opaque ? refused : readable;
  const writerModel = bare(writer.model);
  if (opaque && checkpoint.model !== writerModel) return refused;
  return { bound: true, connectionId: writer.connectionId, model: writerModel };
}
