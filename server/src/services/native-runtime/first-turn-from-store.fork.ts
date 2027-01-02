// A cut first turn has a provider identity, but no Runner save. Import only its
// sealed conversation. The old controller, files, tool requests and grants do not move.
import { dirname } from "node:path/posix";
import { and, eq, gt, inArray, isNull, notInArray, or, sql } from "drizzle-orm";
import { agents, agentTaskSessions, environmentLeases, environments, heartbeatRuns, heartbeatRunEvents, issueComments, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { readRunCancellation } from "../run-cancellation.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { cutOffTurn, itsSandboxesStandStill } from "./cut-off-turn.fork.js";
import { firstTurnClaimedCommentIds } from "./first-turn-queued-input.js";
import { firstTurnHistory } from "./history-from-store.fork.js";
import { onlyAfterUnfinishedRun } from "./last-saved-turn-pin.fork.js";
import { TURN_START_EVENTS, type goBackToLastSavedTurn } from "./last-saved-turn.fork.js";
import { isUnusedNativeSessionBootstrap } from "./native-session-resume.js";
import { remoteRunnerStateDirectory } from "./native-session-executor.js";
import { acknowledgedSteering } from "./native-steered-chat-replies.js";

type Request = Omit<Parameters<typeof goBackToLastSavedTurn>[1], "sessionId" | "createdAt"> & { lostRunId: string };
type Pin = { lostRunId: string; sessionId: string; providerSessionId: string };
const uuid = (v: unknown): v is string => typeof v === "string" && /^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(v);
export const FIRST_TURN_NOTICE = "The connection broke during your first turn. You remember its sealed history. Your files can be older than what you remember. Work after the last recorded result may be missing and your last command may have run. Check its effects before repeating any action.";

// Called under the issue and run locks, both before asking the writer and at
// selection. A retry is not permission to cross a reset, deletion or trust change.
async function eligible(db: Db, input: Request, pin: Pin, userEntries?: number) {
  const { companyId, agentId, issueId, runId, lostRunId, target } = input;
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.leaseId) return false;
  const [issue] = await db.select({ user: issues.conversationUserId, chat: issues.conversationAgentId,
    generation: issues.conversationSessionGeneration, executionPolicy: issues.executionPolicy, permissions: agents.permissions })
    .from(issues).innerJoin(agents, and(eq(agents.id, agentId), eq(agents.companyId, companyId)))
    .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId),
      eq(issues.executionRunId, runId), or(isNull(issues.checkoutRunId), eq(issues.checkoutRunId, runId)),
      isNull(issues.hiddenAt), notInArray(issues.status, ["done", "cancelled"]))).for("share");
  if (!issue || issue.chat && issue.chat !== agentId) return false;
  const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId), inArray(heartbeatRuns.id, [lostRunId, runId]))).for("update");
  const cut = runs.find(r => r.id === lostRunId), next = runs.find(r => r.id === runId);
  if (!cut?.startedAt || !cut.finishedAt || !next?.startedAt || cut.finishedAt > next.startedAt || cut.status !== "failed"
    || cut.driverKind !== "pi_rpc" || cut.runtimeMode !== "native" || cut.nativeIssueId !== issueId || cut.nativeSessionId !== pin.sessionId
    || next.retryOfRunId !== lostRunId || next.status !== "running" || next.finishedAt || next.nativeSessionId || !isUnusedNativeSessionBootstrap(next, false)
    || next.runnerProfileJson?.nativeExecutionInput || next.runnerProfileJson?.lastSavedTurn || next.runnerProfileJson?.historyContinueAfter
    || !next.responsibleUserId?.trim() || cut.responsibleUserId !== next.responsibleUserId || issue.user && issue.user !== next.responsibleUserId) return false;
  const checkpoint = cut.runnerProfileJson?.sessionCheckpoint as { sessionId?: string; providerSessionId?: string; identity?: Record<string, unknown> } | undefined;
  const identity = checkpoint?.identity;
  if (!identity || identity.companyId !== companyId || identity.agentId !== agentId || identity.issueId !== issueId || identity.runId !== lostRunId
    || identity.sessionId !== pin.sessionId || checkpoint?.sessionId !== pin.providerSessionId || checkpoint.providerSessionId !== pin.providerSessionId) return false;
  const ids = new Set<string>();
  for (const row of runs) {
    const context = row.contextSnapshot ?? {}, result = row.resultJson, person = row.responsibleUserId;
    if (resolveCoreTrustPreset({ companyId, agent: issue, issue, run: { executionPolicy: context.executionPolicy } }).kind !== "standard"
      || (context.conversationSessionGeneration ?? (issue.chat ? null : 0)) !== issue.generation
      || context.handedOnFor && context.handedOnFor !== person || context.annotationReactionUserId && context.annotationReactionUserId !== person
      || context.interactionId || Array.isArray(context.interactionIds) && context.interactionIds.length || context.refusedBackupSourceRunId
      || result?.contentDeletedAt || result?.personStop || result?.personStopHeld || result?.startupCancellation
      || result?.executionCancellation || result?.nativeCancellation || result?.cancellation || readRunCancellation(result)?.initiator.type === "user") return false;
    if (row === next && (context.forceFreshSession && !onlyAfterUnfinishedRun(context) && context.savedConversationLostRunId !== runId
      || result?.firstTurnDispatchCommitted || context.requireSameSession)) return false;
    for (const id of [context.wakeCommentId, context.commentId, ...queuedCommentIdsFromRunContext(context), ...firstTurnClaimedCommentIds(row),
      ...acknowledgedSteering(result).flatMap(ack => [ack.id, ack.combinedOpeningId])]) if (typeof id === "string" && id) ids.add(id);
  }
  if (userEntries !== undefined && userEntries < 1 + acknowledgedSteering(cut.resultJson).length) return false;
  if (ids.size) {
    const messages = await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      isNull(issueComments.deletedAt), inArray(issueComments.id, [...ids]))).for("share");
    if (messages.length !== ids.size || messages.some(m => (m.authorUserId === null ? m.authorAgentId !== agentId : m.authorUserId !== next.responsibleUserId)
      || m.onBehalfOfUserId !== null && m.onBehalfOfUserId !== next.responsibleUserId)) return false;
  }
  const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
    eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId))).for("share");
  if (pointer && (pointer.lastRunId !== lostRunId || pointer.sessionParamsJson?.sessionId !== pin.sessionId)) return false;
  const [other] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    notInArray(heartbeatRuns.id, [lostRunId, runId]), or(eq(heartbeatRuns.nativeSessionId, pin.sessionId), and(eq(heartbeatRuns.issueId, issueId),
      or(sql`${heartbeatRuns.startedAt} >= ${cut.startedAt.toISOString()}::timestamptz`, inArray(heartbeatRuns.status, ["queued", "running"])))))).limit(1);
  if (other) return false;
  const [begun] = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
    eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, TURN_START_EVENTS))).limit(1);
  if (begun) return false;
  const leases = await db.select({ id: environmentLeases.id, box: environmentLeases.providerLeaseId }).from(environmentLeases)
    .innerJoin(environments, eq(environments.id, environmentLeases.environmentId)).where(and(eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.issueId, issueId), eq(environmentLeases.status, "active"),
      isNull(environmentLeases.releasedAt), or(isNull(environmentLeases.expiresAt), gt(environmentLeases.expiresAt, sql`clock_timestamp()`)),
      sql`${environments.config}->>'piHistoryConfig' is not null`)).limit(2).for("share");
  return leases.length === 1 && leases[0]?.id === target.leaseId && !!leases[0].box && leases[0].box === target.sandboxLeaseAcquisition?.providerLeaseId;
}

// Import layout understood by the Pi driver. Never overlay a Runner or a partial
// import. Feed the bytes on stdin and check them again on the receiving disk.
const stage = `
const fs = require("node:fs"), path = require("node:path");
const [cwd, directory, id, expected] = process.argv.slice(1);
const sha = value => require("node:crypto").createHash("sha256").update(value).digest("hex");
const bytes = Buffer.from(fs.readFileSync(0, "utf8"), "base64");
if (sha(bytes) !== expected || !directory.startsWith(cwd + "/")) process.exit(1);
let here = cwd;
for (const part of path.relative(cwd, directory).split("/")) {
  here = path.join(here, part);
  try { fs.mkdirSync(here, {mode: 0o700}); }
  catch (e) { if (e.code !== "EEXIST" || here === directory || !fs.lstatSync(here).isDirectory()) throw e; }
}
const file = path.join(here, id + ".jsonl");
fs.writeFileSync(file, bytes, {flag:"wx",mode:0o600});
if (sha(fs.readFileSync(file)) !== expected) process.exit(1);
process.stdout.write("ready");
`;

export async function firstTurnFromStore(db: Db, input: Request) {
  const { companyId, issueId, runId, lostRunId, target, signal } = input;
  if (process.env.PAPERCLIP_PI_HISTORY_FROM_STORE !== "1" || !process.env.PAPERCLIP_PI_HISTORY_READER_TOKEN
    || !process.env.PAPERCLIP_PI_HISTORY_WRITER_URL || target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner
    || target.runnerTask || !target.remoteCwd || !input.inspect || input.context.requireSameSession || input.context.refusedBackupSourceRunId) return null;
  const folder = target.remoteCwd;
  const source = () => cutOffTurn(db, { companyId, issueId, runId: lostRunId, folder });
  const cut = await source();
  if (!cut?.actedFor || cut.leases.some(l => l.providerLeaseId === target.sandboxLeaseAcquisition?.providerLeaseId)) return null;
  const [row] = await db.select({ sessionId: heartbeatRuns.nativeSessionId,
    providerSessionId: sql<string>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, lostRunId), eq(heartbeatRuns.companyId, companyId)));
  if (!row || !uuid(row.sessionId) || !uuid(row.providerSessionId)) return null;
  const pin = { lostRunId, sessionId: row.sessionId, providerSessionId: row.providerSessionId };
  const seen = await itsSandboxesStandStill(db, cut, input.inspect, runId, signal);
  if (!seen) return null;
  const pending = { historyFirstTurn: pin, historyRecovery: "first" };
  const where = and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId));
  const pinned = and(where, sql`${heartbeatRuns.runnerProfileJson} @> ${JSON.stringify(pending)}::jsonb`);
  const ok = await db.transaction(async tx => {
    if (!await eligible(tx as unknown as Db, input, pin)) return false;
    const [set] = await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify(pending)}::jsonb` })
      .where(and(where, sql`${heartbeatRuns.runnerProfileJson}->>'historyRecovery' is null`)).returning({ id: heartbeatRuns.id });
    return !!set;
  });
  if (!ok) return null;
  const cancel = () => db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'historyFirstTurn' - 'historyRecovery'` }).where(pinned);
  let ready = false;
  try {
    const limit = AbortSignal.timeout(10_000);
    const verified = await firstTurnHistory({ ...input, normalizedSessionId: pin.sessionId, providerSessionId: pin.providerSessionId },
      signal ? AbortSignal.any([signal, limit]) : limit);
    if (!verified) return null;
    const still = await source();
    if (!still || still.actedFor !== cut.actedFor || still.leases.some(l => l.providerLeaseId === target.sandboxLeaseAcquisition?.providerLeaseId)
      || !await itsSandboxesStandStill(db, still, input.inspect, runId, signal)) return null;
    const recheck = (tx: Db) => eligible(tx, input, pin, verified.userEntries);
    if (!await db.transaction(tx => recheck(tx as unknown as Db))) return null;
    signal?.throwIfAborted();
    // A replacement archives the entire session directory before session.open.
    // Keep the staged file outside it, scoped to this run, until after that move.
    const directory = dirname(remoteRunnerStateDirectory(folder, pin.sessionId)) + ".first-" + runId;
    const staged = await target.runner.execute({ command: "node", bypassSession: true, timeoutMs: 10_000,
      args: ["-e", stage, folder, directory, pin.providerSessionId, verified.through], stdin: verified.tail.toString("base64") });
    if (staged.exitCode !== 0 || staged.stdout !== "ready") return null;
    const place = { ...verified.place, box: seen === "destroyed" ? "gone" : "kept", boxId: cut.leases[0]?.providerLeaseId };
    ready = true;
    return { pin, recheck, profile: { historyFirstTurn: { ...pin, sha256: verified.through }, historyRecovery: "store", historyContinueAfter: place } };
  } finally { if (!ready) await cancel(); }
}
