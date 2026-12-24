// Fork: which turn of a conversation can still be opened. A start that finds its last turn neither in its sandbox nor in a save
// used to open a new conversation, although the turn before was saved. It now goes back to the last saved turn, once, and
// everything that follows (the journal, the save, the messages the agent is shown) is chosen from there. The checks that open a
// save are the same as for any other: when they refuse it, the start does what it did before.
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq, gt, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, environments, heartbeatRuns, issueComments, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { logActivity } from "../activity-log.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import type { environmentRuntimeService } from "../environment-runtime.js";
import { reusableSandboxKeptAfterReplacement } from "../reusable-sandbox-kept-marker.js";
import { sandboxSeenDestroyed } from "../reusable-sandbox-resume-replacement.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { LAST_SAVED_TURN_KEY, lastSavedTurnPersonNotice, type LastSavedTurnPin } from "./last-saved-turn-pin.fork.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { retireWarmSessionInReplacedSandbox, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { anotherServerHoldsWarmSession } from "./obsolete-box-owner.fork.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
type Session = { companyId: string; agentId: string; issueId: string; sessionId: string };

/** The runs whose turn this server holds a copy of, the newest copy first. A copy is checked when it is opened, not here. */
async function copiesOfThisServer(profile: Record<string, unknown>): Promise<string[]> {
  let root: string;
  try { root = join(scopedRunnerdStateRoot(parseNativeExecutionInput(profile.nativeExecutionInput)), "failover-backups"); } catch { return []; }
  const runIds = await Promise.all(["warm/current", "warm/previous", "current", "previous"].map(async slot => {
    try { return record(JSON.parse(await readFile(join(root, slot, "runner", "runner-state.json"), "utf8"))).runId; } catch { return null; }
  }));
  return runIds.filter((runId): runId is string => typeof runId === "string");
}

/**
 * The last turn that is saved, in the store or on this server, when the newest one is not. Null: the newest turn is saved, or
 * nothing is, or the runs of this session leave it open.
 */
export async function lastSavedTurn(db: Db, session: Session & { currentRunId: string; newestRunId: string }):
  Promise<{ savedRunId: string; missingRunIds: string[]; answers: number; from: "store" | "server" } | null> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode, profile: heartbeatRuns.runnerProfileJson,
    phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId, leaseOwner: nativeRunFinalizations.leaseOwner,
    recoveryState: nativeRunFinalizations.recoveryState, journal: nativeRunnerCheckpoints.part, save: nativeHarnessBackups.status })
    .from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .leftJoin(nativeRunnerCheckpoints, and(eq(nativeRunnerCheckpoints.runId, heartbeatRuns.id), eq(nativeRunnerCheckpoints.companyId, heartbeatRuns.companyId),
      eq(nativeRunnerCheckpoints.part, "header")))
    .leftJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.runId, heartbeatRuns.id), eq(nativeHarnessBackups.companyId, heartbeatRuns.companyId),
      eq(nativeHarnessBackups.issueId, session.issueId), eq(nativeHarnessBackups.status, "current")))
    .where(and(eq(heartbeatRuns.companyId, session.companyId), eq(heartbeatRuns.agentId, session.agentId),
      eq(heartbeatRuns.nativeIssueId, session.issueId), eq(heartbeatRuns.nativeSessionId, session.sessionId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const earlier = runs.filter(run => run.id !== session.currentRunId), newest = earlier.find(run => run.id === session.newestRunId);
  if (!newest) return null;
  const copies = await copiesOfThisServer(record(newest.profile));
  // The runs are in their own order. No clock decides here.
  const at = earlier.findIndex(run => run.save !== null || copies.includes(run.id)), saved = earlier[at], missing = earlier.slice(0, at);
  if (at <= earlier.indexOf(newest) || !saved || !saved.journal || saved.runtimeMode !== "native") return null;
  // Every turn that is given up is over and settled. One that still has an owner or a recovery is theirs.
  if (missing.some(run => run.runtimeMode !== "native" || !["succeeded", "failed", "cancelled", "interrupted", "timed_out"].includes(run.status)
    || run.leaseOwner !== null || run.recoveryState !== null)) return null;
  // Only an answered turn. A turn that was cut has its own way back.
  if (newest.phase !== "committed" || !newest.resultId) return null;
  // A session can have replaced its conversation since that save. The one that was given up on purpose stays given up.
  const conversation = (run: typeof newest) => record(record(run.profile).sessionCheckpoint).providerSessionId;
  if (typeof conversation(saved) !== "string" || conversation(saved) !== conversation(newest)) return null;
  if (await historyStoreIsOn(db, session)) {
    logger.info({ runId: session.currentRunId, lostRunId: newest.id, savedRunId: saved.id }, "a conversation can't go back to its last saved turn: its history store is ahead of it");
    return null;
  }
  // A start that failed before it had a turn is one of the runs, not one of the answers.
  return { savedRunId: saved.id, missingRunIds: missing.map(run => run.id), answers: missing.filter(run => run.resultId).length,
    from: saved.save !== null ? "store" : "server" };
}

/**
 * With a history store Pi seals every turn there while it runs, and begins the next one only where the store ends. A conversation
 * that went back would be behind the store, and its next message would fail without an answer. Until the store can go back too,
 * such a start does what it did before. The provider's add-on gets that store from the environment, and from nowhere else.
 */
async function historyStoreIsOn(db: Db, session: Session & { currentRunId: string; newestRunId: string }): Promise<boolean> {
  const [on] = await db.select({ id: environments.id }).from(environmentLeases).innerJoin(environments, eq(environments.id, environmentLeases.environmentId))
    .where(and(eq(environmentLeases.companyId, session.companyId), inArray(environmentLeases.heartbeatRunId, [session.currentRunId, session.newestRunId]),
      sql`${environments.config}->>'piHistoryConfig' is not null`)).limit(1);
  return on !== undefined;
}

type Inspect = ReturnType<typeof environmentRuntimeService>["inspectRunLeaseAllocation"];

/** The provider sees the sandbox of this lease destroyed. This server's own receipt of a destroy is no proof: a provider can answer that by stopping it. */
async function isDestroyed(db: Db, lease: typeof environmentLeases.$inferSelect, inspect: Inspect | undefined): Promise<boolean> {
  if (!inspect || !lease.environmentId) return false;
  const [environment] = await db.select().from(environments).where(eq(environments.id, lease.environmentId));
  return environment !== undefined && await sandboxSeenDestroyed(lease, () =>
    inspect({ environment: environment as Parameters<Inspect>[0]["environment"], lease: lease as Parameters<Inspect>[0]["lease"] }));
}

/**
 * Called once by a start, when its sandbox is known and before it chooses the run it follows. It goes back only when the newest
 * turn can't be reached any more: its own sandbox is destroyed, or was replaced, and no run is ever started in a replaced one.
 * Otherwise that sandbox holds the turn, and is ahead of every save. A Runner that still lives in a replaced sandbox can save
 * the turn yet. This server closes its own first, with the usual wait for that save. Another server's is left to it.
 */
export async function goBackToLastSavedTurn(db: Db, input: Session & { runId: string; createdAt: Date; target: AdapterExecutionTarget | null | undefined;
  inspect?: Inspect; /** The agent's files are prepared; that closes the same session. */ prepared?: Promise<unknown> }): Promise<void> {
  const { companyId, agentId, issueId, sessionId, runId, target } = input;
  const box = target?.kind === "remote" && target.transport === "sandbox" && !target.runnerTask ? target.sandboxLeaseAcquisition?.providerLeaseId : undefined;
  if (!box) return;
  const newest = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId: sessionId, currentRunId: runId, beforeCreatedAt: input.createdAt });
  if (!newest || newest.runtimeMode !== "native" || newest.runnerProfileJson.driverKind !== "pi_rpc") return;
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, newest.id)));
  const left = leases.filter(reusableSandboxKeptAfterReplacement);
  if (!leases.length || leases.some(lease => lease.providerLeaseId === box || !left.includes(lease) && !["released", "expired"].includes(lease.status))) return;
  const look = () => lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: newest.id });
  if (!await look()) return;
  for (const lease of leases) if (!left.includes(lease) && !await isDestroyed(db, lease, input.inspect)) return;
  if (left.length) {
    if (await anotherServerHoldsWarmSession(db, companyId, newest.id)) return;
    await input.prepared?.catch(() => undefined);
    if (!await retireWarmSessionInReplacedSandbox({ db, companyId, agentId, runId, ownerRunId: newest.id, target: target! })) return;
  }
  const found = await look();
  if (!found) return;
  const { from, ...turns } = found;
  await bindLastSavedTurn(db, { companyId, agentId, issueId, runId, lostRunId: newest.id }, { ...turns, sandbox: left.length ? "unreachable" : "destroyed" }, from);
}

/** Writes the decision into the run that goes on. It is said once the conversation has opened (missing-turns-handoff.fork.ts). */
async function bindLastSavedTurn(db: Db, input: { companyId: string; agentId: string; issueId: string; runId: string; /** The newest turn that is lost. */ lostRunId: string },
  turns: Omit<LastSavedTurnPin, "schema" | "lostRunId">, from: "store" | "server"): Promise<boolean> {
  const { companyId, agentId, runId } = input, pin: LastSavedTurnPin = { schema: "paperclip.last-saved-turn.v1", lostRunId: input.lostRunId, ...turns };
  const [bound] = await db.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ [LAST_SAVED_TURN_KEY]: pin })}::jsonb` })
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, ["queued", "running"]))).returning({ id: heartbeatRuns.id });
  if (!bound) return false;
  await appendHeartbeatRunEvent(db, { companyId, runId, agentId, eventType: "native.last_saved_turn.selected", stream: "system", level: "warn",
    message: "The last turn was not saved and its sandbox can't be used any more. The conversation goes on from the last saved turn.",
    payload: { ...turns, from } });
  return true;
}

/** Once for each turn that is given up, however often the next one is tried. */
export async function tellPersonOfMissingTurns(db: Db, input: { companyId: string; issueId: string; runId: string }, pin: LastSavedTurnPin): Promise<void> {
  await tellPerson(db, { ...input, lostRunId: pin.lostRunId }, pin).catch(error => {
    logger.warn({ ...boundedErrorFields(error), runId: input.runId }, "could not say in the task that its conversation goes on from an earlier turn");
  });
}

/** Once for each turn that is given up, however often the next one is tried. A deleted notice stays deleted. */
async function tellPerson(db: Db, input: { companyId: string; issueId: string; runId: string; lostRunId: string }, pin: LastSavedTurnPin): Promise<void> {
  const { companyId, issueId, runId } = input, key = `last-saved-turn:${input.lostRunId}`;
  const [told] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), eq(issueComments.clientRequestId, key))).limit(1);
  if (told) return;
  const written = and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), ne(issueComments.authorType, "system"));
  const [answer] = await db.select({ at: issueComments.createdAt }).from(issueComments)
    .where(and(written, eq(issueComments.createdByRunId, input.lostRunId))).orderBy(desc(issueComments.createdAt)).limit(1);
  const [between] = answer ? await db.select({ id: issueComments.id }).from(issueComments).where(and(written, gt(issueComments.createdAt, answer.at))).limit(1) : [];
  const [notice] = await insertIssueComment(db, { companyId, issueId, authorType: "system", noSync: true, clientRequestId: key,
    body: lastSavedTurnPersonNotice(pin, between ? answer!.at : null), presentation: { kind: "system_notice", tone: "warning", detailsDefaultOpen: true }, metadata: { version: 1, sections: [] } });
  await logActivity(db, { companyId, actorType: "system", actorId: "system", action: "issue.comment_added", entityType: "issue", entityId: issueId,
    details: { commentId: notice!.id, source: "last_saved_turn", sourceRunId: runId } });
}
