// PostgreSQL, object storage, worker, Retry route and Runner. The sandbox and the model are the
// external edges of the fixture.
import { randomUUID } from "node:crypto";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTime } from "./advance-stored-time.js";
import { nativeRestartFixture } from "./native-restart.js";
import { objectStorage, refusingSandboxTask } from "./refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../../services/workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "../../services/native-runtime/native-session-executor.js";

export const message = "Check April too.", second = "And May, please.";
export const guard = { timeout: 120_000 };

export let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
export let app: express.Express;

/** The fixture of a file. Call it first in its describe block. */
export function staleConversation() {
  // Finish the provider while this case still owns the database clients.
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  beforeEach(async () => {
    const prior = t?.agentId;
    t = await refusingSandboxTask(fixture);
    // Background recovery sweeps the shared database. A previous case must not start in this case's provider.
    if (prior) await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, prior));
    t.provider.reopenRecordedFolder = true;
    await t.worksInFolder();
    lost.clear();
    app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
      next();
    });
    app.use("/api", issueRoutes(t.db, getStorageService(), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
  });
}

export const record = async () => console.log((await t.runs()).map(r =>
  [r.id, r.status, r.errorCode, r.contextSnapshot?.wakeReason, r.contextSnapshot?.forceFreshSession]));

export const url = () => `/api/issues/${t.issueId}`;
export const detail = async () => (await request(app).get(url()).expect(200)).body;
export const retry = async () => request(app).post(`${url()}/retry`).send({ observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
export const saves = () => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
export const closeSession = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
export async function saved(chat: boolean, close = true) {
  if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
  const [first] = await t.wake();
  expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
  if (close) await closeSession();
  await expect.poll(async () => (await saves()).map(s => s.status), guard).toContain("current");
  await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
  return first!;
}

export const lost = new Set<string>();
const destroyRequests = () => t.cleanup.filter(({ method }) => method === "environmentDestroyLease").map(({ providerLeaseId }) => providerLeaseId);
export async function lose() {
  for (const [id, box] of t.boxes) {
    lost.add(id);
    await box.stop();
    t.boxes.delete(id);
  }
}

// Drive the same periodic work as the server. Advance due dates only between starts;
// the observed stop, not a timeout or an empty queue, determines when to press Retry.
export async function tick(advance = false) {
  await t.drain();
  if (advance) {
    await advanceStoredTime(t.db, 60_000, { betweenStarts: true });
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(and(eq(nativeRunFinalizations.issueId, t.issueId), eq(nativeRunFinalizations.phase, "retryable_failure")));
  }
  await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
  await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
  await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
  await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
    t.heartbeat.resumeRemoteStopComments, true) ?? []);
  await settleUnrecoverableExecutions(t.db, new Date());
  await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
  await t.heartbeat.promoteDueScheduledRetries(new Date());
  await t.heartbeat.reconcileStrandedAssignedIssues();
  return t.drain();
}

// A warm Runner restarts, advances the server's cursor by one more event, then loses the box.
export async function revived() {
  const [box] = [...t.boxes.values()];
  const cursor = async () => (await t.db.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.issueId, t.issueId), eq(nativeRunnerCheckpoints.part, "cursor"))))[0]?.material;
  const before = await cursor();
  expect(before).toBeDefined();
  box!.halt();
  await expect.poll(() => box!.runners(), guard).toBeGreaterThan(0);
  await expect.poll(cursor, guard).not.toEqual(before);
  await lose();
  await t.say(message);
}

export async function between() {
  t.provider.answers = () => false;
  await t.say(message, { refreshTools: true });
  await t.drain();
  t.provider.answers = () => true;
  const archived = (await readdir(t.controller, { recursive: true })).find(name => name.endsWith("/control-plane/control-plane-state.json") && name.includes("authority-epochs/"));
  const path = join(t.controller, archived!);
  const state = JSON.parse(await readFile(path, "utf8"));
  await writeFile(path, JSON.stringify({ ...state, ackedSourceSeq: state.ackedSourceSeq + 1_000 }));
  // The provider answers "expired" for a box that is gone.
  t.provider.before = async method => {
    if (method !== "environmentResumeLease") return;
    if (!(await t.holds()).some(h => (h.evidence.systemRecovery as { state?: string })?.state === "complete")) return;
    t.provider.before = undefined;
    await lose();
  };
}

export async function stopped() {
  await expect.poll(async () => {
    const last = (await tick(true)).at(-1)!;
    return last.errorCode === "native_event_replay_conflict" && (await detail()).interruption?.canRetry;
  }, guard).toBe(true);
  expect(await t.heard(message)).toBe(0);
  // Expiry cleanup runs before the stale save is inspected. It may only target the already absent box.
  expect(destroyRequests().every(id => lost.has(id))).toBe(true);
  return saves();
}

/** The file into which each turn writes a line, in the sandbox of this run. */
const ledger = async (run: Awaited<ReturnType<typeof t.runs>>[number]) => {
  const place = remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  return readFile(join(t.boxes.get(place.providerLeaseId)!.outside(place.remoteCwd), "ledger.txt"), "utf8");
};

export async function answered(old: Awaited<ReturnType<typeof saves>>) {
  const runs = await t.drain(), last = runs.at(-1)!;
  await record();
  expect(last.status, last.error ?? last.id).toBe("succeeded");
  expect(last.nativeSessionId).not.toBe(runs[0]!.nativeSessionId);
  expect(await t.heard(message)).toBe(1);
  expect(await t.answerCount()).toBe(2);
  const turn = (await t.turns()).at(-1)!;
  expect(turn.before).toBe(0);
  // The files of the first turn are there again: the new conversation adds its line to them.
  expect(await ledger(last)).toBe("turn 1\nturn 1\n");
  const kept = await saves();
  for (const { id, reference } of old) {
    expect(kept.find(s => s.id === id)?.reference).toEqual(reference);
    if (typeof reference.objectKey !== "string") throw new Error("Save has no storage key");
    expect(await getStorageService().headObject(t.companyId, reference.objectKey)).toMatchObject({ exists: true, contentLength: reference.byteSize });
  }
  expect(destroyRequests().every(id => lost.has(id)), "no destroy request for a box that is there").toBe(true);
  expect((await detail()).status).not.toBe("blocked");
  return turn.text!;
}
