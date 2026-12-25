// Fork: the server could not take a failed start's folder over, stopped its sandbox, and then puts a copy of the folder on the task. A
// stopped sandbox answers no command, so it is opened again for that copy, and stopped again with a receipt of its own. Real queue, file
// worker, PostgreSQL, storage, executor and Runner. Only the sandbox provider and the model are stand-ins.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, rename, symlink, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import { buffer } from "node:stream/consumers";
import { inspect } from "node:util";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { assets, createDb, environmentLeases, heartbeatRuns, issueAttachments, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { logger } from "../../middleware/logger.js";
import { getStorageService } from "../../storage/index.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { hasRemoteTerminationReceipt, remoteTerminationReceipt } from "../remote-execution-termination.js";
import { hasConfirmedSandboxStopAndRetain, prepareHistoricalSandboxStopVerification, prepareSandboxStopAndRetain, settleStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

type Call = (plugin: string, method: string, params: { providerLeaseId?: string; leaseStatus?: string; lease?: { providerLeaseId?: string } }, ...rest: unknown[]) => Promise<unknown>;
const refusal = (message: string) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message });

describeEmbeddedPostgres("a folder that is copied from a sandbox which the server has stopped", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const shares = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>);
  /** The runs, once none of them is still to be done. */
  async function ended() {
    await expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 180_000 }).toBe(0);
    return t.runs();
  }
  /** Once the hold has given up on the folder: each time the box was opened for file work or stopped, and each command that it
   * got while it slept, in order. And which boxes are asleep. */
  const asked: string[] = [], asleep = new Set<string>();
  /** Decides a call while the hold has given up on the folder: true refuses it. */
  let refuses: (method: string) => boolean;
  /** How often the server has tried to read the folder and could not. */
  let unread = 0;
  beforeEach(async () => {
    if (!boxSupported) return;
    asked.length = 0; asleep.clear(); refuses = () => false; unread = 0;
    // The cases share one database. What the one before asked of it (onHold) ends here, and so do its tasks and runs: a run that it left
    // unfinished would start again in this case, with this case's sandboxes.
    const before = createDb(fixture.current.temporary.connectionString);
    await before.execute(sql.raw("drop function if exists on_hold() cascade; truncate issues, heartbeat_runs cascade"));
    await before.$client.end();
    const warn = logger.warn;
    vi.spyOn(logger, "warn").mockImplementation(function (this: unknown, ...said: unknown[]) {
      if (String(said[1]).startsWith("Unverified retained files could not be read")) unread++;
      return (warn as (...args: unknown[]) => void).apply(this, said);
    } as never);
    // The stand-in doesn't join other servers by itself here: shareWork does it, once the provider answers as below.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shares);
    t.provider.reopenRecordedFolder = true;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    // As the real provider answers since build 18: a command does not wake a stopped box.
    manager.call = async (plugin, method, params, ...rest) => {
      const id = params.providerLeaseId ?? params.lease?.providerLeaseId;
      const givenUp = (await holds()).some(hold => hold.state === "exhausted");
      // A start opens the box too, with a lease that nobody has to stop.
      const opens = method === "environmentResumeLease" && params.leaseStatus === "pending_cleanup";
      if (givenUp && (opens || method === "environmentStopLease")) asked.push(opens ? "open" : "stop");
      if (givenUp && (method !== "environmentResumeLease" || opens) && refuses(method)) throw refusal("boat_unavailable");
      if (id && asleep.has(id) && ["environmentExecute", "environmentSyncIn", "environmentSyncOut", "environmentRunnerIngressEndpoint"].includes(method)) {
        if (givenUp) asked.push("refused");
        throw refusal("Boat box is stopped; resume it through Paperclip");
      }
      const answer = await call(plugin, method, params, ...rest) as { state?: string } | undefined;
      if (id && method === "environmentResumeLease") asleep.delete(id);
      if (id && answer?.state === "stopped") asleep.add(id);
      return answer;
    };
    if (shares === "true") alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
  });
  afterEach(async () => { vi.restoreAllMocks(); await alone?.(); alone = undefined; await t?.close(); });

  const folder = (run: typeof heartbeatRuns.$inferSelect) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const holds = async () => (await t.holds()).map(({ id, cause, evidence }) => ({ id, cause, evidence, state: (evidence.systemRecovery as { state?: string } | undefined)?.state,
    settled: evidence.retainedSourceFallback as { quarantine: Record<string, unknown> } | undefined }));
  const leaseOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0]!;
  const stoppedAt = (lease: typeof environmentLeases.$inferSelect) => (lease.metadata?.remoteExecutionTermination as { confirmedAt?: string } | undefined)?.confirmedAt ?? null;

  /** A finished turn, a file in its folder, and a start in that folder that fails before its turn. */
  async function failedStart() {
    await t.say("Check March.");
    const first = (await ended())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    const { providerLeaseId, remoteCwd } = folder(first);
    await writeFile(join(t.boxes.get(providerLeaseId)!.outside(remoteCwd), "month.txt"), "march 41");
    await expect.poll(async () => t.db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.status, "current")),
      { timeout: 180_000 }).toContainEqual({ runId: first.id });
    let refused = false;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
    await t.say("Check April too.", { refreshTools: true });
    const failed = (await ended())[1]!;
    expect(failed.status).toBe("failed");
    // The file worker looks at the files before the interruption's own hold names this start (tenths of a second, in either order).
    await t.db.update(issueRecoveryActions).set({ kind: "not_yet_seen" }).where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId),
      eq(issueRecoveryActions.cause, "native_session_interrupted")));
    return failed;
  }
  /** Something that the database does with each change of a hold, for this test only. */
  async function onHold(what: string) {
    await t.db.execute(sql.raw(`create function on_hold() returns trigger language plpgsql as $$ begin ${what} return new; end $$`));
    await t.db.execute(sql.raw("create trigger on_hold before update on issue_recovery_actions for each row execute function on_hold()"));
  }
  /** For onHold: once the files are given up, no stop of this run's box is on record. */
  const noStopOnRecord = (runId: string) => `if new.evidence#>>'{systemRecovery,state}' = 'exhausted' and old.evidence#>>'{systemRecovery,state}' <> 'exhausted' then
    update environment_leases set metadata = metadata - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt' where heartbeat_run_id = '${runId}'; end if;`;
  /** The first attempt opens the box and finds the folder elsewhere: it can't take it over, and stops the box. */
  function openOnceElsewhere(meanwhile: () => Promise<void> = async () => undefined) {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let elsewhere = false;
    manager.call = async (plugin, method, params, ...rest) => {
      const answer = await call(plugin, method, params, ...rest) as { metadata?: object };
      if (method !== "environmentResumeLease" || elsewhere || !(await holds()).some(hold => hold.state === "running")) return answer;
      elsewhere = true;
      await meanwhile();
      return { ...answer, metadata: { ...answer.metadata, remoteCwd: "/box" } };
    };
  }
  /** The server's periodic work, until the copy of this run's folder is made or given up. */
  async function settled(runId: string, expected: "captured" | "unreadable", stoppedToo: () => boolean = () => true,
    afterFiles: () => Promise<void> = async () => undefined): Promise<Record<string, unknown>> {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), seen: unknown[] = [];
    for (const minute of [2, 5, 12, 18, 32, 40, 50, 60, 70, 80]) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1000) })
        .where(sql`${nativeRunFinalizations.runId} = ${runId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      // The server also works at them by itself. The clock below must not run on while an attempt is under way.
      await expect.poll(async () => (await holds()).some(hold => hold.state === "running"
        || (hold.state === "exhausted" && !hold.settled && !hold.evidence.retainedSourceFallbackCheck)), { timeout: 30_000 }).toBe(false).catch(() => undefined);
      await afterFiles();
      // The copy is written down as soon as it is made. Without one, the hold says why when it is settled on this road. A new start of
      // the task can settle it first, on another road: then the server has just tried.
      const [copy] = await t.db.select().from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, runId),
        eq(workspaceOperations.phase, "workspace_recovery_quarantine"), eq(workspaceOperations.status, "succeeded")));
      const hold = (await holds()).find(hold => hold.settled && hold.evidence.runId === runId);
      if ((copy || hold) && stoppedToo()) return (copy?.metadata?.quarantine ?? hold!.settled!.quarantine) as Record<string, unknown>;
      if (expected === "unreadable" && unread) return { state: "unreadable" };
      seen.push([(await holds()).map(({ cause, state, evidence }) => [cause, state, (evidence.systemRecovery as { failure?: { code?: string } } | undefined)?.failure?.code, (evidence.retainedSourceFallbackCheck as { reason?: string } | undefined)?.reason]),
        (await t.runs()).map(run => `${run.status} ${run.errorCode}`), stoppedAt(await leaseOf(runId))]);
      const now = new Date(Date.now() + minute * 60_000);
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.promoteDueScheduledRetries(now);
      // A new start of the task is under way by now, and the hold waits for it.
      if (seen.length > 3) await ended();
      if (seen.length > 5) await advanceStoredTimeBesideWork(t.db, 5 * 60_000);
    }
    throw new Error(`Not settled: ${seen.map(entry => JSON.stringify(entry)).join("\n")}\n${asked.join(" ")}`);
  }
  /** The copies on the task: for each, the text of the file that the first turn left. */
  async function copies() {
    const rows = await t.db.select({ provider: assets.provider, objectKey: assets.objectKey, name: assets.originalFilename }).from(issueAttachments)
      .innerJoin(assets, eq(assets.id, issueAttachments.assetId)).where(eq(issueAttachments.issueId, t.issueId));
    return Promise.all(rows.map(async row => {
      const bytes = await buffer((await getStorageService().getObject(t.companyId, row.objectKey)).stream);
      return { name: row.name, month: execFileSync("tar", ["-xOf", "-", "--wildcards", "*month.txt"], { input: bytes, encoding: "utf8" }) };
    }));
  }

  boxIt.each(["whose folder was found elsewhere", "whose source can never be checked"] as const)(
    "is opened for the copy and stopped again: a run %s", async why => {
      const failed = await failedStart(), box = folder(failed).providerLeaseId;
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      let early: unknown;
      if (why === "whose folder was found elsewhere") openOnceElsewhere(async () => {
        // The first attempt holds the lease now, and may not pass over the folder either.
        const lease = await leaseOf(failed.id), hold = (await holds()).find(hold => hold.state === "running")!;
        early = await runtime.resumeWorkspaceRecoveryLease({ source: { companyId: t.companyId, issueId: t.issueId, runId: failed.id, actionId: hold.id },
          leaseId: lease.id, environmentId: t.environmentId, unverifiedCwd: folder(failed).remoteCwd,
          ownership: { token: String(lease.metadata!.pendingCleanupAttemptId), assertHeld: async () => undefined } }).catch((error: unknown) => error);
      });
      // The hold names a source that no attempt can check: it gives up before it opens the box.
      else await onHold(`if new.evidence ? 'systemRecovery' then
        new.evidence := new.evidence || '{"historicalWorkspaceSource":{"schema":"unknown"}}'::jsonb; end if;`);
      const before = stoppedAt(await leaseOf(failed.id));
      const copied = await settled(failed.id, "captured");
      expect(copied).toMatchObject({ state: "captured" });
      if (why === "whose folder was found elsewhere") {
        expect(early).toMatchObject({ code: "source_binding_invalid" });
        expect(JSON.stringify((await holds()).find(hold => hold.state === "exhausted")!.evidence.systemRecovery)).toContain("reopened_cwd_mismatch");
      }
      expect(await copies()).toEqual([{ name: `unverified-files-run-${failed.id}.tar`, month: "march 41" }]);
      // Opened, read and stopped, and no command before; and the lease says when. The cleanup of its run can stop it once before that.
      expect(asked.slice(asked[0] === "stop" ? 1 : 0).slice(0, 2)).toEqual(["open", "stop"]);
      expect(asleep.has(box)).toBe(true);
      const lease = await leaseOf(failed.id);
      expect(lease).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" },
        sandboxStopAndRetainReceipt: { confirmedAt: stoppedAt(lease) } } });
      expect(lease.metadata).not.toHaveProperty("sandboxStopAndRetain");
      expect(Date.parse(stoppedAt(lease)!)).toBeGreaterThan(Date.parse(before ?? "1970-01-01"));
    }, 600_000);

  boxIt("is left asleep when it can't be opened", async () => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId;
    openOnceElsewhere();
    refuses = method => method === "environmentResumeLease";
    expect(await settled(failed.id, "unreadable")).toMatchObject({ state: "unreadable" });
    expect(await copies()).toEqual([]);
    expect(asked.slice(0, 2)).toEqual(["open", "stop"]);
    expect(asleep.has(box)).toBe(true);
    const lease = await leaseOf(failed.id);
    expect(lease).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    expect(lease.metadata).not.toHaveProperty("sandboxStopAndRetain");
  }, 600_000);

  boxIt.each(["outside the workspace root", "behind a link"] as const)("is not copied when it is recorded %s", async where => {
    const failed = await failedStart(), { providerLeaseId: box, remoteCwd } = folder(failed), real = t.boxes.get(box)!.outside(remoteCwd);
    if (where === "behind a link") {
      openOnceElsewhere(async () => { await rename(real, `${real}-moved`); await symlink(`${basename(real)}-moved`, real); });
    } else {
      const other = JSON.stringify("/box/other");
      await mkdir(t.boxes.get(box)!.outside("/box/other"));
      await writeFile(join(t.boxes.get(box)!.outside("/box/other"), "month.txt"), "not the task's");
      openOnceElsewhere();
      await onHold(`if new.evidence#>>'{systemRecovery,state}' = 'exhausted' and old.evidence#>>'{systemRecovery,state}' <> 'exhausted' then
        update environment_leases set metadata = jsonb_set(metadata, '{remoteCwd}', '${other}') where heartbeat_run_id = '${failed.id}';
        update heartbeat_runs set runner_profile_json = jsonb_set(runner_profile_json, '{remoteWorkspace,remoteCwd}', '${other}') where id = '${failed.id}';
        update execution_workspaces set metadata = jsonb_set(metadata, '{remoteWorkspace,location,remoteCwd}', '${other}') where id = '${folder(failed).workspaceId}'; end if;`);
    }
    expect(await settled(failed.id, "unreadable")).toMatchObject({ state: "unreadable" });
    expect(await copies()).toEqual([]);
    // The read refuses a link. A folder that is not the server's own isn't even opened.
    expect(asked.includes("open")).toBe(where === "behind a link");
    expect(asleep.has(box)).toBe(true);
    expect(await leaseOf(failed.id)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 600_000);

  boxIt("is neither opened nor stopped while another run holds it", async () => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId, other = (await t.runs())[0]!.id;
    openOnceElsewhere();
    await onHold(`if new.evidence#>>'{systemRecovery,state}' = 'exhausted' and old.evidence#>>'{systemRecovery,state}' <> 'exhausted' then
      insert into environment_leases select (jsonb_populate_record(lease, jsonb_build_object('id', gen_random_uuid(), 'status', 'retained', 'heartbeat_run_id', '${other}'))).*
        from environment_leases lease where heartbeat_run_id = '${failed.id}'; end if;`);
    expect(await settled(failed.id, "unreadable")).toMatchObject({ state: "unreadable" });
    expect(await copies()).toEqual([]);
    expect(asked.filter(what => what !== "refused")).toEqual([]);
    expect(asleep.has(box)).toBe(true);
    expect(await leaseOf(failed.id)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 600_000);

  boxIt("is stopped by a later pass when the stop after the copy is not confirmed", async () => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId;
    openOnceElsewhere();
    let stops = 0;
    // The stop after the copy fails, and the one that follows it in the same pass.
    refuses = method => method === "environmentStopLease" && ++stops <= 2;
    expect(await settled(failed.id, "captured", () => stops > 2)).toMatchObject({ state: "captured" });
    expect(await copies()).toHaveLength(1);
    expect(asked.filter(what => what !== "stop")).toEqual(["open"]);
    expect(asleep.has(box)).toBe(true);
    expect(await leaseOf(failed.id)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 600_000);

  boxIt("is copied once its run's own stop has ended, when that begins as the server looks", async () => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId, attemptId = randomUUID();
    openOnceElsewhere();
    await onHold(noStopOnRecord(failed.id));
    // The box sleeps, and the server that asked for its stop still waits for the provider's word: it has the claim on the lease.
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let stopping: typeof environmentLeases.$inferSelect | undefined, ended = false;
    manager.call = async (plugin, method, params, ...rest) => {
      const id = params.providerLeaseId ?? params.lease?.providerLeaseId;
      if (!stopping && id === box && asleep.has(box) && method === "environmentExecute" && (await holds()).some(hold => hold.state === "exhausted")) {
        const lease = await leaseOf(failed.id);
        const prepared = lease.status === "released" ? await prepareHistoricalSandboxStopVerification(t.db, lease) : await prepareSandboxStopAndRetain(t.db, lease);
        const claim = { pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000,
          pendingCleanupController: { ...await currentControllerProcess(), attemptId } };
        [stopping] = await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(claim)}::jsonb` }).where(eq(environmentLeases.id, prepared!.id)).returning();
      }
      return call(plugin, method, params, ...rest);
    };
    const copied = await settled(failed.id, "captured", undefined, async () => {
      if (!stopping || ended || !(await holds()).some(hold => hold.settled || hold.evidence.retainedSourceFallbackCheck)) return;
      ended = true;
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      const receipt = await runtime.retryPendingSandboxTeardown({ environment: null, lease: stopping as never });
      expect(await settleStopOnlyCleanup(t.db, stopping, { attemptId, receipt })).toBeTruthy();
      // That write makes the files due again at once, long before the clock of this test moves on.
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
    });
    expect([stopping !== undefined, copied]).toMatchObject([true, { state: "captured" }]);
    expect(await copies()).toEqual([{ name: `unverified-files-run-${failed.id}.tar`, month: "march 41" }]);
    expect(asleep.has(box)).toBe(true);
    expect(await leaseOf(failed.id)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 600_000);

  /** The provider opens the box and its answer is lost. From then on it refuses each stop, until it is back. */
  function openAnswerLost(box: string, state: "running" | "exhausted", message: string) {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call, provider = { lost: false, down: false, stops: 0 };
    manager.call = async (plugin, method, params, ...rest) => {
      const opens = method === "environmentResumeLease" && params.leaseStatus === "pending_cleanup";
      if (provider.down && (opens || method === "environmentStopLease")) throw refusal("boat_unavailable");
      const now = opens && !provider.lost && (await holds()).some(hold => hold.state === state), answer = await call(plugin, method, params, ...rest);
      if (provider.lost && method === "environmentStopLease" && (params.providerLeaseId ?? params.lease?.providerLeaseId) === box) provider.stops++;
      if (!now) return answer;
      Object.assign(provider, { lost: true, down: true });
      throw refusal(message);
    };
    return provider;
  }
  /** What the server does by the clock, for half an hour. */
  async function laterPasses() {
    for (let n = 0; n < 6; n++) {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await advanceStoredTimeBesideWork(t.db, 5 * 60_000);
    }
  }
  const goesOn = { status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" } } };

  boxIt.each([["the copy", "exhausted", "boat_unavailable: the answer was lost"], ["the first attempt", "running", "write /box/.git/index: no space left on device"]] as const)(
    "is stopped by a later pass when nobody knows whether it was opened for %s, and it couldn't be stopped then", async (_what, state, message) => {
      const failed = await failedStart(), box = folder(failed).providerLeaseId;
      if (state === "exhausted") openOnceElsewhere();
      const provider = openAnswerLost(box, state, message);
      expect(await settled(failed.id, "unreadable")).toMatchObject({ state: "unreadable" });
      expect([provider.lost, asleep.has(box)], "it is up").toEqual([true, false]);
      // Nobody's work waits for it: its earlier stop counts as before.
      expect(await leaseOf(failed.id)).toMatchObject(goesOn);
      await laterPasses();
      expect(await leaseOf(failed.id), "the provider is still away").toMatchObject(goesOn);
      expect(asleep.has(box)).toBe(false);
      provider.down = false;
      await laterPasses();
      expect(asleep.has(box), "it is stopped once the provider answers again").toBe(true);
      const lease = await leaseOf(failed.id);
      expect(lease).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" }, sandboxStopAndRetainReceipt: { confirmedAt: stoppedAt(lease) } } });
      expect(lease.metadata).not.toHaveProperty("sandboxOpenInDoubt");
      expect(lease.metadata).not.toHaveProperty("sandboxStopAndRetain");
      await laterPasses();
      expect(provider.stops, "and not asked again").toBe(1);
    }, 600_000);

  boxIt("keeps nobody waiting when it was opened for the copy and can't be stopped again", async () => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId;
    openOnceElsewhere();
    let noStop = true;
    refuses = method => noStop && method === "environmentStopLease";
    expect(await settled(failed.id, "captured")).toMatchObject({ state: "captured" });
    expect(await copies()).toHaveLength(1);
    // It is up, and nothing was started in it: its earlier stop counts as before. Only the note says that somebody has to stop it.
    expect([asked.filter(what => what !== "stop"), asleep.has(box)]).toEqual([["open"], false]);
    expect.soft(await leaseOf(failed.id)).toMatchObject({ ...goesOn, metadata: { ...goesOn.metadata, sandboxOpenInDoubt: { stops: expect.any(Number) } } });
    await t.say("And May, please.");
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let n = 0; n < 5 && !await t.heard("And May, please."); n++) {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await ended();
      await advanceStoredTimeBesideWork(t.db, 60_000);
    }
    expect(await t.heard("And May, please."), "answered while the provider still refuses each stop, once").toBe(1);
    const next = (await t.runs()).at(-1)!;
    noStop = false;
    await laterPasses();
    // The run that answered can have taken this very sandbox. Then the stop is its own.
    if (folder(next).providerLeaseId !== box) expect(asleep.has(box), "it is stopped once the provider does so again").toBe(true);
    expect((await leaseOf(failed.id)).metadata).not.toHaveProperty("sandboxOpenInDoubt");
  }, 600_000);

  boxIt("the earlier receipt releases the run but does not confirm the sandbox stopped after the copy", async () => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId;
    openOnceElsewhere();
    refuses = method => method === "environmentStopLease";
    expect(await settled(failed.id, "captured")).toMatchObject({ state: "captured" });
    const owed = await leaseOf(failed.id);
    expect(owed.metadata).toHaveProperty("sandboxOpenInDoubt");
    expect(asleep.has(box)).toBe(false);
    expect(hasRemoteTerminationReceipt(owed)).toBe(true);
    expect(hasConfirmedSandboxStopAndRetain(owed)).toBe(false);
    refuses = () => false;
    await laterPasses();
    expect(asleep.has(box)).toBe(true);
    expect(hasConfirmedSandboxStopAndRetain(await leaseOf(failed.id))).toBe(true);
  }, 600_000);

  boxIt("leaves the provider's refusal text out of the warning about the copy", async () => {
    const failed = await failedStart();
    openOnceElsewhere();
    const marker = "copy-refusal-detail";
    refuses = method => {
      if (method === "environmentResumeLease") throw refusal(marker + "x".repeat(4096));
      return false;
    };
    expect(await settled(failed.id, "unreadable")).toMatchObject({ state: "unreadable" });
    expect(unread).toBeGreaterThan(0);
    expect(inspect(vi.mocked(logger.warn).mock.calls, { depth: null })).not.toContain(marker);
  }, 600_000);

  boxIt.each(shares === "true" ? ["this server", "another server"] : ["this server"])(
    "leaves a sandbox alone while its next start awaits the resume reply, even on a sweep by %s", async where => {
      await t.say("Check March.");
      const [first] = await ended();
      expect(first!.status).toBe("succeeded");
      const server = where === "another server" ? await t.otherServer() : null;
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      const lease = await leaseOf(first!.id), box = lease.providerLeaseId!;
      // A reusable sandbox with the earlier stop back on record and the later stop due.
      const note = { since: new Date().toISOString(), stops: 0 };
      await t.db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date(),
        updatedAt: new Date(Date.now() - 120_000), metadata: { ...lease.metadata, sandboxOpenInDoubt: note,
          remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: box, state: "stopped" }) } })
        .where(eq(environmentLeases.id, lease.id));
      let during: { stops: number; lease: typeof lease } | undefined, stops = 0;
      t.provider.before = async (method, id) => {
        if (id !== box) return;
        if (method === "environmentStopLease") stops++;
        if (method !== "environmentResumeLease" || during) return;
        if (server) await server.sweep();
        else await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        during = { stops, lease: await leaseOf(first!.id) };
      };
      await t.say("And April, please.");
      const next = (await ended()).at(-1)!;
      expect(during).toMatchObject({ stops: 0, lease: { status: "released", metadata: { sandboxOpenInDoubt: note } } });
      expect(next.status).toBe("succeeded");
      expect(folder(next).providerLeaseId).toBe(box);
      expect(await t.heard("And April, please.")).toBe(1);
    }, 600_000);

  boxIt("is not stopped after such an opening once another run has it", async () => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId, other = (await t.runs())[0]!.id;
    openOnceElsewhere();
    const provider = openAnswerLost(box, "exhausted", "boat_unavailable: the answer was lost");
    expect(await settled(failed.id, "unreadable")).toMatchObject({ state: "unreadable" });
    expect(await leaseOf(failed.id)).toMatchObject({ ...goesOn, metadata: { ...goesOn.metadata, sandboxOpenInDoubt: { stops: expect.any(Number) } } });
    await t.db.execute(sql`insert into environment_leases select (jsonb_populate_record(lease, jsonb_build_object('id', gen_random_uuid(), 'status', 'retained', 'heartbeat_run_id', ${other}::text,
      'acquired_at', now()))).* from environment_leases lease where heartbeat_run_id = ${failed.id}`);
    provider.down = false;
    await laterPasses();
    expect([provider.stops, asleep.has(box)]).toEqual([0, false]);
    expect((await leaseOf(failed.id)).metadata, "the stop is that run's now").not.toHaveProperty("sandboxOpenInDoubt");
  }, 600_000);

  boxIt.each(["is still up", "sleeps all the same"] as const)("is read when no stop of it is on record and it %s", async how => {
    const failed = await failedStart(), box = folder(failed).providerLeaseId;
    openOnceElsewhere();
    // As after a server that ended before it stopped the box, or before it wrote that down. A provider can also stop one by itself.
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      const answer = await call(plugin, method, params, ...rest);
      if (how === "is still up" && method === "environmentStopLease" && (await holds()).some(hold => hold.state === "running")) asleep.delete(box);
      return answer;
    };
    await onHold(noStopOnRecord(failed.id));
    expect(await settled(failed.id, "captured")).toMatchObject({ state: "captured" });
    expect(await copies()).toHaveLength(1);
    // A box that is up is read as it is, unless the cleanup of its run stops it first: then it is opened like any other.
    if (how === "is still up") expect([["stop"], ["stop", "open", "stop"]]).toContainEqual(asked);
    else expect(asked.slice(0, 4)).toEqual(["refused", "stop", "open", "stop"]);
    expect(asleep.has(box)).toBe(true);
    expect(await leaseOf(failed.id)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 600_000);
});
