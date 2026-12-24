// Fork: a start that falls at the check of the agent's files in the box never had a Runner. Its record says so (its coordinator was
// never claimed), so it costs the task neither its folder nor its conversation, also when the provider stays down longer than the server
// waits for it. A set-up command of that start may have written into the folder: then the folder is still given up, and with it the
// conversation that can only be opened there: the task goes on in a new one. So it does when the saved conversation is gone from the
// store for good, which such a start finds out as well. Real queue, worker,
// PostgreSQL, executor and Runner; only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { existsSync } from "node:fs";
import { readdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { getStorageService } from "../../storage/index.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { LOST_SAVE, SAVED_CONVERSATION_LOST_REASON } from "./unread-saved-conversation.fork.js";

type Call = (plugin: string, method: string, params: { args?: string[] }, ...rest: unknown[]) => Promise<unknown>;

describeEmbeddedPostgres("a start cut off at the check of the agent's files", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  // The start that finds the saved conversation gone from the store is not claimed either. Kept on that conversation, every later start of
  // the server would end the same way, one after the other without end. So it is with a save that is there and can't be opened, whatever is wrong with it.
  // That is believed when a second look finds the same, and the storage gives out the saved conversation of another task meanwhile
  // (unread-saved-conversation.fork.ts).
  // Nor does its sandbox still stand, or an earlier save open: either would keep the conversation (earlier-save.fork.ts).
  // Trouble of the server itself says nothing against the save.
  boxIt.each([["is gone for good", "a new"], ["is not the one that was saved", "a new"], ["has a key that can't be opened", "a new"], ["finds the server's disk full", "the same"]] as const)(
    "when the saved conversation %s, the task goes on in %s one", async (how, goesOnIn) => {
    const other = await refusingSandboxTask(fixture);
    try {
      await other.say("Check January.");
      await other.drain();
      await expect.poll(async () => (await other.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, other.issueId))).map(row => row.status),
        { timeout: 15_000 }).toContain("current");
    } finally { await other.close(); }
    const t = await refusingSandboxTask(fixture, { agentFiles: true }), { secondLookMs, atOnce } = LOST_SAVE;
    try {
      LOST_SAVE.secondLookMs = 0;
      LOST_SAVE.atOnce = 10; // These cases lose one after the other.
      for (const words of ["Check March.", "Check April too."]) { await t.say(words); await t.drain(); }
      const second = (await t.runs())[1]!, [box] = t.boxes.keys(), lease = eq(environmentLeases.providerLeaseId, box!);
      expect(second.status, second.error ?? "second turn").toBe("succeeded");
      await expect.poll(async () => {
        await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        return (await t.db.select().from(environmentLeases).where(lease)).some(row =>
          (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state === "stopped");
      }, { timeout: 60_000 }).toBe(true);
      const saves = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
      expect(saves.filter(row => row.status === "current").map(row => row.runId)).toEqual([second.id]);
      const storage = getStorageService(), full = await writeFile("/dev/full", "x").catch((error: unknown) => error), read = storage.getObject;
      const disk = goesOnIn === "the same" ? vi.spyOn(storage, "getObject").mockImplementation((company, key, options) => key.includes("/native-harness-backups/") ? Promise.reject(full) : read(company, key, options)) : null;
      if (!disk) for (const { id, reference } of saves) {
        if (how === "is gone for good") await getStorageService().deleteObject(t.companyId, String(reference.objectKey));
        // The bytes, or the record of their key, are those of nothing.
        else await t.db.update(nativeHarnessBackups).set({ reference: { ...reference, ...how === "is not the one that was saved" ? { sha256: "0".repeat(64) }
          : { material: { ...reference.material as Record<string, unknown>, tag: Buffer.alloc(16).toString("base64") } } } }).where(eq(nativeHarnessBackups.id, id));
      }
      const forgetOwnCopy = async () => {
        for (const session of await readdir(t.controller)) await rm(join(t.controller, session, "failover-backups", "current"), { recursive: true, force: true });
      };
      await forgetOwnCopy();
      t.provider.beforeArchive = forgetOwnCopy;
      if (!disk) for (const [id, lost] of t.boxes) { t.boxes.delete(id); await lost.stop(); }
      await t.say("And May?");
      await t.drain();
      const fallen = (await t.runs())[2]!;
      expect(fallen.status, "the start that found it so").toBe("failed");
      disk?.mockRestore();
      const later = new Date(Date.now() + 20 * 60_000);
      const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
      // Like the real plug-ins, a box resumed for one folder names that folder.
      t.provider.reopenRecordedFolder = true;
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      await expect.poll(async () => {
        // The server also saves the folder of such a start, and the task goes on once that is over.
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
        await settleUnrecoverableExecutions(t.db, later);
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(later);
        await t.drain();
        const all = await t.runs();
        return all.at(-1)!.status === "succeeded" || all.length > 7;
      }, { timeout: 90_000, interval: 250 }).toBe(true);
      const last = (await t.runs()).at(-1)!;
      expect(last.status, await seen()).toBe("succeeded");
      expect(last.nativeSessionId === second.nativeSessionId, await seen()).toBe(goesOnIn === "the same");
      expect(await t.heard("And May?"), "the message is answered once").toBe(1);
      expect((await t.opens()).filter(open => open.event === "start"), "one new conversation, or none").toHaveLength(goesOnIn === "the same" ? 1 : 2);
      const said = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(comment => JSON.stringify([comment.body, comment.metadata]));
      expect(said.filter(text => text.includes(SAVED_CONVERSATION_LOST_REASON)), "the person reads why, once").toHaveLength(goesOnIn === "the same" ? 0 : 1);
      // It goes on there, and nothing of a conversation that was left starts again.
      await t.say("And June?");
      await t.drain();
      expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: last.nativeSessionId });
      expect((await t.opens()).filter(open => open.event === "start")).toHaveLength(goesOnIn === "the same" ? 1 : 2);
    } finally { Object.assign(LOST_SAVE, { secondLookMs, atOnce }); await t.close(); }
  }, 280_000);

  boxIt.each([
    ["a task keeps folder and conversation when the provider is back soon", false, 0, null],
    ["a task keeps both when the provider stays down longer than the server waits", false, 30, null],
    ["a chat keeps both when the provider stays down longer than the server waits", true, 30, null],
    // Before the cases that leave a waiting run behind: a server that shares its work takes those up as well.
    ["a task keeps both on a server that shares its work", false, 30, null],
    ["a task goes on in a new conversation when no new sandbox may open the saved one", false, 0, null],
    ["a set-up command of that start still gives the folder up", false, 30, "echo made > provisioned.txt"],
    ["so does a set-up command that left a process running", false, 30, "(sleep 30; echo late > provisioned.txt) >/dev/null 2>&1 &"],
    ["an operation of the run before that is still under way on the folder gives it up too", false, 30, "of the run before"],
    ["an operation of the run before gives the folder up on a server that shares its work too", false, 30, "of the run before"],
    // Last: the passes of a later case would start its task again, and its set-up command would hold them up.
    ["a set-up command still under way when the provider went down refuses too, and the rescue takes a full save", false, 0, "echo half > provisioned.txt; sleep 600"],
  ] as const)("%s", async (label, chat, minutesDown, command) => {
    const operationBefore = command === "of the run before", setUpCommand = operationBefore ? null : command;
    const t = await refusingSandboxTask(fixture, { agentFiles: true }), crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    if (label.includes("shares its work")) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const manager = t.pluginWorkerManager as unknown as { call: Call }, original = manager.call;
    // Like the real plug-ins, a box resumed for one folder names that folder.
    t.provider.reopenRecordedFolder = true;
    const launches: Array<{ generation: number; attempt: number }> = [];
    const call: Call = async (plugin, method, params, ...rest) => {
      // The command that launches a Runner names the Runner's instance. What does the database say of its run at that moment?
      if (method === "environmentExecute" && (params.args ?? []).join(" ").includes("runner_instance_id=$3; child_script=$4")) {
        const [run] = (await t.runs()).filter(row => row.status === "running");
        const [row] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run!.id));
        launches.push({ generation: row?.controllerGeneration ?? 0, attempt: row?.attempt ?? 0 });
      }
      return original(plugin, method, params, ...rest);
    };
    manager.call = call;
    const folderOf = (run: typeof heartbeatRuns.$inferSelect) => (run.runnerProfileJson as { remoteWorkspace?: { remoteCwd?: string } }).remoteWorkspace?.remoteCwd;
    try {
      const context = chat ? { conversationSessionGeneration: 0 } : {};
      if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
        .where(eq(issues.id, t.issueId));
      for (const words of ["Check March.", "Check April too."]) { await t.say(words, context); await t.drain(); }
      const second = (await t.runs())[1]!, [box] = t.boxes.keys(), lease = eq(environmentLeases.providerLeaseId, box!);
      expect(second.status, second.error ?? "second turn").toBe("succeeded");
      await expect.poll(async () => {
        await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        return (await t.db.select().from(environmentLeases).where(lease)).some(row =>
          (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state === "stopped");
      }, { timeout: 60_000 }).toBe(true);
      expect(await t.db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.status, "current")))
        .toContainEqual({ runId: second.id });

      const space = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, t.companyId))).find(row => row.sourceIssueId === t.issueId)!;
      if (setUpCommand) {
        const { id, metadata } = await space();
        await t.db.update(executionWorkspaces).set({ metadata: { ...metadata, config: { ...(metadata as { config?: object }).config, runtimeProvisionCommand: setUpCommand } } })
          .where(eq(executionWorkspaces.id, id));
      }

      // The provider answers until the agent's files are looked at in the box. From there on it is down.
      let down = false, underWay = false;
      manager.call = async (plugin, method, params, ...rest) => {
        down ||= method === "environmentExecute" && (params.args ?? []).join(" ").includes(setUpCommand && !minutesDown ? setUpCommand : "const probe=");
        if (!down) return call(plugin, method, params, ...rest);
        // The set-up command does run in the box, and nobody hears how it goes on.
        if (setUpCommand && !minutesDown && !underWay && method === "environmentExecute") {
          underWay = true;
          void call(plugin, method, params, ...rest).catch(() => undefined);
          await expect.poll(() => existsSync(t.boxes.get(box!)!.outside(join(folderOf(second)!, "provisioned.txt"))), { timeout: 10_000 }).toBe(true);
        }
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: method === "environmentExecute"
          ? "Boat command result_unconfirmed, evidence=unknown (possibly ran)." : "Boat request failed: 502 Bad Gateway" });
      };
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed", payload: { issueId: t.issueId },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.continuation_recovery", ...context } });
      await t.drain();
      expect(down, "the start reached the check").toBe(true);
      if (setUpCommand && !minutesDown) {
        const [cut] = (await t.db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, (await t.runs())[2]!.id))).filter(row => row.phase === "remote_workspace_provision");
        expect(cut, "nobody knows whether the command ended").toMatchObject({ status: "running", metadata: { uncertain: true } });
        manager.call = call;
        const before = ((await space()).metadata as { remoteWorkspace: { snapshotId: string } }).remoteWorkspace.snapshotId;
        const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
        await expect.poll(async () => {
          await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
          await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true });
          await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
          return ((await space()).metadata as { remoteWorkspace: { dirty: boolean } }).remoteWorkspace.dirty;
        }, { timeout: 60_000 }).toBe(false);
        const { remoteWorkspace, remoteWorkspaceUnchangedBaseline } = (await space()).metadata as { remoteWorkspace: { snapshotId: string }; remoteWorkspaceUnchangedBaseline?: { releasedAt?: string } };
        expect(remoteWorkspaceUnchangedBaseline?.releasedAt, "never handed on as unchanged").toBeUndefined();
        expect(remoteWorkspace.snapshotId, "a full save").not.toBe(before);
        expect((await t.db.select().from(workspaceOperations).where(eq(workspaceOperations.executionWorkspaceId, (await space()).id)))
          .filter(row => row.metadata?.snapshotId === remoteWorkspace.snapshotId && row.metadata?.boundary === "final"), "saved by the rescue").toHaveLength(1);
        return;
      }
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      const saves = async () => {
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      };
      const third = (await t.runs())[2]!;
      expect(third).toMatchObject({ status: "failed", errorCode: "native_continuation_requires_reconciliation", runtimeMode: "native" });
      expect((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, third.id)))[0], "never claimed")
        .toMatchObject({ attempt: 0, controllerGeneration: 0, resultId: null });

      // As if only a start that fell before its turn had saved: that is refused at the same place, also before a Runner is claimed.
      const refused = label.includes("may open the saved one");
      if (refused) await t.db.update(heartbeatRuns).set({ error: "runner_harness_state_mismatch: backup_without_reusable_lease" }).where(eq(heartbeatRuns.id, third.id));

      // The save of the run before never said how it ended. Only its row tells that something may still write into the folder.
      if (operationBefore) await t.db.insert(workspaceOperations).values({ companyId: t.companyId, executionWorkspaceId: (await space()).id,
        heartbeatRunId: second.id, issueId: t.issueId, phase: "remote_workspace_snapshot", status: "running", startedAt: new Date() });
      if (minutesDown) await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
      // A server also tries to save the folder's files meanwhile, each time in vain. The time it has for that is over here.
      const saving = async () => (await t.holds()).filter(hold => ["scheduled", "running", "awaiting_evidence"].includes((hold.evidence.systemRecovery as { state?: string } | undefined)?.state ?? ""));
      if (minutesDown) for (await saves(); (await saving()).length; await saves()) for (const hold of await saving()) {
        const ended = Date.now() - 1_000;
        await t.db.update(issueRecoveryActions).set({ evidence: { ...hold.evidence, systemRecovery: { ...hold.evidence.systemRecovery as object, nextAttemptAt: ended, deadlineAt: ended } } }).where(eq(issueRecoveryActions.id, hold.id));
      }
      if (minutesDown) await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutesDown * 60_000));
      const givenUp = async () => ((await space()).metadata as { remoteWorkspaceAbandonedEpochs?: unknown[] }).remoteWorkspaceAbandonedEpochs?.length ?? 0;
      if (command) expect(await givenUp(), "something else may have written into the folder").toBe(1);
      else expect.soft(await givenUp(), "the folder was given up").toBe(0);

      // The provider is back; the server goes on by itself. These are its own passes, each wait it recorded taken as over.
      manager.call = call;
      const later = new Date(Date.now() + 2 * 60 * 60_000);
      await expect.poll(async () => {
        await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{pendingCleanupRetryAfterMs}', '0')` }).where(eq(environmentLeases.status, "pending_cleanup"));
        await saves();
        await settleUnrecoverableExecutions(t.db, later);
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.reconcileStrandedAssignedIssues();
        await t.heartbeat.promoteDueScheduledRetries(later);
        await t.drain();
        const all = await t.runs();
        return all.length > 3 && all.every(run => ["succeeded", "failed"].includes(run.status));
      }, { timeout: 90_000, interval: 250 }).toBe(true);
      const runs = await t.runs(), last = runs.at(-1)!, turns = await t.turns(), opens = await t.opens();
      const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} folder=${folderOf(run)}`).join("\n");
      expect.soft(last.status, seen).toBe("succeeded");
      if (command) {
        expect.soft(folderOf(last), "a new folder").not.toBe(folderOf(second));
        await t.say("And May?", context);
        await t.drain();
        expect.soft((await t.runs()).at(-1)!.status).toBe("succeeded");
        expect(await t.heard("And May?"), "the next message is answered").toBe(1);
        return;
      }
      if (refused) {
        expect(last.nativeSessionId, seen).not.toBe(second.nativeSessionId);
        await t.say("And May?", context);
        await t.drain();
        expect(await t.heard("And May?"), "the next message is answered").toBe(1);
        return;
      }
      expect.soft(last.nativeSessionId, seen).toBe(second.nativeSessionId);
      expect.soft(folderOf(last), seen).toBe(folderOf(second));
      expect.soft(opens.every(open => open.thread === opens[0]!.thread), "one provider conversation").toBe(true);
      expect.soft(turns.map(turn => turn.before), "each turn knew every turn before it").toEqual(turns.map((_turn, n) => n));
      expect(launches.length, "a Runner was launched").toBeGreaterThan(0);
      expect(launches.every(launch => launch.generation > 0 && launch.attempt > 0), `each run was claimed before its Runner was launched: ${JSON.stringify(launches)}`).toBe(true);
    } finally { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcessWork); manager.call = original; await t.close(); }
  }, 240_000);
});
