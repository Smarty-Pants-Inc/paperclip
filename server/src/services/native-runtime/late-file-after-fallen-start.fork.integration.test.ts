// Fork: turn one leaves a program running. The turn is saved, then that program changes a file in the task's folder. The next start
// falls before its turn and the folder is handed on as unchanged, because its records name no writer. The box owes a look at the folder
// before it is stopped, so the change is there for the next turn even when that box is gone. Real server code, PostgreSQL, executor and
// Runner; the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { existsSync } from "node:fs";
import { copyFile, readdir, rename, stat, utimes } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agentRoutes } from "../../routes/agents.js";
import { agents, createDb, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issueComments, issues, nativeHarnessBackups, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { runOwnerFenceHeldSql } from "../remote-workspace-writer-hold.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { checkOldRetainedFolders } from "../remote-workspace-folder-recovery.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { nativeWorkspaceExportPendingForLease } from "./native-workspace-finalization-state.js";
import { hasConfirmedSandboxStopAndRetain } from "../sandbox-stop-and-retain.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

type Call = (plugin: string, method: string, params: any, ...rest: unknown[]) => Promise<any>;

type Change = "new file" | "file gone" | "nothing" | "still loading" | "ten days" | "ten days, a failed start" | "two servers" | "another box" | "a Stop" | "replaced box" | "a Stop, replaced box" | "crashed box" | "provider says files missing";
/** What a wake does to a folder: every file is another one with the same content, and its time is in whole seconds until it is read. */
async function wake(folder: string) {
  for (const entry of await readdir(folder, { withFileTypes: true, recursive: true })) {
    const file = join(entry.parentPath, entry.name);
    if (!entry.isFile() || file.includes("/.paperclip-runtime/")) continue;
    const { atimeMs, mtimeMs } = await stat(file);
    await copyFile(file, `${file}.woken`); await rename(`${file}.woken`, file); await utimes(file, atimeMs / 1000, Math.floor(mtimeMs / 1000));
  }
}

describeEmbeddedPostgres("a folder changed after the last save by a program the turn left running", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each([
    ["a new file is there for the next turn, with a configuration row", "new file", true, false],
    ["a new file is there for the next turn, without one", "new file", false, false],
    ["a new file is saved once when two servers clean up at the same moment", "two servers", true, false],
    ["a new file is there when the next start gets another box before the old one was looked at", "another box", true, false],
    ["a new file is there when the old box was replaced and stands, and the next start asks it", "replaced box", true, false],
    ["a new file is there in another box when a person stopped that start before its first turn", "a Stop", true, false],
    ["a new file is there after such a Stop when the old box was replaced and stands, and it is stopped again at once", "a Stop, replaced box", true, false],
    ["a box that lost most of its files in a crash is not saved over the last save, and is retained", "crashed box", true, false],
    ["a box whose provider says that files are missing is not saved, however few they are", "provider says files missing", true, false],
    ["a file that is gone stays gone", "file gone", false, false],
    ["a woken folder where nothing changed keeps the saved files", "nothing", true, false],
    ["a file that a loading disk does not show yet is not taken for deleted", "still loading", true, false],
    ["a box that owes a look is woken for it after ten days, though nobody asked", "ten days", true, false],
    ["a box that owes a look is woken for it after ten days, though a later start failed before it had a box", "ten days, a failed start", true, false],
    ["a failed look keeps the conversation and tells the person once", "new file", true, true],
  ] as const)("%s", async (_label, change: Change, saved, lookFails) => {
    const t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    const stops = change === "a Stop" || change === "a Stop, replaced box";
    const manager = t.pluginWorkerManager as unknown as { call: Call }, provider = manager.call;
    const call: Call = async (plugin, method, params, ...rest) => change === "provider says files missing" && method === "environmentInspectLease"
      ? { providerLeaseId: params.providerLeaseId, state: "active", files: "missing" } : provider(plugin, method, params, ...rest);
    manager.call = call;
    const folderOf = (run: typeof heartbeatRuns.$inferSelect) => (run.runnerProfileJson as any)?.remoteWorkspace?.remoteCwd as string;
    const metadata = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, t.companyId))).find(row => row.sourceIssueId === t.issueId)!.metadata as any;
    try {
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
      const crashed = change === "crashed box" || change === "provider says files missing";
      const [box] = t.boxes.keys(), folder = folderOf(first!), late = join(folder, "late.txt"), early = join(folder, "early.txt");
      // A file of an earlier turn, taken into the save by a second turn.
      await call("", "environmentExecute", { providerLeaseId: box, command: "sh", args: ["-c", `echo early > '${early}'; ${change === "file gone" || crashed ? `cd '${folder}' && for n in $(seq 1 30); do echo $n > ledger-$n.txt; done` : "true"}`] });
      await t.say("Check April too."); await t.drain();
      const second = (await t.runs())[1]!;
      expect(second.status, second.error ?? "second turn").toBe("succeeded");
      const save = (await metadata()).remoteWorkspace.snapshotId as string;
      // The program is a real process of the box. It writes when it is told to, which is after the save.
      await call("", "environmentExecute", { providerLeaseId: box, command: "sh", args: ["-c",
        `mkfifo /box/now; (read go </box/now; ${["new file", "ten days", "ten days, a failed start", "two servers", "another box", "a Stop", "replaced box", "a Stop, replaced box"].includes(change) ? `echo late > '${late}'` : change === "file gone" ? `rm '${early}'` : change === "crashed box" ? `rm '${folder}'/ledger-?.txt '${folder}'/ledger-1?.txt` : crashed ? `rm '${folder}'/ledger-1.txt` : "true"}; touch /box/done) >/dev/null 2>&1 &`] });
      // The warm session closes when its time is over. The box, and the program in it, run on.
      await closeWarmNativeSessionsForEnvironment({ environmentId: t.environmentId, reason: "warm native session idle timeout" } as never);
      await call("", "environmentExecute", { providerLeaseId: box, command: "sh", args: ["-c", "echo go >/box/now"] });
      await expect.poll(() => existsSync(t.boxes.get(box!)!.outside("/box/done")), { timeout: 10_000 }).toBe(true);
      await wake(t.boxes.get(box!)!.outside(folder));
      if (saved) await t.db.update(environments).set({ updatedAt: new Date() }).where(eq(environments.id, t.environmentId));

      let down = false, stopping: Promise<number> | undefined;
      manager.call = async (plugin, method, params, ...rest) => {
        down ||= method === "environmentExecute" && (params.args ?? []).join(" ").includes("const cwd=fs.realpathSync(");
        if (!down) return call(plugin, method, params, ...rest);
        // The person presses Stop while the start is at this command. The provider is well, and the command ends.
        if (stops) {
          if (!stopping) {
            const app = express(), run = (await t.runs())[2]!;
            const { retireLowSpaceReusableSandbox } = await import("../full-reusable-sandbox.js");
            const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
            if (change === "a Stop") expect(await retireLowSpaceReusableSandbox(t.db, lease as never, run.id), "taken out of reuse").toBe(true);
            app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never; next(); });
            app.use("/api", agentRoutes(t.db));
            stopping = request(app).post(`/api/heartbeat-runs/${run.id}/cancel`).send({}).then(response => response.status);
            await expect.poll(async () => (await t.runs())[2]!.status, { timeout: 30_000 }).toBe("cancelled");
          }
          return call(plugin, method, params, ...rest);
        }
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
      };
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed", payload: { issueId: t.issueId },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.continuation_recovery" } });
      await t.drain();
      const fallen = (await t.runs())[2]!;
      if (stops) expect(await stopping, "the Stop was taken").toBe(200);
      expect(fallen, "the start fell before its turn").toMatchObject(stops ? { status: "cancelled" } : { status: "failed", errorCode: "adapter_failed" });
      expect((await t.db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, fallen.id))).map(row => row.phase)).toEqual(saved ? ["workspace_config_freshness"] : []);
      await expect.poll(async () => (await t.db.select({ held: runOwnerFenceHeldSql() }).from(heartbeatRuns).where(eq(heartbeatRuns.id, fallen.id)))[0]!.held, { timeout: 60_000 }).toBe(false);
      if (!stops) await expect.poll(async () => {
        await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true });
        return (await metadata()).remoteWorkspace.dirty;
      }, { timeout: 60_000 }).toBe(false);
      const savedId = async () => (await metadata()).remoteWorkspace.snapshotId as string;
      // After a Stop it is the next start that hands the folder on, when it takes it over. The box is asleep by then, and out of reuse.
      if (stops) {
        expect((await metadata()).remoteWorkspace, "not handed on yet").toMatchObject({ dirty: true, writerRunId: fallen.id });
      } else {
      expect((await metadata()).remoteWorkspace, "handed on as it is").toMatchObject({ dirty: false, writerRunId: null, snapshotId: save });
      }

      // The provider is back and stops the box. When the next start asks for that box, it does not exist any more.
      manager.call = lookFails ? async (plugin, method, params, ...rest) => {
        // Ordinary acquisition declines this box. Folder-only resume can
        // still wake it, but commands fail. This isn't confirmed absence.
        if (method === "environmentResumeLease" && params.requestedCwd && params.providerLeaseId === box) {
          const resume = t.provider.resume;
          try { t.provider.resume = undefined; return await call(plugin, method, params, ...rest); }
          finally { t.provider.resume = resume; }
        }
        if (method === "environmentExecute" && (params.lease?.providerLeaseId ?? params.providerLeaseId) === box)
          throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command refused." });
        return call(plugin, method, params, ...rest);
      } : call;
      t.provider.resume = () => "expired";
      // A woken box that still loads its disk: a file is not there until the wait for the real disk is over.
      const shown = t.boxes.get(box!)!.outside(early);
      if (change === "still loading") {
        await rename(shown, `${shown}.loading`); await rename(`${shown}.loading`, join(t.boxes.get(box!)!.outside("/box"), "loading.txt"));
        manager.call = async (plugin, method, params, ...rest) => {
          const answer = await call(plugin, method, params, ...rest);
          if (method === "environmentExecute" && (params.args ?? []).join(" ").includes("waitedMs")) await rename(join(t.boxes.get(box!)!.outside("/box"), "loading.txt"), shown);
          return answer;
        };
      }
      // The look fails when the box is stopped. Then nobody asks for ten days.
      if (change === "ten days" || change === "ten days, a failed start") {
        const termination = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box!)))
          .map(row => (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state);
        const asked: string[] = [];
        t.provider.resume = undefined;
        await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
        manager.call = async (plugin, method, params, ...rest) => {
          if (method === "environmentExecute") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command refused." });
          return call(plugin, method, params, ...rest);
        };
        await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return termination(); }, { timeout: 30_000 }).toContain("stopped");
        expect(await savedId()).toBe(save);
        manager.call = async (plugin, method, params, ...rest) => {
          if (["environmentResumeLease", "environmentStopLease"].includes(method) || method === "environmentExecute" && (params.args ?? []).join(" ").includes("waitedMs")) asked.push(method);
          return call(plugin, method, params, ...rest);
        };
        // The hourly limit is kept for each database client. A client of its own scans at once, like another server.
        const anotherClientsScan = () => checkOldRetainedFolders(createDb(fixture.current.temporary.connectionString), environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
        const age = (days: number) => t.db.execute(sql`update environment_leases set metadata = jsonb_set(metadata, '{remoteFolderCheck,since}',
          to_jsonb(${new Date(Date.now() - days * 86_400_000).toISOString()}::text)) where provider_lease_id = ${box!} and metadata ? 'remoteFolderCheck'`);
        if (change === "ten days, a failed start") {
          // The provider gives no box, so this start claims the folder and ends without one. While it runs, a look stays away.
          let refuse!: () => void;
          const refused = new Promise<void>(resolve => { refuse = resolve; }), plain = manager.call;
          manager.call = async (plugin, method, params, ...rest) => {
            if (!["environmentAcquireLease", "environmentResumeLease"].includes(method)) return plain(plugin, method, params, ...rest);
            await refused;
            throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat start refused." });
          };
          await t.db.update(agents).set({ status: "idle" }).where(eq(agents.id, t.agentId));
          await t.say("Only May, please.");
          const start = t.drain();
          await expect.poll(async () => (await metadata()).remoteWorkspace.writerRunId, { timeout: 30_000 }).toEqual(expect.any(String));
          const claimed = (await metadata()).remoteWorkspace;
          await age(10);
          await anotherClientsScan();
          expect((await metadata()).remoteWorkspace, "a look leaves a start alone that is still at work").toEqual(claimed);
          refuse(); await start;
          expect((await t.runs()).at(-1)).toMatchObject({ id: claimed.writerRunId, status: "failed" });
          await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
          expect((await metadata()).remoteWorkspace, "the ended start is still named as the writer").toEqual(claimed);
          // The next day. A repository that an earlier start could not add is noted on the workspace. The look must not take that note away.
          await t.db.execute(sql`update environment_leases set metadata = metadata #- '{remoteFolderCheck,lastAttempt}' where provider_lease_id = ${box!}`);
          await t.db.execute(sql`update execution_workspaces set metadata = jsonb_set(metadata, '{remoteWorkspaceSnapshotRepositories}',
            ${JSON.stringify({ snapshotId: save, repositories: [], pendingSetupRunId: claimed.writerRunId })}::jsonb) where metadata#>>'{remoteWorkspace,writerRunId}' = ${claimed.writerRunId}`);
          manager.call = plain; asked.length = 0;
        }
        await age(9); await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        expect(asked, "nine days: not yet").toEqual([]);
        await age(10); await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        expect(asked, "a second cleanup in the same hour does not rescan").toEqual([]);
        expect(await savedId()).toBe(save);
        // A new server gets its first pass without waiting out the first
        // server's hourly throttle. The per-lease daily claim is shared.
        if (change === "ten days") await (await t.otherServer()).sweep();
        else await anotherClientsScan();
        await expect(call("", "environmentExecute", { providerLeaseId: box, command: "true", args: [] }))
          .rejects.toThrow("the box is stopped");
        expect(await termination()).toContain("stopped");
        expect(await savedId()).not.toBe(save);
        if (change === "ten days, a failed start") {
          const after = await metadata();
          expect(after.remoteWorkspace).toMatchObject({ dirty: false, writerRunId: null });
          expect(after.remoteWorkspaceFolderCheck, "nothing is owed any more").toBeUndefined();
          expect(after.remoteWorkspaceSnapshotRepositories, "the unfinished set-up is still noted").toMatchObject({ snapshotId: await savedId(), pendingSetupRunId: expect.any(String) });
          // This task has no such repository, so the next start could not follow the note.
          await t.db.execute(sql`update execution_workspaces set metadata = metadata #- '{remoteWorkspaceSnapshotRepositories,pendingSetupRunId}'
            where metadata#>>'{remoteWorkspace,snapshotId}' = ${await savedId()}`);
        }
        manager.call = call; t.provider.resume = () => "expired";
        await t.db.update(agents).set({ status: "idle" }).where(eq(agents.id, t.agentId));
        await t.say(change === "ten days" ? "Only May, please." : "And June?");
      }
      // The old box is out of reuse. It refuses the look at its stop and answers again later, so only the next start, in another box, asks it.
      if (change === "another box" || change === "replaced box" || crashed) {
        const { retireLowSpaceReusableSandbox } = await import("../full-reusable-sandbox.js");
        const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, fallen.id));
        if (change !== "replaced box") expect(await retireLowSpaceReusableSandbox(t.db, lease as never, fallen.id), "taken out of reuse").toBe(true);
        t.provider.resume = undefined;
        await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
        if (!crashed) manager.call = async (plugin, method, params, ...rest) => {
          if (method === "environmentExecute") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command refused." });
          return call(plugin, method, params, ...rest);
        };
        const stopped = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, lease!.id))).map(row => row.status);
        await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return stopped(); }, { timeout: 30_000 }).toEqual(["released"]);
        expect(await savedId()).toBe(save);
        const woken: string[] = [];
        manager.call = async (plugin, method, params, ...rest) => {
          // The replaced box refuses the wake of the start that wants to work in it. For one folder by name it answers.
          if (change === "replaced box" && method === "environmentResumeLease" && params.providerLeaseId === box && !params.requestedCwd)
            throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "resume refused" });
          if (method === "environmentResumeLease") woken.push(params.providerLeaseId);
          return call(plugin, method, params, ...rest);
        };
        await t.db.update(agents).set({ status: "idle" }).where(eq(agents.id, t.agentId));
        await t.say("Only May, please."); await t.drain();
        expect((await t.runs()).at(-1)!.status, "the next start ran before any other clean-up").toBe("succeeded");
        if (crashed) {
          await expect(call("", "environmentExecute", { providerLeaseId: box, command: "true", args: [] }), "asleep again when the start goes on").rejects.toThrow("the box is stopped");
          const next = [...t.boxes].find(([id]) => id !== box)![1], names = await readdir(next.outside(folder));
          expect(names.filter(name => name.startsWith("ledger-")), "every file is there").toHaveLength(30);
          expect([...t.boxes.keys()], "the old box is kept").toContain(box);
          await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
          const [held] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, lease!.id));
          expect(hasConfirmedSandboxStopAndRetain(held!), "the provider's stop receipt survives").toBe(true);
          expect(await nativeWorkspaceExportPendingForLease(t.db, held!), "destructive cleanup still refused").toBe(true);
          expect([...t.boxes.keys()]).toContain(box);
          await expect(call("", "environmentExecute", { providerLeaseId: box, command: "true", args: [] }), "but it does not run on").rejects.toThrow("the box is stopped");
          // A failed capture is recoverable under the ordinary interrupted-files hold.
          expect((await t.runs()).at(-1)!.nativeSessionId).toBe(first!.nativeSessionId);
          const said = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(row => row.body.includes("may be missing"));
          expect(said, "the person was told once").toHaveLength(1);
          return;
        }
        expect(woken, "the old box was woken for the look").toContain(box);
        expect([...t.boxes.keys()].some(id => id !== box)).toBe(true);
        expect(await savedId()).not.toBe(save);
        if (change === "replaced box") await expect(call("", "environmentExecute", { providerLeaseId: box, command: "true", args: [] }), "asleep again").rejects.toThrow("the box is stopped");
      }
      // Two servers, each a process of its own, clean up at the same moment.
      if (change === "two servers") {
        const other = await t.otherServer();
        await Promise.all([t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }), other.sweep()]);
        const saves = await t.db.select().from(workspaceOperations).where(eq(workspaceOperations.executionWorkspaceId,
          (fallen.runnerProfileJson as { remoteWorkspace: { workspaceId: string } }).remoteWorkspace.workspaceId));
        const latest = await savedId();
        expect(latest).not.toBe(save);
        expect(saves.filter(row => row.status === "succeeded" && row.phase === "remote_workspace_snapshot"
          && row.metadata?.snapshotId === latest)).toHaveLength(1);
      }
      // A Stop starts nothing by itself: the person writes.
      if (stops) { t.provider.resume = undefined; await t.say("Only May, please."); }
      if (change === "a Stop, replaced box") {
        // Refused to the start that wants to work in it. For one folder by name it answers.
        manager.call = async (plugin, method, params, ...rest) => {
          if (method === "environmentResumeLease" && params.providerLeaseId === box && !params.requestedCwd)
            throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "resume refused" });
          return call(plugin, method, params, ...rest);
        };
        await t.drain();
        expect((await t.runs()).at(-1)!.status, "the next start ran before any other clean-up").toBe("succeeded");
        await expect(call("", "environmentExecute", { providerLeaseId: box, command: "true", args: [] }), "asleep again").rejects.toThrow("the box is stopped");
      }
      await expect.poll(async () => {
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await t.drain();
        const runs = await t.runs();
        return runs.length > 3 && runs.every(run => ["succeeded", "failed", "cancelled"].includes(run.status));
      }, { timeout: 60_000, interval: 250 }).toBe(true);
      const last = (await t.runs()).at(-1)!, next = [...t.boxes].find(([id]) => id !== box)?.[1];
      const has = (path: string) => Boolean(next && existsSync(next.outside(path)));
      expect.soft(last.status, last.error ?? "").toBe("succeeded");
      expect.soft(last.nativeSessionId, "the same conversation").toBe(first!.nativeSessionId);
      expect.soft(folderOf(last), "the same folder").toBe(folder);
      expect.soft((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1, 2]);
      expect.soft(has(early), "the file of the earlier turn").toBe(change !== "file gone");
      expect.soft(has(late), "the file written after the last save").toBe(["new file", "ten days", "ten days, a failed start", "two servers", "another box", "a Stop", "replaced box", "a Stop, replaced box"].includes(change) && !lookFails);
      const told = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(row => row.body.includes("may be missing")).map(row => row.body);
      expect(await told()).toHaveLength(lookFails ? 1 : 0);
      if (stops) {
        const [old] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, fallen.id));
        expect(hasConfirmedSandboxStopAndRetain(old!), "the old disk has its stop receipt").toBe(true);
        await expect(call("", "environmentExecute", { providerLeaseId: box, command: "true", args: [] }))
          .rejects.toThrow("the box is stopped");
      }
      if (lookFails || stops) {
        for (const message of ["And June?", "And July?"]) {
          await t.say(message); await t.drain();
          expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
          expect(await t.heard(message)).toBe(1);
        }
        expect(await told()).toHaveLength(lookFails ? 1 : 0);
      }
    } finally { manager.call = call; await t.close(); }
  }, 240_000);

  boxIt("a set-up command still under way when the provider went down refuses, and the rescue takes a full save", async () => {
    const t = await refusingSandboxTask(fixture, { agentFiles: true }), command = "echo half > provisioned.txt; mkfifo .waiting; read go <.waiting";
    t.provider.reopenRecordedFolder = true;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    const workspace = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, t.companyId))).find(row => row.sourceIssueId === t.issueId)!;
    try {
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      const { id, metadata } = await workspace(), folder = (metadata as any).remoteWorkspace.location.remoteCwd as string, save = (metadata as any).remoteWorkspace.snapshotId as string;
      await t.db.update(executionWorkspaces).set({ metadata: { ...metadata, config: { ...(metadata as { config?: object }).config, runtimeProvisionCommand: command } } }).where(eq(executionWorkspaces.id, id));
      await closeWarmNativeSessionsForEnvironment({ environmentId: t.environmentId, reason: "warm native session idle timeout" } as never);
      let down = false;
      manager.call = async (plugin, method, params, ...rest) => {
        if (!down && !(method === "environmentExecute" && (params.args ?? []).join(" ").includes(command))) return call(plugin, method, params, ...rest);
        // The command does run in the box, and nobody hears how it goes on.
        if (!down) {
          down = true;
          void call(plugin, method, params, ...rest).catch(() => undefined);
          await expect.poll(() => [...t.boxes.values()].some(box => existsSync(box.outside(join(folder, "provisioned.txt")))), { timeout: 10_000 }).toBe(true);
        }
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
      };
      await t.say("Check April too."); await t.drain();
      const fallen = (await t.runs())[1]!;
      expect(fallen.status).toBe("failed");
      const [row] = (await t.db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, fallen.id))).filter(operation => operation.phase === "remote_workspace_provision");
      expect(row, "nobody knows whether the command ended").toMatchObject({ status: "running", metadata: { uncertain: true } });
      manager.call = call;
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      await expect.poll(async () => {
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true });
        await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
        return ((await workspace()).metadata as any).remoteWorkspace.dirty;
      }, { timeout: 60_000 }).toBe(false);
      const after = (await workspace()).metadata as any;
      expect(after.remoteWorkspaceUnchangedBaseline?.releasedAt, "never handed on as unchanged").toBeUndefined();
      expect(after.remoteWorkspace.snapshotId, "a full save").not.toBe(save);
    } finally { manager.call = call; await t.close(); }
  }, 240_000);
});
