// Fork: a person writes, and the sandbox answers that the state of the conversation's last Runner is not there any more. Every start
// after that one kept the same conversation and fell at the same place, and nobody ever answered. The first of them now looks for the
// file for a minute. Gone for good, it lets the next one answer in a new conversation. A sandbox that gives no answer, or shows the
// file a little later, says nothing against the conversation. Nor does one in which the file can't be looked at, whose disk is still coming
// back, or in which a start has put the file aside: the conversation goes on as soon as the file is in its place again.
// Real queue, worker, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
import { chmod, mkdir, readdir, rename, rm } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { environmentLeases, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { RUNNER_STATE_LOOK } from "./runner-state-gone.fork.js";

type Call = (plugin: string, method: string, params: { args?: string[] }, ...rest: unknown[]) => Promise<unknown>;
const WORDS = "And May?";

describeEmbeddedPostgres("the state of the last Runner is gone from the sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const { forMs } = RUNNER_STATE_LOOK;
  beforeEach(() => { RUNNER_STATE_LOOK.forMs = 10_000; });
  afterEach(() => { RUNNER_STATE_LOOK.forMs = forMs; });
  describe.each([["one server", ""], ["servers that share the work", "true"]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>);
    beforeEach(async () => {
      if (!boxSupported) return;
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      t = await refusingSandboxTask(fixture);
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
      t.provider.reopenRecordedFolder = true;
    });
    afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });
    /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
    const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);

    /** Two turns, both saved. The sandbox was stopped since. */
    async function twoTurns() {
      for (const words of ["Check March.", "Check April too."]) { await t.say(words); await ended(); }
      const second = (await t.runs())[1]!, [box] = t.boxes.keys(), lease = eq(environmentLeases.providerLeaseId, box!);
      expect(second.status, second.error ?? "second turn").toBe("succeeded");
      await expect.poll(async () => {
        await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        return (await t.db.select().from(environmentLeases).where(lease)).some(row =>
          (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state === "stopped");
      }, { timeout: 60_000 }).toBe(true);
      const saves = (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current");
      expect(saves.map(row => row.runId)).toEqual([second.id]);
      return second;
    }
    /** As a server that was put in the place of the one before: it has no files of this conversation. */
    const newServer = async () => { for (const session of await readdir(t.controller)) await rm(join(t.controller, session), { recursive: true, force: true }); };
    const runnerFolder = async () => {
      const files = [...t.boxes.values()].at(-1)!.outside("/box");
      return join(files, dirname((await readdir(files, { recursive: true })).find(name => name.endsWith("/runner/runner-state.json"))!));
    };
    /** The person writes, and the server does its own work until the words were heard. Its recorded waits are over. */
    async function write(afterFirstStart = async () => {}, seconds = 90) {
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      await t.say(WORDS);
      await ended();
      await afterFirstStart();
      for (const end = Date.now() + seconds * 1_000; Date.now() < end && await t.heard(WORDS) === 0;) {
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
        // The server saves the folder of such a start first, and the task goes on once that is over.
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
        await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 5 * 60_000));
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 5 * 60_000));
        await ended();
        await new Promise(resolve => setTimeout(resolve, 200));
      }
      const runs = await t.runs(), seen = JSON.stringify({ runs: runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error ?? ""}`),
        opens: await t.opens(), turns: await t.turns() }, null, 1);
      expect(await t.heard(WORDS), seen).toBe(1);
      return { runs, last: runs.at(-1)!, seen };
    }

    boxIt("answers in a new conversation after one start that fell", async () => {
      const second = await twoTurns();
      await rm(await runnerFolder(), { recursive: true, force: true });
      await newServer();
      const { runs, last, seen } = await write();
      expect(last.status, seen).toBe("succeeded");
      expect(last.nativeSessionId, seen).not.toBe(second.nativeSessionId);
      expect(runs.filter(run => run.status === "failed"), seen).toHaveLength(1);
      const [fallen] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runs[2]!.id));
      expect(fallen, seen).toMatchObject({ attempt: 0, failureDetail: { runnerStateInSandbox: "gone" } });
    }, 300_000);

    boxIt.each([["shows the files a little later", true], ["gives no answer at first", false]] as const)("keeps the conversation when the sandbox %s", async (_how, hidden) => {
      const second = await twoTurns(), folder = await runnerFolder();
      await newServer();
      const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
      let asked = 0;
      if (hidden) await rename(folder, `${folder}.hidden`);
      manager.call = async (plugin, method, params, ...rest) => {
        if (method === "environmentExecute" && (params.args ?? []).join(" ").includes("runner-state.json") && ++asked) {
          if (!hidden && asked <= 6) return { exitCode: null, signal: null, timedOut: true, stdout: "", stderr: "" };
          if (hidden && asked === 4) await rename(`${folder}.hidden`, folder);
        }
        return call(plugin, method, params, ...rest);
      };
      try {
        const { runs, last, seen } = await write();
        if (hidden) expect(runs, seen).toHaveLength(3);
        expect(last, seen).toMatchObject({ status: "succeeded", nativeSessionId: second.nativeSessionId });
        expect((await t.turns()).map(turn => turn.before), seen).toEqual([0, 1, 2]);
        expect(asked).toBeGreaterThan(4);
      } finally { manager.call = call; }
    }, 300_000);

    /** Every command of the server, sent on in another form. */
    async function throughEach<T>(change: (command: string, args: string[]) => string[], body: () => Promise<T>): Promise<T> {
      const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
      manager.call = (plugin, method, params, ...rest) => {
        if (method !== "environmentExecute") return call(plugin, method, params, ...rest);
        const [command, ...args] = change((params as { command: string }).command, params.args ?? []);
        return call(plugin, method, { ...params, command, args } as typeof params, ...rest);
      };
      try { return await body(); } finally { manager.call = call; }
    }

    boxIt.each(["lies in a folder that can't be entered", "was put aside in a folder that can't be entered", "is hidden while the disk is still coming back", "was put aside before a restore"])(
      "keeps the conversation when the file %s", async how => {
      const second = await twoTurns(), folder = await runnerFolder(), file = join(folder, "runner-state.json"), epochs = join(folder, "../authority-epochs"),
        aside = how.includes("before a restore") ? `${file}.before-restore-1-a` : join(epochs, "epoch-a/runner-state.json"), closed = how.includes("was put") ? epochs : folder;
      await newServer();
      // The sandbox's own root may enter every folder: here its commands go without that right.
      const asOrdinary = (command: string, args: string[]) => ["setpriv", "--bounding-set=-all", "--inh-caps=-all", command, ...args];
      // The kernel's own list of mounts, with the type that a disk has while the provider brings it back.
      const onLazyDisk = (command: string, args: string[]) => command !== "node" ? [command, ...args] : ["sh", "-c", "awk '$5 == \"/box\" { for (i = 1; i <= NF; i++) if ($i == \"-\") $(i + 1) = \"fuse.lazy\" } 1' /proc/self/mountinfo > /tmp/mounts-$$ "
        + "&& mount --bind /tmp/mounts-$$ /proc/$$/mountinfo && exec \"$@\"", "sh", command, ...args];
      let away = true;
      const change = (command: string, args: string[]) => !away ? [command, ...args] : how.includes("entered") ? asOrdinary(command, args)
        : how.includes("disk") ? onLazyDisk(command, args) : [command, ...args];
      if (how.includes("disk")) await rename(folder, `${folder}.hidden`);
      if (how.includes("was put")) { await mkdir(dirname(aside), { recursive: true }); await rename(file, aside); }
      if (how.includes("entered")) await chmod(closed, 0);
      const back = async () => {
        away = false;
        if (how.includes("entered")) await chmod(closed, 0o700);
        if (how.includes("disk")) await rename(`${folder}.hidden`, folder);
        if (how.includes("was put")) await rename(aside, file);
      };
      const { runs, last, seen } = await throughEach(change, () => write(back));
      expect(runs[2], seen).toMatchObject({ status: "failed", error: "runner_remote_state_unavailable: exit=1 timedOut=false" });
      expect(last, seen).toMatchObject({ status: "succeeded", nativeSessionId: second.nativeSessionId });
      expect(runs, seen).toHaveLength(4);
      expect((await t.turns()).map(turn => turn.before), seen).toEqual([0, 1, 2]);
    }, 300_000);
  });
});
