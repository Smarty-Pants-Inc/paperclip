// Fork: changing the Runner's idle time should not disqualify a task's sandbox.
// The queue, leases, PostgreSQL, executor, Runner and bwrap boxes are real. A script stands in
// for the model, an in-memory store for file storage, and an RPC double for the sandbox provider at the plugin boundary.
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { environmentLeases, environments } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, PROVIDER, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

async function ask(task: Task, words: string, settings: Record<string, unknown> = {}) {
  const config = { provider: PROVIDER, reuseLease: true, image: "first", ...settings };
  await task.db.update(environments).set({ config }).where(eq(environments.id, task.environmentId));
  await task.say(words);
  const run = (await task.drain()).at(-1)!;
  expect(run.status, `${run.errorCode} ${run.error}`).toBe("succeeded");
  const { providerLeaseId: box } = run.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string };
  expect(task.boxes.has(box)).toBe(true);
  return { box, run };
}

describeEmbeddedPostgres("a new idle time for the Runners of an environment", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  function taskIt(name: string, check: (task: Task) => Promise<void>) {
    boxIt(name, async () => {
      const task = await refusingSandboxTask(fixture);
      try {
        await check(task);
      } finally {
        // Close warm sessions before the fixture's afterEach closes the database.
        await task.close();
      }
    }, 280_000);
  }

  taskIt("keeps the box and conversation when the idle time is set, changed and removed", async (task) => {
    const { box } = await ask(task, "Check March.");
    expect((await ask(task, "Check April.", { runnerIdleTimeoutMs: 300_000 })).box).toBe(box);
    expect((await ask(task, "Check May.", { runnerIdleTimeoutMs: 600_000 })).box).toBe(box);
    expect((await ask(task, "Check June.")).box).toBe(box);
    expect(task.boxes.size).toBe(1);
    expect((await task.opens()).filter(open => open.event === "start")).toHaveLength(1);
    expect((await task.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3]);
  });

  taskIt("applies the shorter idle time to the next warm run and its lease in the same box", async (task) => {
    // Explicit warm mode makes the environment's window take precedence over the agent's.
    const warmTurn = async (words: string, idleTimeoutMs: number) => {
      const { box, run } = await ask(task, words, { runnerLifecycleMode: "warm", runnerIdleTimeoutMs: idleTimeoutMs });
      expect(run.runnerProfileJson).toMatchObject({
        nativeExecutionInput: { session: { lifecyclePolicy: { mode: "warm", idleTimeoutMs } } },
      });
      const leases = await task.db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, task.companyId),
        eq(environmentLeases.heartbeatRunId, run.id),
      ));
      expect(leases).toMatchObject([{ providerLeaseId: box, metadata: { warmSandboxIdleTimeoutMs: idleTimeoutMs } }]);
      return box;
    };
    const box = await warmTurn("Check March.", 420_000);
    expect(await warmTurn("Check April.", 240_000)).toBe(box);
  });

  taskIt("saves the new idle time, and none once it is removed, although the provider returns the lease's old settings", async (task) => {
    // CreateOS answers a resume with all metadata of the lease as it was. Do the same here.
    const call = task.pluginWorkerManager.call.bind(task.pluginWorkerManager) as (...args: unknown[]) => Promise<{ metadata?: object }>;
    task.pluginWorkerManager.call = (async (...args: unknown[]) => {
      const answer = await call(...args);
      const old = (args[2] as { leaseMetadata?: object } | undefined)?.leaseMetadata;
      return args[1] === "environmentResumeLease" ? { ...answer, metadata: { ...old, ...answer.metadata } } : answer;
    }) as typeof task.pluginWorkerManager.call;
    const saved = async (words: string, settings: Record<string, unknown>) => {
      const { box, run } = await ask(task, words, settings);
      const [lease] = await task.db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, task.companyId),
        eq(environmentLeases.heartbeatRunId, run.id),
      ));
      return { box, idle: lease!.metadata!.runnerIdleTimeoutMs, mode: lease!.metadata!.runnerLifecycleMode };
    };
    const warm = { runnerLifecycleMode: "warm" };
    const first = await saved("Check March.", { ...warm, runnerIdleTimeoutMs: 420_000 });
    expect(first).toMatchObject({ idle: 420_000, mode: "warm" });
    expect(await saved("Check April.", { ...warm, runnerIdleTimeoutMs: 240_000 })).toEqual({ box: first.box, idle: 240_000, mode: "warm" });
    expect(await saved("Check May.", {})).toEqual({ box: first.box, idle: undefined, mode: undefined });
  });

  taskIt("gets another box when the image changes along with the idle time", async (task) => {
    const { box } = await ask(task, "Check March.", { runnerIdleTimeoutMs: 300_000 });
    const next = await ask(task, "Check April.", { runnerIdleTimeoutMs: 600_000, image: "second" });
    expect(next.box).not.toBe(box);
  });
});
