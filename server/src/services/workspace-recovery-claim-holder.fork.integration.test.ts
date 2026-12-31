// Fork: the saving of a stopped run's files holds a claim on its sandbox for fifteen minutes. The claim names the server that holds it,
// so that the next server goes on at once when that one has ended in the middle. Every server here is a process of its own, with the real recovery,
// and a server that ends is killed. Real PostgreSQL, object store, Runner and sandboxes; the provider and the model are stand-ins.
import { fork, type ChildProcess } from "node:child_process";
import { createRequire } from "node:module";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, executionWorkspaceSnapshots, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { readSystemRecovery } from "./system-recovery-state.js";

const MOMENTS = { "stops the sandbox": "environmentStopLease", "opens it again to read the files": "environmentResumeLease" } as const;
type Moment = keyof typeof MOMENTS;

describeEmbeddedPostgres("the claim of a file save on its sandbox (fork)", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, runId: string;
  const servers: ChildProcess[] = [];
  const kill = async (server: ChildProcess) => {
    if (server.exitCode !== null || server.signalCode !== null) return;
    const gone = new Promise(resolve => server.once("exit", resolve));
    server.kill("SIGKILL");
    await gone;
  };
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => {
    await Promise.all(servers.splice(0).map(kill));
    await t?.close();
  });

  /** A server on the same database, storage and provider. `calls` is what it asked of the sandbox provider. */
  async function startServer() {
    const child = fork(join(import.meta.dirname, "../__tests__/fixtures/save-server.fork.ts"), { stdio: ["ignore", "inherit", "inherit", "ipc"],
      serialization: "advanced", execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { ...process.env, SAVE_SERVER_METHODS: JSON.stringify(t.pluginWorkerManager.getWorker("boat")!.supportedMethods) } });
    servers.push(child);
    const calls: string[] = [];
    let refusedStops = 0, stopAt: string | undefined, reached = () => {}, letGo = () => {}, passed = (_error?: string) => {};
    await new Promise<void>((resolve, reject) => {
      child.once("exit", code => reject(new Error(`The server stopped (${code})`)));
      child.on("message", (message: any) => {
        if (message.ready) return resolve();
        if (message.passed) return passed(message.error);
        calls.push(message.method);
        void (async () => {
          if (message.method === "environmentStopLease" && refusedStops-- > 0) throw new Error("the provider is busy");
          if (message.method === stopAt) {
            stopAt = undefined;
            const go = new Promise<void>(done => { letGo = done; });
            reached();
            await go;
          }
          return t.pluginWorkerManager.call("boat", message.method, message.params);
        })().then(value => ({ value }), error => ({ error: { code: error?.code ?? -32000, message: String(error?.message ?? error) } }))
          .then(answer => { if (child.connected) child.send({ reply: message.call, ...answer }); });
      });
    });
    const pass = () => new Promise<void>((resolve, reject) => {
      passed = error => error ? reject(new Error(error)) : resolve();
      child.send("pass");
    });
    return { child, calls, pass,
      /** It works until it asks this of the provider, and gets no answer before `go`. */
      async passUntil(moment: Moment) {
        let there = false;
        const arrived = new Promise<void>(resolve => { reached = () => { there = true; resolve(); }; });
        stopAt = MOMENTS[moment];
        // The run's own end stops its sandbox first. Only when that failed does the save stop it.
        if (moment === "stops the sandbox") refusedStops = 1;
        let last: Promise<void> = Promise.resolve();
        for (const end = Date.now() + 90_000; !there && Date.now() < end;) {
          // Its recorded wait before the next try is over.
          await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
            .where(and(eq(nativeRunFinalizations.issueId, t.issueId), eq(nativeRunFinalizations.phase, "retryable_failure")));
          last = pass();
          last.catch(() => undefined);
          await Promise.race([last, arrived]);
        }
        expect(there, `the server ${moment}: ${calls.join(" ")}`).toBe(true);
        return { done: last, go: () => letGo() };
      } };
  }

  const claim = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0]!.metadata!;
  const saved = async () => (await t.db.select().from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.sourceRunId, runId), eq(executionWorkspaceSnapshots.status, "committed")))).length === 1
    && (await t.holds()).some(hold => hold.evidence.runId === runId && readSystemRecovery(hold.evidence)?.state === "complete");
  const touched = (calls: string[]) => calls.filter(method => (Object.values(MOMENTS) as string[]).includes(method));

  /** The second turn writes a file, and its result can't be fetched: the run ends without it, and its files are owed. */
  async function owedFiles() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const second = async () => (await t.runs())[1];
    t.provider.refuse = async ({ direction }) => direction === "out" && (await second())?.errorCode !== "native_workspace_sync_out_retry_exhausted";
    t.provider.reopenRecordedFolder = true;
    await t.writeMonthOnNextTurn();
    await t.say("Check April too.");
    await t.drain();
    runId = (await second())!.id;
  }

  /** A server saves the files now. The claim of a server before it would hold it for a quarter of an hour. */
  async function saves(server: Awaited<ReturnType<typeof startServer>>) {
    for (const end = Date.now() + 45_000; !await saved() && Date.now() < end; await new Promise(resolve => setTimeout(resolve, 250))) await server.pass();
    expect(await saved(), `the files are saved: ${server.calls.join(" ")}`).toBe(true);
  }
  const inTheMiddle = { pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: expect.toSatisfy((until: number) => until > Date.now() + 10 * 60_000) };

  boxIt.each(Object.keys(MOMENTS) as Moment[])("names its server while it %s, and nobody once the files are saved", async moment => {
    await owedFiles();
    const server = await startServer(), at = await server.passUntil(moment), held = await claim();
    expect(held).toMatchObject({ ...inTheMiddle, pendingCleanupController: { pid: server.child.pid, attemptId: held.pendingCleanupAttemptId } });
    at.go();
    await at.done;
    await saves(server);
    expect(await claim()).not.toHaveProperty("pendingCleanupController");
  }, 180_000);

  boxIt.each(Object.keys(MOMENTS) as Moment[])("the server ends while it %s: the next one saves the files at once", async moment => {
    await owedFiles();
    const server = await startServer();
    await server.passUntil(moment);
    await kill(server.child);
    expect(await claim()).toMatchObject(inTheMiddle);
    await saves(await startServer());
  }, 180_000);

  boxIt("the holder still works: its claim stands, and no other server touches the sandbox", async () => {
    await owedFiles();
    const holder = await startServer(), at = await holder.passUntil("opens it again to read the files"), held = await claim();
    const other = await startServer();
    for (let pass = 0; pass < 3; pass += 1) await other.pass();
    expect(touched(other.calls)).toEqual([]);
    expect((await claim()).pendingCleanupAttemptId).toBe(held.pendingCleanupAttemptId);
    expect(await claim()).toMatchObject(inTheMiddle);
    at.go();
    await at.done;
    await saves(holder);
  }, 180_000);
});
