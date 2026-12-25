// Fork: something else in the sandbox holds the port that the Runner listens on, so no start of the saved conversation
// gets as far as opening it. Nothing of the conversation is put aside, and the next start goes on with it, whoever
// begins it. Real queue, PostgreSQL, executor, Runner and archive scripts; the provider and the model are stand-ins.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import { agents, companies, environmentLeases, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a Runner whose port is taken", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  /** A process of its own in the only box. It says one word when it is up, and ends when told. */
  async function inBox(script: string, ...args: string[]) {
    const child = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target",
      String(t.boxes.values().next().value!.pid), "--", process.execPath, "-e", script, "--", ...args], { stdio: ["pipe", "pipe", "inherit"] });
    const ended = once(child, "exit");
    await Promise.race([once(child.stdout, "data"), ended.then(([code]) => { throw new Error(`It ended first (${code})`); })]);
    return async () => { child.stdin.end(); await ended; };
  }

  /** The server's own periodic work, some minutes later. */
  async function pass(minutes = 1) {
    const later = new Date(Date.now() + minutes * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }

  /** One finished turn in a box that then slept, and a start whose first try met the taken port. */
  async function firstTryWithoutPort() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" }))
      .toMatchObject({ closed: 1, failed: 0 });
    for (const box of t.boxes.values()) box.halt();
    // Beside the way in, so nobody takes it for the Runner.
    const free = await inBox(`const server = require("node:net").createServer();
      server.listen(${PAPERCLIP_RUNNER_INGRESS_PORT}, "127.0.0.2", () => console.log("up")); process.stdin.on("end", () => process.exit()).resume();`);
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await t.say(WORDS);
    await t.drain();
    return { first: first!, live: live!, free };
  }

  /** The start met the taken port at each of its tries. */
  async function startWithoutPort() {
    const { first, live, free } = await firstTryWithoutPort();
    const state = async () => {
      const [row] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await t.runs())[1]!.id));
      return row!;
    };
    for (let tries = 1; tries < 3; tries++) {
      expect(await state()).toMatchObject({ phase: "retryable_failure", attempt: tries });
      expect((await pass()).length).toBe(2);
    }
    expect(await state()).toMatchObject({ phase: "terminal_failure", attempt: 3,
      failureDetail: { message: expect.stringContaining("runner_ingress_bind_conflict"), runnerExitedBeforeSessionOpen: true, providerEventsExist: false } });
    await free();
    return { first, live };
  }

  /** The last start answered in the first turn's conversation and box, once. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof startWithoutPort>>["first"]) {
    const last = (await t.runs()).at(-1)!, [opened] = await t.opens();
    expect(last, last.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
    expect(t.boxes.size).toBe(1);
  }

  boxIt.each(["the server's next start", "Retry", "a message"])("costs no conversation: %s goes on with it", async next => {
    const { first } = await startWithoutPort();
    if (next === "Retry") {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
        actorSource: "local_implicit", observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    } else if (next === "a message") await t.say("Check May as well.");
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    await expectSameConversation(first);
  }, 400_000);

  boxIt("tries again when its run waited while one that was made later worked", async () => {
    const { first, free } = await firstTryWithoutPort(), start = (await t.runs()).find(run => run.id !== first.id)!;
    // No route makes a later-made run go first on demand, so the time at which this one was made is written by hand. When it
    // was claimed is as it was: after the turn of the other one had ended.
    await t.db.update(heartbeatRuns).set({ createdAt: new Date(first.createdAt.getTime() - 3_000) }).where(eq(heartbeatRuns.id, start.id));
    await free();
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 60_000 }).toBe(1);
    const runs = await t.runs(), [opened] = await t.opens(), answer = runs.find(run => run.id === start.id)!;
    expect(runs, "the same run tried again").toHaveLength(2);
    expect(answer, answer.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
  }, 400_000);

  boxIt("leaves the saved state alone when the sandbox has another active allocation", async () => {
    const { first, live } = await startWithoutPort();
    const state = await readFile(live), companyId = randomUUID();
    await t.db.insert(companies).values({ id: companyId, name: "Second", issuePrefix: `S${companyId.slice(0, 6)}` });
    // After admission, just as the new Runner encounters the saved state.
    let allocated = false;
    t.provider.beforeArchive = async () => {
      if (allocated) return;
      const run = (await t.runs()).at(-1)!;
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
      if (!lease?.providerLeaseId || !lease.provider) throw new Error("missing sandbox");
      await t.db.insert(environmentLeases).values({ companyId, provider: lease.provider, providerLeaseId: lease.providerLeaseId, status: "active" });
      allocated = true;
    };
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    expect(allocated).toBe(true);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
      error: expect.stringContaining("runner_remote_authority_archive_failed") });
    expect(await readFile(live)).toEqual(state);
    // The cases share a database, and the next one's passes work on all of it. They would take up this task, which still has no answer.
    await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    await t.db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.companyId, companyId));
  }, 400_000);

  boxIt("keeps its place in a shared sandbox", async () => {
    const { first, live } = await startWithoutPort();
    const state = await readFile(live), [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.id));
    const companyId = randomUUID(), id = randomUUID();
    await t.db.insert(companies).values({ id: companyId, name: "Other", issuePrefix: `O${id.slice(0, 7)}` });
    // Just before the next start looks at the state.
    let shared = false;
    t.provider.beforeArchive = async () => {
      if (shared) return;
      shared = true;
      await t.db.insert(environmentLeases).values({ ...lease!, id, companyId, issueId: null, heartbeatRunId: null, executionWorkspaceId: null, status: "released", metadata: {} });
    };
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
      error: expect.stringContaining("runner_remote_authority_archive_failed") });
    expect(shared).toBe(true);
    expect(await readFile(live)).toEqual(state);
    await t.db.delete(environmentLeases).where(eq(environmentLeases.id, id));
    await expect.poll(async () => (await pass(20)).length, { timeout: 60_000 }).toBe(4);
    await expectSameConversation(first);
  }, 400_000);

  boxIt("keeps its place while another Runner of this conversation is alive", async () => {
    const { first, live } = await startWithoutPort();
    const state = await readFile(live), [, , , runnerId] = (await readFile(join(dirname(live), "runner-process.identity"), "utf8")).split("\n");
    // It comes up after the box was woken, just before the next start looks at the state.
    let end: (() => Promise<void>) | undefined;
    t.provider.beforeArchive = async () => {
      end ??= await inBox(`console.log("up"); process.stdin.on("end", () => process.exit()).resume();`, "--runner-id", runnerId!);
    };
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
      error: expect.stringContaining("runner_remote_authority_archive_failed") });
    expect(await readFile(live)).toEqual(state);
    await end!();
    await expect.poll(async () => (await pass(20)).length, { timeout: 60_000 }).toBe(4);
    await expectSameConversation(first);
  }, 400_000);
});
