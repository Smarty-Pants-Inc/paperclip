// Fork: something else in the sandbox holds the port that the Runner listens on, start after start. Each such start is a try, so the
// run ends after three and nobody is asked for anything. After the second fall the task goes to another sandbox: a new conversation
// with the next run, a saved one when that run falls as well. Never while the old sandbox could hold the only copy of a turn or of
// files. Real queue, PostgreSQL, object store, executor and Runner; the provider and the model are stand-ins.
import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, eq, like, ne, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, onTestFinished, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import { agents, agentTaskSessions, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { holdSandboxForHome } from "../home-left-out.fork.js";
import { REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "../remote-workspace-epoch-abandonment.js";
import { turnsInSandbox } from "../replaced-sandbox-cleanup.js";
import { lastTurnsOpen } from "../reusable-sandbox-resume-replacement.js";
import { requestTaskRetry } from "../task-retry.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
type Run = typeof heartbeatRuns.$inferSelect;
const workspaceOf = (run: Run) => run.runnerProfileJson?.remoteWorkspace as { workspaceId: string; providerLeaseId: string; remoteCwd: string } | undefined;
const boxOf = (run: Run) => workspaceOf(run)?.providerLeaseId;

describeEmbeddedPostgres("a sandbox whose Runner port stays taken", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  const storage = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // The cases share a database and a server process. A task that a failed case left behind would go on in this one's sandboxes.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  });
  afterEach(async () => { storage.refuse = undefined; await t?.close(); });

  /** A process of its own in this box holds the port. Beside the way in, so nobody takes it for the Runner. */
  async function holdPort(box: string) {
    const child = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(t.boxes.get(box)!.pid), "--",
      process.execPath, "-e", `require("node:net").createServer().listen(${PAPERCLIP_RUNNER_INGRESS_PORT}, "127.0.0.2", () => console.log("up"));
        process.stdin.on("end", () => process.exit()).resume();`], { stdio: ["pipe", "pipe", "inherit"] });
    const ended = once(child, "exit");
    await Promise.race([once(child.stdout, "data"), ended.then(([code]) => { throw new Error(`It ended first (${code})`); })]);
    return { alive: () => child.exitCode === null && child.signalCode === null, end: async () => { child.stdin.end(); await ended; } };
  }

  /** The server's own periodic work, a minute later. */
  async function pass() {
    const later = new Date(Date.now() + 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }

  /** The port of these boxes is taken whenever the server works in them, also after they slept, until this answers false. */
  function takePort(taken: (box: string) => boolean) {
    const holders = new Map<string, Awaited<ReturnType<typeof holdPort>>>();
    t.provider.before = async (method, box) => {
      if (method !== "environmentExecute" || !box) return;
      const holder = holders.get(box);
      if (!taken(box)) { holders.delete(box); if (holder?.alive()) await holder.end(); }
      else if (!holder?.alive()) holders.set(box, await holdPort(box));
    };
  }

  /** Nobody was asked for anything, now or since the last look: a hold keeps the record of the moment when it went to the board. */
  async function expectNoCard(when: string) {
    const holds = await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    expect.soft(holds.filter(hold => hold.evidence.recoveryBudget || hold.ownerType === "board" && ["active", "escalated"].includes(hold.status))
      .map(hold => [hold.cause, hold.status, hold.ownerType, hold.attemptCount]), `a card ${when}`).toEqual([]);
  }

  /** The newest run meets the taken port at each of its three tries, and ends. */
  async function endsOnPort(runs: number, box: string) {
    for (let tries = 1; tries <= 3; tries++) {
      const all = await t.runs(), run = all.at(-1)!;
      const [state] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
      expect.soft(all, `the run at its try ${tries}`).toHaveLength(runs);
      expect.soft(state, `try ${tries}`).toMatchObject({ phase: tries < 3 ? "retryable_failure" : "terminal_failure", attempt: tries,
        failureDetail: { message: expect.stringContaining("failed to bind listener"), runnerExitedBeforeSessionOpen: true, providerEventsExist: false } });
      expect.soft(boxOf(run), `the sandbox at try ${tries}`).toBe(box);
      await expectNoCard(`after try ${tries}`);
      if (tries < 3) await pass();
    }
  }

  /** The server goes on by itself until there are so many runs. */
  async function nextRun(runs: number) {
    await expect.poll(async () => { await pass(); await expectNoCard("before the next run"); return (await t.runs()).length; }, { timeout: 60_000 }).toBe(runs);
    return (await t.runs()).at(-1)!;
  }

  /** The first turn answered, and the store has the save of its conversation. */
  async function saved(first: Run) {
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    return { first, box: boxOf(first)! };
  }

  /** The store no longer has the save of this run's turn: only its sandbox does. */
  async function loseSave(run: Run) {
    const saves = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, run.id));
    storage.refuse = (_method, path) => saves.some(save => decodeURIComponent(path).includes((save.reference as { objectKey: string }).objectKey)) && 404;
  }

  /** One finished turn, whose box sleeps. */
  async function turnInSleepingBox() {
    const turn = await saved((await t.wake())[0]!);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" }))
      .toMatchObject({ closed: 1, failed: 0 });
    return turn;
  }

  /** The person was answered once, in the conversation of the first turn. */
  async function expectAnswered(first: Run, box: string) {
    const last = (await t.runs()).at(-1)!, [opened] = await t.opens();
    expect(last, last.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(boxOf(last)).toBe(box);
    expect(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }

  boxIt.each(["", "true"])("leaves the sandbox of a new conversation after three tries, asks nobody, and answers once, cross-process work: '%s'", async crossProcess => {
    const { PAPERCLIP_CROSS_PROCESS_WORK } = process.env;
    onTestFinished(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", PAPERCLIP_CROSS_PROCESS_WORK); });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    let box: string | undefined;
    takePort(id => id === (box ??= id));
    await t.say(WORDS);
    await t.drain();
    await endsOnPort(1, box!);
    const last = await nextRun(2);
    expect(last.status, last.error ?? "answer").toBe("succeeded");
    expect(boxOf(last)).not.toBe(box);
    expect([...t.boxes.keys()]).toEqual([box, boxOf(last)]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);

  boxIt("leaves two sandboxes at most, and then stays in the third as long as its port is taken, too", async () => {
    let taken = true;
    takePort(() => taken);
    await t.say(WORDS);
    await t.drain();
    const boxes: string[] = [];
    for (let run = 1; run <= 3; run++) {
      const box = boxOf((await t.runs()).at(-1)!)!;
      expect(boxes, `the sandbox of run ${run} is a new one`).not.toContain(box);
      boxes.push(box);
      await endsOnPort(run, box);
      await nextRun(run + 1);
    }
    expect(boxOf((await t.runs()).at(-1)!), "the sandbox of the fourth run").toBe(boxes[2]);
    taken = false;
    await expect.poll(async () => (await pass()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
    expect([...t.boxes.keys()]).toEqual(boxes);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);

  boxIt.each([["leaves", "is saved"], ["stays in", "is only there"]] as const)("%s a sandbox whose port the Runner of an earlier turn holds from another folder, when that turn %s", async (what, _turn) => {
    // The server that ran the turn dies, and its Runner lives on.
    const server = await t.otherServer();
    await t.say("Check March.", {}, server.wakeup);
    const { first, box } = await saved((await t.runs())[0]!), ended = once(server.child, "exit");
    server.child.kill("SIGKILL");
    await ended;
    expect(t.boxes.get(box)!.runners()).toBe(1);
    if (what === "stays in") await loseSave(first);
    // The task's folder is made anew beside the old one, as after files that were given up. No route does that on demand, so the record is written by hand.
    await t.db.update(executionWorkspaces).set({ providerRef: null, metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,location}', 'null'::jsonb)` })
      .where(eq(executionWorkspaces.id, workspaceOf(first)!.workspaceId));
    await t.say(WORDS, { forceFreshSession: true });
    await t.drain();
    await endsOnPort(2, box);
    expect(workspaceOf((await t.runs())[1]!)!.remoteCwd, "another folder").not.toBe(workspaceOf(first)!.remoteCwd);
    // A stop of the sandbox ends the old Runner as well.
    const last = await nextRun(3);
    expect(last.status, last.error ?? "answer").toBe("succeeded");
    expect(boxOf(last) === box).toBe(what === "stays in");
    expect([...t.boxes.keys()]).toEqual(what === "stays in" ? [box] : [box, boxOf(last)]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);

  boxIt("goes on with a saved conversation in another sandbox when the next run ends on the port as well, and counts from nothing there", async () => {
    const { first, box } = await turnInSleepingBox();
    let takenInNext = true;
    takePort(id => id === box || takenInNext);
    await t.say(WORDS);
    await t.drain();
    await endsOnPort(2, box);
    await nextRun(3);
    await endsOnPort(3, box);
    // The next one's port is taken, too. What fell in the first sandbox says nothing about this one: it gets a second run.
    const next = boxOf(await nextRun(4))!;
    expect(next).not.toBe(box);
    await endsOnPort(4, next);
    takenInNext = false;
    await nextRun(5);
    await expectAnswered(first, next);
    expect([...t.boxes.keys()]).toEqual([box, next]);
  }, 700_000);

  boxIt("stays in the sandbox when another conversation of the task has answered there between the two runs that end on the port", async () => {
    const { first, box } = await turnInSleepingBox();
    let taken = true;
    takePort(id => id === box && taken);
    await t.say(WORDS);
    await t.drain();
    await endsOnPort(2, box);
    // The port is free, and the next start works in the same sandbox with a conversation of its own, because the task names none.
    taken = false;
    const pointer = eq(agentTaskSessions.taskKey, t.issueId), [named] = await t.db.delete(agentTaskSessions).where(pointer).returning();
    const other = await nextRun(3);
    expect(other.nativeSessionId).not.toBe(first.nativeSessionId);
    expect((await saved(other)).box).toBe(box);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    // The task names the first conversation again, as after two starts at once.
    await t.db.update(agentTaskSessions).set({ lastRunId: named!.lastRunId, sessionDisplayId: named!.sessionDisplayId, sessionParamsJson: named!.sessionParamsJson }).where(pointer);
    taken = true;
    await t.say("Check May too.");
    await t.drain();
    await endsOnPort(4, box);
    expect((await t.runs()).at(-1)!.nativeSessionId).toBe(first.nativeSessionId);
    taken = false;
    const next = await nextRun(5);
    process.stdout.write(`BETWEEN ${JSON.stringify((await t.runs()).map(r => [r.status, r.nativeSessionId?.slice(0, 6), boxOf(r)?.slice(0, 6), r.error?.slice(0, 120)]))}\n`);
    expect(boxOf(next), "the sandbox that the other conversation worked in").toBe(box);
    expect([...t.boxes.keys()]).toEqual([box]);
    expect(next).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.heard("Check May too.")).toBe(1);
  }, 700_000);

  boxIt("starts a new conversation's Runner again in the same run and sandbox when the port is free after one fall", async () => {
    let taken = true;
    takePort(() => taken);
    await t.say(WORDS);
    const [fell] = await t.drain();
    expect(fell, "the first fall").toMatchObject({ status: "failed", error: expect.stringContaining("failed to bind listener") });
    taken = false;
    await pass();
    const [run] = await t.runs();
    expect(run!.status, run!.error ?? "answer").toBe("succeeded");
    expect(await t.runs()).toHaveLength(1);
    expect(t.boxes.size).toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);

  boxIt("starts again in the same run and sandbox, as after any other failure, when nobody holds the port and the Runner may not listen on it", async () => {
    // The kernel keeps the ports below this one for programs with a right that no command in this box has.
    const closePortsBelow = (box: string, port: number) => execFileSync("nsenter", ["--preserve-credentials", "--user", "--net", "--target", String(t.boxes.get(box)!.pid), "--",
      "sh", "-c", `echo 60001 65000 > /proc/sys/net/ipv4/ip_local_port_range && echo ${port} > /proc/sys/net/ipv4/ip_unprivileged_port_start`]);
    const closed = new Set<string>();
    t.provider.before = async (method, box) => {
      if (method !== "environmentExecute" || !box || closed.has(box)) return;
      closed.add(box);
      closePortsBelow(box, 60_000);
    };
    await t.say(WORDS);
    await t.drain();
    for (let falls = 1; falls <= 2; falls++) {
      const [run] = await t.runs(), [state] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run!.id));
      expect(state, `after fall ${falls}`).toMatchObject({ phase: "retryable_failure", attempt: 1,
        failureDetail: { message: expect.stringContaining("failed to bind listener: Permission denied"), runnerExitedBeforeSessionOpen: true, providerEventsExist: false } });
      if (falls < 2) await pass();
    }
    closePortsBelow([...closed][0]!, 1_024);
    await pass();
    const [run] = await t.runs();
    expect(run!.status, run!.error ?? "answer").toBe("succeeded");
    expect(await t.runs()).toHaveLength(1);
    expect(t.boxes.size).toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);

  boxIt("takes a later save of a conversation for its last turn only when that save opens", async () => {
    const { first, box } = await turnInSleepingBox();
    const [lease] = await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.heartbeatRunId, first.id), eq(environmentLeases.providerLeaseId, box)));
    const turns = await turnsInSandbox(t.db, lease!);
    if (typeof turns === "string") throw new Error(`The turn is in no save: ${turns}`);
    // The store let the save go that this sandbox had made, and has the one that is asked for as the later one.
    const asked = turns.map(turn => ({ ...turn, stamp: { ...turn.stamp, manifestSha256: `sha256:${"0".repeat(64)}` } }));
    expect(await lastTurnsOpen(t.db, lease!, asked), "a later save that opens").toBe(true);
    // The object is whole, as its sum says, and its key does not open it.
    await t.db.update(nativeHarnessBackups).set({ reference: sql`jsonb_set(${nativeHarnessBackups.reference}, '{material,tag}', '"AAAAAAAAAAAAAAAAAAAAAA=="'::jsonb)` })
      .where(eq(nativeHarnessBackups.runId, first.id));
    expect(await lastTurnsOpen(t.db, lease!, asked), "a later save that nobody can open").toBe(false);
  }, 400_000);

  boxIt.each(["the last turn, whose save is gone from the store", "files that were given up unsaved", "folders that a save left out"])("stays in the sandbox while only that has %s", async what => {
    let taken = true;
    const { first, box } = await turnInSleepingBox();
    takePort(() => taken);
    if (what.startsWith("files")) {
      const { workspaceId, remoteCwd } = workspaceOf(first)!;
      // No route gives files up on demand while the conversation is saved, so the record of it is written by hand.
      const receipt = { schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA, epoch: 0, runId: first.id, snapshotId: null, abandonedAt: new Date().toISOString(),
        location: { providerLeaseId: box, remoteCwd: `${remoteCwd}-before` } };
      await t.db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} || ${JSON.stringify({ remoteWorkspaceAbandonedEpochs: [receipt] })}::jsonb` })
        .where(eq(executionWorkspaces.id, workspaceId));
    } else if (what.startsWith("folders")) {
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.id));
      await holdSandboxForHome(t.db, lease!, first.nativeSessionId!);
    } else await loseSave(first);
    await t.say(WORDS);
    await t.drain();
    await endsOnPort(2, box);
    await nextRun(3);
    await endsOnPort(3, box);
    // As after any other such end, it tries again there.
    expect(boxOf(await nextRun(4))).toBe(box);
    taken = false;
    await expect.poll(async () => (await pass()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
    await expectAnswered(first, box);
    expect(t.boxes.size).toBe(1);
  }, 700_000);

  /** The server dies at once: nothing it had begun goes on. */
  async function kill({ child }: Awaited<ReturnType<typeof t.otherServer>>) {
    const ended = once(child, "exit");
    child.kill("SIGKILL");
    await ended;
  }

  /** The newest run ends on the port, and the next one starts in the same sandbox. Then the port is free, and the answer comes from there. */
  async function staysAndAnswers(runs: number, box: string, free: () => void) {
    await endsOnPort(runs, box);
    expect(boxOf(await nextRun(runs + 1)), "the sandbox of the next run").toBe(box);
    free();
    await expect.poll(async () => (await pass()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
    expect(boxOf((await t.runs()).at(-1)!)).toBe(box);
    expect(t.boxes.size).toBe(1);
  }

  /** Each turn that reached the model: in which conversation, counted in their order, and how many turns that knew before. */
  async function conversations() {
    const turns = await t.turns(), threads = [...new Set(turns.map(turn => turn.thread))];
    return turns.map(turn => [threads.indexOf(turn.thread) + 1, turn.before]);
  }

  boxIt("stays in the sandbox while only that has the last turn of an earlier conversation, which a Retry replaced there in the same session", async () => {
    // The second turn is answered, but the store refuses its save, and then the server is gone.
    const server = await t.otherServer();
    await t.say("Check March.", {}, server.wakeup);
    const { first, box } = await saved((await t.runs())[0]!);
    storage.refuse = (method, path) => method === "PUT" && decodeURIComponent(path).includes("/native-harness-backups/");
    await t.say("Check May.", {}, server.wakeup);
    await kill(server);
    storage.refuse = undefined;
    // The provider refuses to go on with that conversation. A Retry opens another one beside it, and that one is saved.
    await t.refuseNextResume();
    await t.say("Check June.");
    await t.drain();
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
      observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    expect(retry, "a Retry").toMatchObject({ accepted: true });
    await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    await pass();
    const { first: second } = await saved((await t.runs()).at(-1)!);
    expect(second.nativeSessionId, "the same session").toBe(first.nativeSessionId);
    expect(await conversations()).toEqual([[1, 0], [1, 1], [2, 0]]);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    let taken = true;
    takePort(() => taken);
    await t.say(WORDS);
    await t.drain();
    const runs = (await t.runs()).length;
    await endsOnPort(runs, box);
    await nextRun(runs + 1);
    await staysAndAnswers(runs + 1, box, () => { taken = false; });
    expect(await conversations()).toEqual([[1, 0], [1, 1], [2, 0], [2, 1]]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 700_000);

  boxIt("stays in the sandbox while only that has the newest turn, whose save the store refused, beside an older save that is good", async () => {
    const server = await t.otherServer();
    await t.say("Check March.", {}, server.wakeup);
    const { box } = await saved((await t.runs())[0]!);
    storage.refuse = (method, path) => method === "PUT" && decodeURIComponent(path).includes("/native-harness-backups/");
    await t.say("Check May.", {}, server.wakeup);
    await kill(server);
    storage.refuse = undefined;
    t.boxes.get(box)!.halt();
    let taken = true;
    takePort(() => taken);
    await t.say(WORDS);
    await t.drain();
    // The first start after that server's death ends its run at once. The next run begins a new conversation, and has its three tries.
    await expect.poll(async () => { await pass(); return (await t.runs()).length; }, { timeout: 60_000 }).toBe(4);
    await staysAndAnswers(4, box, () => { taken = false; });
    expect(await conversations()).toEqual([[1, 0], [1, 1], [2, 0]]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 700_000);

  boxIt("stays in the sandbox while only that has a turn that was sent as the server died, and of which nothing was written down", async () => {
    const GATE = 41_927_306;
    const server = await t.otherServer();
    await t.say("Check March.", {}, server.wakeup);
    const { box } = await saved((await t.runs())[0]!);
    // The database takes its time with every word about a turn. Meanwhile the turn has reached the model.
    await t.db.execute(sql.raw(`create function slow_turn_events() returns trigger language plpgsql as $$begin perform pg_advisory_xact_lock_shared(${GATE}); return new; end$$`));
    await t.db.execute(sql.raw(`create trigger slow_turn_events before insert on heartbeat_run_events for each row when (new.event_type like 'turn.%') execute function slow_turn_events()`));
    let closed!: () => void, open!: () => void;
    const isClosed = new Promise<void>(resolve => { closed = resolve; }), opened = new Promise<void>(resolve => { open = resolve; });
    const gate = t.db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${GATE})`); closed(); await opened; });
    await isClosed;
    try {
      void t.say("Check May.", {}, server.wakeup);
      await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(2);
      await kill(server);
      // What it had asked of the database ends with it.
      await t.db.execute(sql`select pg_terminate_backend(pid) from pg_locks where locktype = 'advisory' and objid = ${GATE} and not granted`);
    } finally {
      open();
      await gate;
      await t.db.execute(sql`drop trigger slow_turn_events on heartbeat_run_events`);
      await t.db.execute(sql`drop function slow_turn_events()`);
    }
    // The sandbox starts again as well, and what the dead server held runs out. The next one can't go on with that turn: by itself it
    // begins a new conversation in the same sandbox.
    t.boxes.get(box)!.halt();
    const over = new Date(Date.now() - 60_000), id = (await t.runs())[1]!.id;
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: over }).where(eq(nativeRunFinalizations.runId, id));
    await t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: over }).where(eq(heartbeatRuns.id, id));
    let taken = true;
    takePort(() => taken);
    await nextRun(3);
    const sent = (await t.runs())[1]!;
    const said = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, sent.id), like(heartbeatRunEvents.eventType, "turn.%")));
    expect([sent.status, said], "the run whose turn was sent").toEqual(["failed", []]);
    await staysAndAnswers(3, box, () => { taken = false; });
    expect(await conversations()).toEqual([[1, 0], [1, 1], [2, 0]]);
    expect(await t.heard("Check May."), "in the conversation that was cut off, and in the one that answers").toBe(2);
  }, 700_000);
});
