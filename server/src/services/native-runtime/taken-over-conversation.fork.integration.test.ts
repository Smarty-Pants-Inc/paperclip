// Fork: a task gets two starts at once, on two servers. The second one stops the first one's idle Runner in the sandbox and takes its
// port. The first server used to start its Runner again and again on that port. That left the first conversation in a state that no later
// start could open: the person's next message ran into it and failed, although the last turn was saved. Two server processes, the real
// queue, database, executor and Runner. The sandbox provider and the model are stand-ins.
//
// The save takes the place of what the Runner left only when nothing in the sandbox is newer than it. Each question about that has a case of
// its own below, which goes on in the old conversation when the question isn't asked.
import { createHash, randomUUID } from "node:crypto";
import { appendFile, mkdir, readdir, readFile, rm, truncate, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentTaskSessions, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { joinServers } from "../../__tests__/helpers/one-of-several-servers.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { homeLeftOutHeld } from "../home-left-out.fork.js";
import { noteSaveUpload } from "./ended-turn-unsaved.fork.js";
import { MAX_NATIVE_HARNESS_BYTES } from "./native-harness-backup-archive.js";
import { preTurnRetrySession } from "./pre-turn-session.js";

const WORDS = "Yes, it may delete them.";

describeEmbeddedPostgres("a conversation whose sandbox a second start of the task took", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 4);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, leave: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    // As a real one: its own services hide their environment, and after a sleep it starts anew.
    t = await refusingSandboxTask(fixture, { ownProcesses: true, ownServices: "hidden" });
    t.provider.reopenRecordedFolder = t.provider.bootsAnew = true;
    leave = await joinServers(t.db, fixture.current.temporary.connectionString);
  });
  afterEach(async () => { await leave?.(); leave = undefined; await t?.close(); });

  type Run = Awaited<ReturnType<typeof t.runs>>[number];
  type Order = { command: string; args?: string[] };
  const saves = async (run: Run) => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, run.id))).map(save => save.status);
  const inBox = (order: Order) => t.pluginWorkerManager.call("", "environmentExecute", { ...order, providerLeaseId: [...t.boxes.keys()][0] } as never) as Promise<{ stdout: string }>;
  const asleep = () => { for (const box of t.boxes.values()) box.halt(); };

  /** The task's two starts. The first one's server ends either when it has let its conversation go, or before it notices anything. */
  async function twoStarts(firstServer: "notices" | "has ended") {
    const start = (own: boolean) => [t.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: t.issueId, mutation: "create" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, source: "issue.create", wakeReason: "issue_assigned",
        // It was made before the first one had a conversation to go on with, so it has its own.
        ...(own ? { forceFreshSession: true } : {}) } }] as unknown as Parameters<typeof t.heartbeat.wakeup>;
    const server = await t.otherServer(), orders: Order[] = [];
    const end = async () => { const ended = new Promise(done => server.child.once("exit", done)); server.child.kill("SIGKILL"); await ended; };
    t.provider.beforeOrder = async order => { if (order.args?.[2] === "paperclip-runner-launch") orders.push(order); };
    await server.wakeup(...start(false));
    const first = (await t.runs())[0]!;
    expect(first.status, first.error ?? "first start").toBe("succeeded");
    await expect.poll(() => saves(first), { timeout: 60_000 }).toEqual(["current"]);
    if (firstServer === "has ended") await end();
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    // It was claimed just before the first one was written down as over. Nobody can bring about that moment on demand, so the time of
    // that end is written by hand.
    t.provider.beforeOrder = async order => {
      const next = order.args?.[2] === "paperclip-runner-launch" ? (await t.runs())[1] : undefined;
      if (next?.startedAt) await t.db.update(heartbeatRuns).set({ finishedAt: new Date(next.startedAt.getTime() + 687) }).where(eq(heartbeatRuns.id, first.id));
    };
    await t.heartbeat.wakeup(...start(true));
    const second = (await t.drain())[1]!;
    delete t.provider.beforeOrder;
    expect(second.status, second.error ?? "second start").toBe("succeeded");
    expect(second.nativeSessionId).not.toBe(first.nativeSessionId);
    await expect.poll(() => saves(second), { timeout: 60_000 }).toEqual(["current"]);
    return { first, second, launch: orders[0]!, end };
  }

  /** What a server without the repair of the restarts left behind. The task still names the first conversation. Its Runner was started again
   * with the very command of its first start: on the port that the second one holds, and once more with nobody there to hear its reports. */
  async function damagedFirstConversation() {
    const { first, second, launch } = await twoStarts("has ended");
    const left = async () => JSON.parse((await inBox({ command: "sh", args: ["-c", `cat "$(dirname "$1")/runner-state.json"`, "test", launch.args![3]!] })).stdout) as
      { diagnostics: string[]; outbox: unknown[] };
    await inBox(launch);
    await expect.poll(async () => (await left()).diagnostics.join(), { timeout: 30_000 }).toContain("runner_ingress_bind_conflict");
    asleep();
    await inBox(launch);
    await expect.poll(async () => (await left()).outbox.length, { timeout: 30_000 }).toBeGreaterThan(0);
    asleep();
    await t.db.update(agentTaskSessions).set({ lastRunId: first.id, sessionDisplayId: first.sessionIdAfter,
      sessionParamsJson: { ...(await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId)))[0]!.sessionParamsJson, sessionId: first.nativeSessionId } })
      .where(eq(agentTaskSessions.taskKey, t.issueId));
    return { first, second, launch };
  }

  const setAside = async (launch: Order, run: Run) => (await inBox({ command: "sh",
    args: ["-c", `ls -d "$(dirname "$(dirname "$1")")".crashed-before-"$2" 2>/dev/null || true`, "test", launch.args![3]!, run.id] })).stdout.trim();

  boxIt("is let go by the first server, and the person's next message is answered at once by the conversation that worked last", async () => {
    const { first, second, end } = await twoStarts("notices");
    // The first server has said that it holds the conversation no more.
    await expect.poll(async () => ((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.id)))[0]
      ?.failureDetail as { warmSessionClosed?: unknown } | null)?.warmSessionClosed !== undefined, { timeout: 60_000 }).toBe(true);
    expect(t.launches.filter(id => id === first.runnerInstanceId), "starts of the first Runner").toHaveLength(1);
    await end();
    asleep();
    await t.say(WORDS);
    const runs = await t.drain();
    expect(runs.map(run => [run.status, run.nativeSessionId]), runs.at(-1)!.error ?? "answer").toEqual([["succeeded", first.nativeSessionId],
      ["succeeded", second.nativeSessionId], ["succeeded", second.nativeSessionId]]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  boxIt("goes on from its save when its Runner had been started again on the taken port: no run fails, and nobody has to press Retry", async () => {
    const { first, second, launch } = await damagedFirstConversation();
    await t.say(WORDS);
    const runs = await t.drain(), answer = runs.at(-1)!;
    expect(runs.map(run => [run.status, run.nativeSessionId]), answer.error ?? "answer").toEqual([["succeeded", first.nativeSessionId],
      ["succeeded", second.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    // The conversation knows its earlier turn, and it was asked once.
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
    // What the Runner had left is still there, beside the save, and one Runner stands.
    expect(await setAside(launch, answer)).not.toBe("");
    expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
    // The answer is saved, and the next message goes on from it.
    await expect.poll(() => saves(answer), { timeout: 60_000 }).toEqual(["current"]);
    await t.say("And the older ones?");
    const next = (await t.drain()).at(-1)!;
    expect([next.status, next.nativeSessionId], next.error ?? "next answer").toEqual(["succeeded", first.nativeSessionId]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0, 1, 2]);
  }, 300_000);

  boxIt("is left alone while something of it still lives in the sandbox", async () => {
    const { launch } = await damagedFirstConversation();
    // A tool that the agent had started: it names the conversation's folder, as each of them does.
    let alive = false;
    t.provider.beforeOrder = async order => {
      if (alive || order.args?.[2] !== "paperclip-runner-left-in-sandbox") return;
      alive = true;
      await inBox({ command: "sh",
        args: ["-c", `TOOL_OF="$1" setsid sleep 300 </dev/null >/dev/null 2>&1 &`, "test", launch.args![3]!] });
    };
    await t.say(WORDS);
    await t.drain();
    expect(alive, "the sandbox was asked").toBe(true);
    const run = (await t.runs())[2]!;
    expect(run.status).toBe("failed");
    expect(await setAside(launch, run)).toBe("");
  }, 300_000);

  type Server = Awaited<ReturnType<typeof t.otherServer>>;
  type State = { nextSourceSeq: number; ackedSourceSeq: number; outbox: Record<string, unknown>[]; processedCommands: Record<string, { status: string }> };
  const disk = () => [...t.boxes.values()][0]!.outside("/box");
  const inSandbox = async (end: string) => (await readdir(disk(), { recursive: true })).filter(path => path.endsWith(end)).map(path => join(disk(), path));
  const left = async () => JSON.parse(await readFile((await inSandbox("/runner/runner-state.json"))[0]!, "utf8")) as State;
  const change = async (edit: (state: State) => unknown) => {
    const state = await left();
    edit(state);
    await writeFile((await inSandbox("/runner/runner-state.json"))[0]!, JSON.stringify(state));
  };
  const killed = async (server: Server) => { if (server.child.signalCode) return; const ended = new Promise(done => server.child.once("exit", done)); server.child.kill("SIGKILL"); await ended; };

  /** The last turn was answered and saved on another server. That server is gone, and so is the Runner. Since then the Runner was started
   * once more, and nobody heard it. By its own command line: then its marker and the record of its processes are still those of the turn. */
  async function leftBehind(beforeItsEnd?: (first: Run) => Promise<unknown>, byItsOwnCommandLine = false, homeTooLarge = false) {
    let launch: Order | undefined;
    t.provider.beforeOrder = async order => {
      if (order.args?.[2] === "paperclip-runner-launch") launch ??= structuredClone(order);
      // The home is measured just before it is saved. The large file takes no room on the disk.
      if (order.args?.[2] === "paperclip-home-limit") {
        const home = join(dirname((await inSandbox("/session.jsonl"))[0]!), "../..", order.args[1]!.match(/pi-sessions\/[0-9a-f]{64}\/pi-home/)![0]);
        await mkdir(join(home, "big"), { recursive: true });
        await writeFile(join(home, "notes.txt"), "March");
        await writeFile(join(home, "big/only.txt"), "");
        if (homeTooLarge) await truncate(join(home, "big/only.txt"), MAX_NATIVE_HARNESS_BYTES);
      }
    };
    const server = await t.otherServer();
    await t.say("Check March.", {}, server.wakeup);
    const first = (await t.runs())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(() => saves(first), { timeout: 60_000 }).toEqual(["current"]);
    await beforeItsEnd?.(first);
    await killed(server);
    delete t.provider.beforeOrder;
    asleep();
    const { ackedSourceSeq } = await left();
    // The program and its arguments stand behind what the server's launch is told: marker, nonce, Runner, script and folder for diagnostics.
    // The shell ends a moment after that: a program that isn't in a session of its own yet would end with it.
    // The old one is killed, but it holds the port until it is really gone.
    await expect.poll(() => [...t.boxes.values()].reduce((alive, box) => alive + box.runners(), 0), { timeout: 30_000 }).toBe(0);
    await inBox(byItsOwnCommandLine ? { ...launch!, args: ["-c", 'setsid "$@" </dev/null >/dev/null 2>&1 & sleep 1', "test", ...launch!.args!.slice(8)] } : launch!);
    await expect.poll(async () => (await left()).outbox, { timeout: 30_000 }).toMatchObject([{ eventType: "runner.reconciled", sourceSeq: ackedSourceSeq + 1 }]);
    asleep();
    return first;
  }

  /** This server does its own work until the words were heard. The waits that it writes down are over. */
  async function untilHeard(words = WORDS, enough = async () => false) {
    await t.drain();
    for (const until = Date.now() + 90_000; !await enough() && await t.heard(words) === 0 && Date.now() < until; await new Promise(done => setTimeout(done, 200))) {
      const soon = new Date(Date.now() + 300_000);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await settleUnrecoverableExecutions(t.db, soon);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(soon);
      await t.drain();
    }
    return (await t.drain()).slice(1);
  }
  /** What the server wrote into the run's log itself. */
  const said = async (run: Run) => (await t.heartbeat.readLog(run.id, { limitBytes: 1_000_000 })).content.split("\n").filter(line => line.includes("[paperclip-runner]")).join("\n");
  const story = (runs: Run[]) => JSON.stringify(runs.map(run => [run.status, run.nativeSessionId, run.error]));

  // A real sandbox is a whole system: its own services run as the Runner's user, belong to its first process, and begin at each waking.
  const ownServiceBegins = () => inBox({ command: "sh", args: ["-c", "setsid tail -f /dev/null </dev/null >/dev/null 2>&1 &"] });

  boxIt("goes on from its save at the first start when the sandbox booted anew and its own services began after that", async () => {
    const first = await leftBehind(undefined, true);
    await ownServiceBegins();
    await t.say(WORDS);
    const later = (await t.drain()).slice(1);
    expect(later.map(run => [run.status, run.nativeSessionId]), `${story(later)} ${await said(later[0]!)}`).toEqual([["succeeded", first.nativeSessionId]]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  const event = (state: State, eventType: string, sourceSeq = state.nextSourceSeq) => ({ ...structuredClone(state.outbox[0]!), eventType, sourceSeq });
  const NEWER: Record<string, { before?: (first: Run) => Promise<unknown>; after?: (first: Run) => unknown; byItsOwnCommandLine?: boolean; says?: string }> = {
    "work of the turn was never delivered": { after: () => change(state => { state.outbox.push(event(state, "item.completed")); state.nextSourceSeq++; }) },
    "a number is missing in what was never delivered": { after: () => change(state => { state.outbox = [event(state, "runner.reconciled")]; state.nextSourceSeq++; }) },
    "an order is still open in the Runner's file": { after: () => change(state => { Object.values(state.processedCommands).at(-1)!.status = "pending"; }) },
    "the Runner's file about the model's turn can't be read": { after: async () => writeFile((await inSandbox("/codex-provider-state.json"))[0]!, "{") },
    // Settled as well, but not what was saved.
    "the Runner has carried out an order that the save lacks": { after: () => change(state => { state.processedCommands.later = structuredClone(Object.values(state.processedCommands).at(-1)!); }),
      says: "save_is_of_another_state" },
    "the Runner's file about the model names another last turn than the save": { after: async () => {
      const [file] = await inSandbox("/codex-provider-state.json");
      await writeFile(file!, JSON.stringify({ ...JSON.parse(await readFile(file!, "utf8")), completedProviderTurnId: "a-later-turn" }));
    }, says: "save_is_of_another_state" },
    "its conversation has a line that the save lacks": { after: async () => appendFile((await inSandbox("/session.jsonl"))[0]!, '{"type":"message","id":"later"}\n') },
    "the save left a folder of the home out": {},
    "a later start of the Runner was heard": { before: async () => {
      const { nextSourceSeq } = await left();
      for (const box of t.boxes.values()) box.crashRunner();
      await expect.poll(left, { timeout: 60_000 }).toMatchObject({ outbox: [], nextSourceSeq: nextSourceSeq + 1, ackedSourceSeq: nextSourceSeq });
    } },
    "the server wrote work of the turn down after the save": { after: first => t.db.update(heartbeatRunEvents).set({ createdAt: new Date() })
      .where(and(eq(heartbeatRunEvents.runId, first.id), eq(heartbeatRunEvents.eventType, "turn.completed"))) },
    "the Runner's last start is not the reason why it can't be opened": { after: first => { t.provider.beforeOrder = async order => {
      if (order.args?.[2] === "paperclip-runner-recovery-check") await t.db.update(environmentLeases).set({ status: "active" }).where(eq(environmentLeases.heartbeatRunId, first.id));
    }; } },
    // It never slept, and such a tool looks like one of its services.
    "a tool that hides its environment is left": { before: async () => { t.provider.bootsAnew = false; },
      after: () => inBox({ command: "sh", args: ["-c", "setsid perl -e 'syscall(157, 4, 0, 0, 0, 0); sleep 300' </dev/null >/dev/null 2>&1 &"] }) },
    // A tool of the Runner could be among them.
    "the sandbox never slept and something in it began after the Runner's last look": { before: async () => { t.provider.bootsAnew = false; },
      after: ownServiceBegins, byItsOwnCommandLine: true, says: "lineage_unattributed_orphan count=1" },
    // Then nobody knows what it had started, and only a new boot would have ended all of it.
    "the sandbox never slept and the record of the Runner's processes is lost": { before: async () => { t.provider.bootsAnew = false; },
      after: async () => { for (const folder of await inSandbox("/process-lineage")) await rm(folder, { recursive: true }); }, says: "lineage_journal_unavailable" },
    "work of the turn was never delivered, and the sandbox's own services began after a new boot": { after: async () => {
      await change(state => { state.outbox.push(event(state, "item.completed")); state.nextSourceSeq++; });
      await ownServiceBegins();
    }, byItsOwnCommandLine: true, says: "The saved turn does not take the place of what the gone Runner left: turn_left_open" },
  };
  boxIt.each(Object.keys(NEWER))("doesn't go on as if nothing were missing when %s", async what => {
    const home = what.includes("home");
    const first = await leftBehind(NEWER[what]!.before, NEWER[what]!.byItsOwnCommandLine, home);
    await NEWER[what]!.after?.(first);
    const [file] = await inSandbox("/runner/runner-state.json"), before = await readFile(file!, "utf8");
    await t.say(WORDS);
    const later = await untilHeard();
    expect(later.filter(run => run.status === "succeeded" && run.nativeSessionId === first.nativeSessionId), story(later)).toEqual([]);
    // Not in silence: another conversation answers, and its agent reads why it is new. What the Runner left lies where it was.
    expect((await t.turns()).at(-1)!.text, story(later)).toContain("Why this conversation is new");
    expect((await readdir(disk(), { recursive: true })).filter(path => /\.(?:crashed-before|save-for)-/.test(path)), story(later)).toEqual([]);
    expect(await readFile(file!, "utf8")).toBe(before);
    if (NEWER[what]!.says) expect(await said(later[0]!)).toContain(NEWER[what]!.says);
    if (home) {
      expect(await inSandbox("/pi-home/big/only.txt")).toHaveLength(1);
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.id));
      expect(await homeLeftOutHeld(t.db, lease!), "the sandbox is kept for it").toBe(true);
    }
  }, 300_000);

  // Until the save lies whole beside it, the Runner's folder is where it was. So the next start finds what this one found.
  boxIt.each(["is refused", "ends with its server"])("goes on at a later start when the upload of the save %s", async how => {
    const first = await leftBehind(), server = how === "is refused" ? null : await t.otherServer();
    let broken = 0;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "in" || !to.includes("/sessions/") || broken++) return false;
      if (server) await killed(server);
      return true;
    };
    if (server) {
      void t.say(WORDS, {}, server.wakeup).catch(() => undefined);
      await expect.poll(() => broken, { timeout: 60_000 }).toBe(1);
      await killed(server);
      // Its claim on the run has run out, and the next server takes the run over, as a server does at its start.
      await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "observed"));
      await t.heartbeat.recoverNativeRunsAfterRestart();
    } else {
      await t.say(WORDS);
      await t.drain();
      expect(broken).toBe(1);
    }
    const later = await untilHeard();
    expect(later.at(-1), story(later)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), story(later)).toEqual([0, 1]);
    expect((await lying()).filter(path => path.includes("save-for")), "what came of the first upload").toEqual([]);
    // What was set aside is only in this sandbox, so it is kept, also after the next save.
    await expect.poll(() => saves(later.at(-1)!), { timeout: 60_000 }).toEqual(["current"]);
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, later.at(-1)!.id));
    expect(await Promise.all(leases.map(lease => homeLeftOutHeld(t.db, lease)))).toEqual([true]);
  }, 300_000);

  // The upload of a large save takes minutes, and what spoke for the save can have changed by its end. Then the Runner's folder stays where it is.
  const MEANWHILE: Record<string, { happens: (start: Run) => Promise<unknown>; status: Run["status"]; goesOnLater?: boolean; writesAgain?: string }> = {
    "a line of its conversation is written": { happens: async () => appendFile((await inSandbox("/session.jsonl"))[0]!, '{"type":"message","id":"later"}\n'), status: "failed" },
    "something of it lives again": { happens: async () => inBox({ command: "sh", args: ["-c", 'setsid sh -c "sleep 200; : $1" </dev/null >/dev/null 2>&1 &', "test",
      (await inSandbox("/runner/runner-state.json"))[0]!] }), status: "failed", goesOnLater: true /* the sandbox sleeps in between, and that ends it */ },
    "another server takes the start over": { happens: start => t.db.update(nativeRunFinalizations).set({ leaseOwner: "another-server" }).where(eq(nativeRunFinalizations.runId, start.id)), status: "running" },
    "the person stops the start": { happens: start => t.heartbeat.cancelRun(start.id, "Cancelled by a user", { cancellationRequestId: randomUUID(), cancellationRequestedByUserId: t.owner,
      resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } }).catch(error => { if (!String(error?.message).startsWith("Stop is recorded")) throw error; }), status: "cancelled", goesOnLater: true, writesAgain: "Now, please." },
  };
  boxIt.each(Object.keys(MEANWHILE))("the save doesn't take its place when, during the upload, %s", async what => {
    const first = await leftBehind(), [file] = await inSandbox("/runner/runner-state.json"), before = await readFile(file!, "utf8");
    let start: Run | undefined, afterIt: string | undefined;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "in" || !to.includes(".save-for-") || !to.endsWith("runner") || start) return false;
      start = (await t.runs()).find(run => run.status === "running")!;
      await MEANWHILE[what]!.happens(start);
      return false;
    };
    // Read when the start is over, before any other one begins.
    t.provider.before = async () => { if (start && afterIt === undefined && (await t.runs()).find(run => run.id === start!.id)!.status !== "running") afterIt = await readFile(file!, "utf8").catch(() => "gone"); };
    await t.say(WORDS);
    await t.drain();
    expect(start, "the save was uploaded").toBeDefined();
    expect(afterIt ?? await readFile(file!, "utf8")).toBe(before);
    expect((await lying()).filter(path => path.includes(`crashed-before-${start!.id}`)), await said(start!)).toEqual([]);
    if (what.startsWith("another server")) return;
    expect((await t.runs()).find(run => run.id === start!.id)!.status).toBe(MEANWHILE[what]!.status);
    const { goesOnLater = false, writesAgain } = MEANWHILE[what]!;
    if (writesAgain) await t.say(writesAgain);
    const later = await untilHeard(writesAgain);
    expect(later.at(-1)!.nativeSessionId === first.nativeSessionId, story(later)).toBe(goesOnLater);
    expect((await t.turns()).at(-1)!.before, story(later)).toBe(goesOnLater ? 1 : 0);
  }, 300_000);

  // The last step is two moves: the Runner's folder aside, the save into its place. The sandbox can end the command in between, and one that was
  // paused there goes on when it is woken. The next start can also find a sandbox that doesn't answer yet.
  boxIt.each([["never goes on", 2], ["goes on just before the next start undoes it", 2], ["goes on while the next start is at work", 2],
    ["the sandbox leaves the next start's first command without an answer", 2], ["the sandbox answers nothing of it in the whole next start", 3],
    ["the sandbox answers nothing of it in the whole next start, and never says anything about an older conversation's upload", 3], ["the sandbox never answers it", 4]] as const)(
    "goes on in the same conversation when the last step is cut between its two moves: %s", async (then, starts) => {
    const first = await leftBehind();
    let cut: string[] | undefined, late: { stdout: string } | undefined, silent = then.includes("never answers") ? Infinity : then.includes("whole next start") ? 3 : then.includes("without an answer") ? 1 : 0;
    // The task's older conversation has already had its one start that nobody answered.
    const older = createHash("sha256").update("an older conversation").digest("hex");
    if (then.includes("older")) await noteSaveUpload(t.db, { companyId: first.companyId, runId: first.id }, { folder: join(dirname(dirname((await inSandbox("/runner/runner-state.json"))[0]!)), `../${older}.save-for-${randomUUID()}-0123abcd`),
      sandbox: [...t.boxes.keys()][0]!, save: "older", lies: true, silent: true });
    const rest = async () => { late ??= await inBox({ command: "sh", args: ["-c", 'mv -T -- "$2" "$1" 2>&1 || mv -T -- "$3" "$1" 2>&1 || true', "test", ...cut!.slice(3)] }); };
    t.provider.around = async (args, run) => {
      if (args[2] === "paperclip-runner-save-in-place" && !cut) {
        cut = args;
        await inBox({ command: "sh", args: ["-c", 'mv -- "$1" "$3"', "test", ...args.slice(3)] });
        return { exitCode: null, signal: "SIGKILL", stdout: "", stderr: "", timedOut: true };
      }
      if (args.some(arg => arg.includes(older))) return { exitCode: null, signal: "SIGKILL", stdout: "", stderr: "", timedOut: true };
      const undoes = cut && /^paperclip-runner-(?:undo-cut|clear)-save$/.test(args[2] ?? "");
      if (undoes && silent-- > 0) return { exitCode: null, signal: "SIGKILL", stdout: "", stderr: "", timedOut: true };
      if (undoes && then.includes("just before")) await rest();
      const answer = await run();
      if (undoes && then.includes("at work")) await rest();
      return answer;
    };
    await t.say(WORDS);
    const later = await untilHeard();
    expect(cut, "the last step was cut").toBeDefined();
    expect(await t.heard(WORDS)).toBe(1);
    if (then.includes("never answers")) {
      // Nobody waits for such a sandbox for ever: a new conversation answers, and its agent reads why it is new.
      expect(later.map(run => run.status), story(later)).toEqual(["failed", "failed", "failed", "succeeded"]);
      expect(later.at(-1)!.nativeSessionId).not.toBe(first.nativeSessionId);
      return;
    }
    if (then.includes("at work")) expect(late?.stdout, "its second move came too late").toContain("No such file");
    expect(later.map(run => [run.status, run.nativeSessionId]), story(later)).toEqual([...Array.from({ length: starts - 1 }, () => ["failed", first.nativeSessionId]), ["succeeded", first.nativeSessionId]]);
    expect((await t.turns()).map(turn => turn.before), story(later)).toEqual([0, 1]);
    expect((await lying()).filter(path => path.includes("save-for")), "what came of the first upload").toEqual([]);
    expect((await lying()).filter(path => path.split(".crashed-before-").length > 2 || /\/[0-9a-f]{64}\/.*crashed-before/.test(path)), "one folder inside the other").toEqual([]);
  }, 300_000);

  // Another server can take the run over at any moment. From then on the files are its own to change.
  boxIt.each(["just before the last step", "while the last step is at work"])("another server takes the start over %s: the two never change the files at once", async when => {
    await leftBehind();
    const [file] = await inSandbox("/runner/runner-state.json"), before = await readFile(file!, "utf8");
    let start: Run | undefined, takenAt = 0, stepEnded = 0, uploaded = false, taking: Promise<unknown> | undefined;
    const takesOver = async () => {
      start = (await t.runs()).find(run => run.status === "running")!;
      await t.db.update(nativeRunFinalizations).set({ leaseOwner: "another-server" }).where(eq(nativeRunFinalizations.runId, start.id));
      takenAt = performance.now();
    };
    t.provider.refuse = async ({ direction, to }) => { uploaded ||= direction === "in" && to.includes(".save-for-"); return false; };
    t.provider.around = async (args, run) => {
      if (when.startsWith("just before") && uploaded && !start && args[2] === "paperclip-runner-left-in-sandbox") {
        const answer = await run();
        await takesOver();
        return answer;
      }
      if (args[2] !== "paperclip-runner-save-in-place") return run();
      if (when.startsWith("while")) {
        taking = takesOver();
        await new Promise(done => setTimeout(done, 1_500)); // test-budget:allow-sleep: the other server asks for the run in this time, and nothing tells that it waits
      }
      const answer = await run();
      stepEnded = performance.now();
      return answer;
    };
    await t.say(WORDS);
    await t.drain();
    await taking;
    expect(start, "it was taken over").toBeDefined();
    if (when.startsWith("while")) expect(takenAt, "the taking over waited for the end of the step").toBeGreaterThan(stepEnded);
    else {
      expect(await readFile(file!, "utf8")).toBe(before);
      expect((await lying()).filter(path => path.includes("crashed-before"))).toEqual([]);
    }
    expect(await t.heard(WORDS), "the start that lost its run sends nothing").toBe(0);
  }, 300_000);

  // The transfer said that all went well, and the copy isn't the save.
  const INCOMPLETE: Record<string, (copy: string) => Promise<unknown>> = {
    "lacks its conversation": async copy => { for (const file of (await readdir(copy, { recursive: true })).filter(path => path.endsWith("/session.jsonl"))) await rm(join(copy, file)); },
    "has only the beginning of its conversation": async copy => { for (const file of (await readdir(copy, { recursive: true })).filter(path => path.endsWith("/session.jsonl"))) await truncate(join(copy, file), 40); },
    "lacks a file of the home": async copy => { const files = (await readdir(copy, { recursive: true })).filter(path => path.endsWith("/pi-home/notes.txt")); expect(files).toHaveLength(1); await rm(join(copy, files[0]!)); },
    "has a file of the home with other words of the same length": async copy => { const files = (await readdir(copy, { recursive: true })).filter(path => path.endsWith("/pi-home/notes.txt")); expect(files).toHaveLength(1); await writeFile(join(copy, files[0]!), "April"); },
    "lost its conversation after it was looked at": async () => undefined,
  };
  boxIt.each(Object.keys(INCOMPLETE))("an uploaded copy that %s never takes the place of the files, and the next start goes on in the conversation", async what => {
    const first = await leftBehind(), [file] = await inSandbox("/runner/runner-state.json"), before = await readFile(file!, "utf8");
    let broken = 0;
    const spoil = async () => { broken++; const copy = join(disk(), (await lying()).find(path => path.includes(".save-for-"))!); await (what.includes("after") ? INCOMPLETE["lacks its conversation"]! : INCOMPLETE[what]!)(copy); };
    t.provider.around = async (args, run) => {
      // The last look into the sandbox comes right after the copy was looked at as a whole.
      if (!broken && (await lying()).some(path => path.includes(".save-for-")) && args[2] === "paperclip-runner-left-in-sandbox") {
        if (what.includes("after")) await spoil();
      }
      return run();
    };
    t.provider.uploaded = async ({ to }) => { if (!broken && !what.includes("after") && to.includes(".save-for-") && to.endsWith("runner")) await spoil(); };
    await t.say(WORDS);
    await t.drain();
    expect(broken, "the copy was spoiled").toBe(1);
    expect(await readFile(file!, "utf8").catch(() => "gone"), "what the Runner had left").toBe(before);
    const later = await untilHeard();
    expect(later.map(run => [run.status, run.nativeSessionId]), story(later)).toEqual([["failed", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    expect((await t.turns()).map(turn => turn.before), story(later)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  // Between the record of a start and its first command another server can have taken it over. No command lies in between, so the database does it here.
  boxIt("a server that has lost the run undoes nothing in the sandbox", async () => {
    await leftBehind();
    let taken = false, undone = 0;
    t.provider.around = async (args, run) => {
      if (args[2] === "paperclip-runner-undo-cut-save") undone++;
      if (args[2] !== "paperclip-runner-save-in-place") return run();
      await t.db.execute(sql`create table if not exists test_taken (run_id uuid)`);
      await t.db.execute(sql`create or replace function test_taken_over() returns trigger language plpgsql as $$ begin
        insert into test_taken values (new.run_id); new.lease_owner := 'another-server'; new.lease_expires_at := now() + interval '15 minutes'; return new; end $$`);
      await t.db.execute(sql`create or replace trigger test_taken_over before insert on native_run_finalizations for each row execute function test_taken_over()`);
      return { exitCode: null, signal: "SIGKILL", stdout: "", stderr: "", timedOut: true };
    };
    try {
      await t.say(WORDS);
      await untilHeard(WORDS, async () => taken = (await t.db.execute<{ there: boolean }>(sql`select to_regclass('test_taken') is not null as there`))[0]!.there
        && (await t.db.execute(sql`select 1 from test_taken`)).length > 0);
    } finally { await t.db.execute(sql`drop function if exists test_taken_over cascade`); await t.db.execute(sql`drop table if exists test_taken`); }
    expect(taken, "another server has the next start").toBe(true);
    expect(undone, "commands of the server that lost it").toBe(0);
    expect(await t.heard(WORDS)).toBe(0);
  }, 300_000);

  // The order seen in use has two conversations: the second start's one has answered since, and the task still names the first. That answer was over
  // before the start that fell, so it's no reason to give the first one up. Nobody writes a second time here. A start that somebody's change of the
  // settings puts back into the queue keeps its first start time, so only its last claim says when it began.
  boxIt.each(["before that start", "between the two claims of that start"])("goes on at the next start by itself when one upload of the save is refused, although another conversation of the task has answered %s", async when => {
    const { first, second } = await damagedFirstConversation();
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    const settings = (adapterConfig: Record<string, unknown>) => t.db.update(agents).set({ adapterConfig }).where(eq(agents.id, t.agentId));
    let changed = false, refused = false, again: Run | undefined;
    t.provider.refuse = async ({ direction, to }) => !refused && direction === "in" && (refused = to.includes(".save-for-"));
    if (when.startsWith("between")) t.provider.before = async () => {
      const start = (await t.runs())[2];
      if (start?.status === "running" && !changed) {
        changed = true;
        await settings({ ...agent!.adapterConfig, env: { MONTHS: { type: "plain", value: "3" } } });
        // And back again, before the start is claimed once more.
        void expect.poll(async () => (await t.runs())[2]!.status, { interval: 10, timeout: 30_000 }).toBe("scheduled_retry").then(() => settings(agent!.adapterConfig));
      } else if (start?.status === "running" && !again && start.resultJson?.configurationSupersession) {
        again = start;
        await t.db.update(heartbeatRuns).set({ finishedAt: new Date(start.startedAt!.getTime() + 16) }).where(eq(heartbeatRuns.id, second.id));
      }
    };
    await t.say(WORDS);
    if (!when.startsWith("between")) {
      // What the page asks before a Retry, and the Retry itself: both look past that answer, back to the turn that was saved.
      const fell = (await t.drain())[2]!, asked = { companyId: fell.companyId, issueId: t.issueId, agentId: t.agentId, runId: fell.id, retry: "task" } as const;
      expect([fell.status, fell.nativeSessionId]).toEqual(["failed", first.nativeSessionId]);
      const found = { sessionId: first.nativeSessionId, lastRunId: first.id };
      expect(await preTurnRetrySession(t.db, asked)).toMatchObject(found);
      expect(await preTurnRetrySession(t.db, { ...asked, preview: true })).toMatchObject({ ...found, firstFailedStartId: fell.id });
    }
    const later = await untilHeard();
    expect(refused, `one upload of the save was refused ${story(later)}`).toBe(true);
    if (when.startsWith("between")) expect(again?.startedAt, "it was put back once").toEqual(later[1]!.startedAt);
    expect(later.map(run => [run.status, run.nativeSessionId]), story(later)).toEqual([["succeeded", second.nativeSessionId],
      ["failed", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    expect((await t.turns()).map(turn => turn.before), story(later)).toEqual([0, 0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  // No room for the save, or its transfer falls each time. Some of it is in the sandbox by then. The small files of a start fit.
  const lying = async () => (await readdir(disk(), { recursive: true })).filter(path => /\.(?:crashed-before|save-for)-[^/]*$/.test(path));
  const BROKEN = { "no room is left": "Boat command failed: tar: ./runner-state.json: Cannot write: No space left on device",
    "nor for its own remains to be cleared": "Boat command failed: tar: ./runner-state.json: Cannot write: No space left on device",
    "it takes too long": 'RPC call "environmentSyncIn" timed out after 300000ms', "it is refused": "Boat signed upload failed: the transfer was refused" };
  boxIt.each(Object.keys(BROKEN) as (keyof typeof BROKEN)[])("gives way to a new one that says why, after two starts at most, when its save never gets into the sandbox: %s", async how => {
    const first = await leftBehind(), [file] = await inSandbox("/runner/runner-state.json"), before = await readFile(file!, "utf8");
    let uploads = 0;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "in" || !to.includes(".save-for-") && !(how.startsWith("nor") && (await lying()).length)) return false;
      uploads++;
      await mkdir([...t.boxes.values()][0]!.outside(to), { recursive: true });
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: BROKEN[how] });
    };
    // The first try of each to clear, just after the fall, runs into the same full disk.
    const tried = new Set<string>();
    t.provider.answersCommand = args => how.startsWith("nor") && args[2] === "paperclip-runner-clear-save" && args.slice(3).some(arg => tried.size < tried.add(arg).size)
      ? { exitCode: 1, stderr: "No space left on device" } : undefined;
    await t.say(WORDS);
    const later = await untilHeard();
    expect(later.map(run => run.status), story(later)).toEqual(["failed", "failed", "succeeded"]);
    expect(uploads).toBe(2);
    expect(await t.heard(WORDS)).toBe(1);
    expect(later.at(-1)!.nativeSessionId).not.toBe(first.nativeSessionId);
    expect((await t.turns()).at(-1)!.text).toContain("Why this conversation is new");
    // What the Runner left and the save are as they were, and nothing of the tries is left.
    expect(await lying()).toEqual([]);
    expect(await readFile(file!, "utf8")).toBe(before);
    expect(await saves(first)).toEqual(["current"]);
  }, 300_000);
});
