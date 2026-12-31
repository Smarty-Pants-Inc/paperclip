// Fork: a start fell while Pi opened the saved conversation, and its Runner did not end the way the server expects. The next start
// finds two Runner states in the computer. It goes on in the same conversation when the fallen one did no work and its Runner is gone.
// The first part has real PostgreSQL, queue, Runner, controller journal and archive scripts; the computer is a second local folder.
// The second part has a sandbox with processes and files of its own, and a second server.
import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, desc, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { agentRoutes } from "../../routes/agents.js";
import { errorHandler } from "../../middleware/index.js";
import { freshAfterReset } from "../../__tests__/helpers/reset-before-turn.fork.js";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRuns, issueComments, issueRecoveryActions, nativeHarnessBackups, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { inspectDurablePrpCheckpointHeader } from "../../vendor/paperclip-runner/index.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { requestTaskRetry } from "../task-retry.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { encryptNativeRunnerCheckpointParts, loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { archiveRemoteRunnerAuthorityState, closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

type Json = Record<string, any>;
type Archive = Parameters<typeof archiveRemoteRunnerAuthorityState>[0];
type Execute = Archive["runner"]["execute"];

const onThisHost: Execute = async ({ command, args, timeoutMs }) => {
  const done = spawnSync(command, args ?? [], { encoding: "utf8", timeout: timeoutMs });
  return { exitCode: done.status, signal: done.signal, timedOut: false, stdout: done.stdout, stderr: done.stderr, pid: done.pid, startedAt: null };
};
const unconfirmed = (suspend: Json) => ({ commandId: suspend.commandId, controllerSeq: suspend.controllerSeq, commandType: "runner.suspend", lifecycle: "suspended" });

describeEmbeddedPostgres("the start after one that fell while Pi opened the conversation", () => {
  let beforeMove: undefined | ((move: Pick<Archive, "archiveKey" | "priorIdentity"> & Required<Pick<Archive, "current">>) => Promise<void>);
  const open = piConversationFixture(async ({ root, execution, db }) => {
    const session = execution.session.normalizedSessionId!, controller = join(root, session);
    const box = join(root, "sessions", session), runner = join(box, "runner");
    mkdirSync(runner, { recursive: true, mode: 0o700 });
    // Each start begins from the last good turn that the server saved.
    const [good] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.nativeSessionId, session),
      eq(heartbeatRuns.status, "succeeded"))).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
    if (good) {
      await rm(join(controller, "control-plane"), { recursive: true, force: true });
      expect(await restoreNativeRunnerCheckpoint(db, { ...execution.binding, runId: good.id }, controller, session)).toBeTruthy();
    }
    return {
      runnerStateDirectory: runner,
      controlPlaneRegistration: async authority => {
        await registerNativeRunnerCheckpoint({ db, binding: execution.binding, bootId: (await currentNativeControllerIdentity()).bootId, authority });
        return registerRunnerPrpAuthority({ companyId: execution.binding.companyId, runId: execution.binding.runId, authority });
      },
      readRunnerState: async () => JSON.parse(readFileSync(join(runner, "runner-state.json"), "utf8")),
      archiveExternalRunnerState: async archive => {
        const look = beforeMove;
        beforeMove = undefined;
        await look?.({ ...archive, current: { db, execution } });
        return archiveRemoteRunnerAuthorityState({ ...archive, current: { db, execution }, remoteSessionRoot: box, remoteStateDirectory: runner,
          runner: { execute: onThisHost } });
      },
    };
  });
  type Task = Awaited<ReturnType<typeof open>>;

  /** Writes these commands into a run's saved journal, in place of the ones it has. */
  async function saveCommands(db: Task["db"], binding: { companyId: string; issueId: string; runId: string }, commands: Json[]) {
    const journal = (await loadNativeRunnerCheckpoint(db, binding))!;
    const records = new Map(commands.map((command, index) => [`command:${index + 1}`, JSON.stringify({ ...command, controllerSeq: index + 1 })]));
    records.set("cursor", JSON.stringify({ ...JSON.parse(journal.records.get("cursor")!), commandCount: commands.length }));
    for (const part of await encryptNativeRunnerCheckpointParts(binding, records)) {
      if (!journal.records.has(part.part)) await db.insert(nativeRunnerCheckpoints).values(part);
      else await db.update(nativeRunnerCheckpoints).set({ material: part.material }).where(and(eq(nativeRunnerCheckpoints.companyId, binding.companyId),
        eq(nativeRunnerCheckpoints.issueId, binding.issueId), eq(nativeRunnerCheckpoints.runId, binding.runId), eq(nativeRunnerCheckpoints.part, part.part)));
    }
  }

  /** One finished turn. Then the person's message, whose start gets no answer from Pi: to its first word, or to the opening. */
  async function fallenStart(silentTo: "initialize" | "thread/resume") {
    beforeMove = undefined;
    const t = await open(undefined, true), { db, companyId, agentId, issueId, owner } = t;
    const say = async (body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body }).returning();
      await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
        requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId, taskId: issueId,
          wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };
    const pi = join(t.root, "pi-proxy");
    await rename(pi, `${pi}.real`);
    await writeFile(pi, `#!/bin/sh\nif [ "$(cat '${t.mode}')" = silent ]; then exec sleep 600; fi\nexec '${pi}.real' "$@"\n`, { mode: 0o700 });
    await writeFile(t.mode, silentTo === "initialize" ? "silent" : "timeout");
    await say("Check the violet ledger");
    const failed = (await t.drain()).at(-1)!;
    await writeFile(t.mode, "ok");
    expect(failed, failed.error ?? "the fallen start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed",
      nativeSessionId: t.first.nativeSessionId, resultJson: { providerCrash: { failedStage: silentTo === "initialize" ? "initialize" : "thread_open" } } });
    const directory = join(t.root, "sessions", t.first.nativeSessionId!, "runner"), live = join(directory, "runner-state.json");
    const binding = { companyId, issueId, runId: failed.id }, journal = (await loadNativeRunnerCheckpoint(db, binding))!;
    const [attach, drain, suspend] = [1, 2, 3].map(seq => JSON.parse(journal.records.get(`command:${seq}`)!) as Json);
    // The server writes this marker when it launches a Runner in a computer.
    const marker = [randomUUID(), spawnSync("true").pid, new Date().toISOString(), failed.runnerInstanceId, ""].join("\n");
    await writeFile(join(directory, "runner-process.identity"), marker);
    // Named apart: the task has a `drain` of its own.
    return { ...t, say, failed, binding, journal, directory, live, marker, orders: { attach: attach!, drain: drain!, suspend: suspend! },
      state: JSON.parse(await readFile(live, "utf8")) as Json };
  }
  type Fallen = Awaited<ReturnType<typeof fallenStart>>;

  const falls: Record<string, { silentTo: "initialize" | "thread/resume"; shape?: (t: Fallen) => Promise<void> }> = {
    "Pi did not answer the first word": { silentTo: "initialize" },
    // The Runner stopped Pi, but could not prove within its two seconds that all of it was gone. It keeps that on record and refuses
    // the orders to end; the server asks three times, and then ends the Runner itself.
    "its Runner refused the orders to end": { silentTo: "thread/resume", shape: async (t: Fallen) => {
      const orders = [t.orders.drain, t.orders.suspend, t.orders.suspend, t.orders.suspend].map((order, index) => {
        const commandId = `${order.commandId}_${index}`, status = "failed";
        return { ...order, commandId, status, result: { commandId, controllerSeq: index + 2, commandType: order.type, status,
          result: { code: "command_execution_failed", message: "provider startup ownership remains unadmitted" } } };
      });
      await saveCommands(t.db, t.binding, [t.orders.attach, ...orders]);
      await writeFile(t.live, JSON.stringify({ ...t.state, lifecycle: "ready", lastControllerCommandSeq: 5, processedCommands: {
        [t.orders.attach.commandId]: t.state.processedCommands[t.orders.attach.commandId], ...Object.fromEntries(orders.map(order => [order.commandId, order.result])) } }));
      // The note of the launch goes back to where the Runner had taken it from when it did have the proof.
      const retired = [...t.journal.records.values()].map(value => JSON.parse(value) as Json)
        .map(event => event.envelope?.payload?.payload).find(payload => payload?.code === "provider_startup_retired");
      expect(retired?.startup).toMatchObject({ phase: "initialization_failed", failedStage: "thread_open", noReply: true });
      const provider = join(t.directory, "codex-provider-state.json");
      await writeFile(provider, JSON.stringify({ ...JSON.parse(await readFile(provider, "utf8")), startupAttempt: retired!.startup }));
    } },
    // The computer stopped before the Runner wrote down that the server had heard its last answer.
    "its last answer was not confirmed": { silentTo: "thread/resume", shape: (t: Fallen) =>
      writeFile(t.live, JSON.stringify({ ...t.state, pendingTerminalDelivery: unconfirmed(t.orders.suspend) })) },
    "its computer stopped before the orders to end came": { silentTo: "thread/resume", shape: async (t: Fallen) => {
      await saveCommands(t.db, t.binding, [t.orders.attach, { ...t.orders.drain, status: "pending", result: null }, { ...t.orders.suspend, status: "pending", result: null }]);
      await writeFile(t.live, JSON.stringify({ ...t.state, lifecycle: "ready", lastControllerCommandSeq: 1,
        processedCommands: { [t.orders.attach.commandId]: t.state.processedCommands[t.orders.attach.commandId] } }));
    } },
    "its Runner ended in order": { silentTo: "thread/resume" },
  };

  const server = async (t: Fallen) => {
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
  };
  const nexts: Record<string, (t: Fallen) => Promise<unknown>> = {
    "the server by itself": server,
    "her message": (t: Fallen) => t.say("Check the orange ledger"),
    "her Retry": async (t: Fallen) => {
      await t.db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: new Date() })
        .where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
      const pressed = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: t.failed.id, idempotencyKey: randomUUID() });
      await t.heartbeat.resumeTaskRetry(t.companyId, pressed.requestId!);
    },
  };

  realProcessIt.each(Object.keys(falls).flatMap(fall => Object.keys(nexts).map(next => [fall, next] as const)))(
    "goes on once in the saved conversation. The fall: %s. The next start: %s", async (fall, next) => {
    const { silentTo, shape } = falls[fall]!, t = await fallenStart(silentTo);
    await shape?.(t);
    await nexts[next]!(t);
    const runs = await t.drain();
    expect(runs.map(run => run.status), runs[2]?.error ?? "the next run").toEqual(["succeeded", "failed", "succeeded"]);
    expect(runs[2]).toMatchObject({ nativeSessionId: t.first.nativeSessionId, sessionIdAfter: t.first.sessionIdAfter });
    // A Pi that is silent from its first word is never asked to open anything.
    expect(await t.opens()).toEqual(["thread/start:-", ...(silentTo === "initialize" ? [] : [t.resume]), t.resume]);
    const turnsWith = async (file: string) => (await readFile(join(t.root, file), "utf8")).trim().split("\n").map(count => Number(count) > 0);
    expect(await turnsWith("deliveries"), "turns with her first message").toEqual([false, true]);
    expect(await turnsWith("edited"), "turns with her second one").toEqual([false, next === "her message"]);
  }, 180_000);

  realProcessIt("a state that may hold work, or whose Runner may still run, keeps its place", async () => {
    const t = await fallenStart("thread/resume"), cut = { pendingTerminalDelivery: unconfirmed(t.orders.suspend) };
    let checked = false;
    beforeMove = async ({ archiveKey, priorIdentity, current }) => {
      const good = await readFile(join(dirname(t.directory), "authority-epochs", `epoch-${archiveKey}`, "runner-state.json"), "utf8");
      /** The same decision on copies of both states. */
      const goes = async ({ state = {}, marker = t.marker, db = current.db, execute = onThisHost }:
        { state?: Json; marker?: string | null; db?: Task["db"]; execute?: Execute } = {}) => {
        const box = join(t.root, "copies", randomUUID()), live = join(box, "runner", "runner-state.json");
        const archived = join(box, "authority-epochs", `epoch-${archiveKey}`, "runner-state.json"), before = JSON.stringify({ ...t.state, ...cut, ...state });
        for (const [path, text] of [[live, before], [archived, good], [join(box, "runner", "runner-process.identity"), marker]] as const) {
          await mkdir(dirname(path), { recursive: true });
          if (text !== null) await writeFile(path, text);
        }
        const moved = await archiveRemoteRunnerAuthorityState({ archiveKey, priorIdentity, current: { ...current, db }, remoteSessionRoot: box,
          remoteStateDirectory: join(box, "runner"), runner: { execute } }).then(() => true, () => false);
        expect(await readFile(archived, "utf8"), "the good state").toBe(good);
        expect(existsSync(live)).toBe(!moved);
        if (!moved) expect(await readFile(live, "utf8")).toBe(before);
        return moved;
      };
      expect(await goes()).toBe(true);
      const attach = t.state.processedCommands[t.orders.attach.commandId];
      for (const state of [{ normalizedSessionId: randomUUID() }, { environmentLeaseId: randomUUID() }, { runnerInstanceId: randomUUID() }, { runId: randomUUID() },
        { lifecycle: "running" }, { warmTransition: {} }, { compactedThroughControllerSeq: 1 }, { lastControllerCommandSeq: 2 },
        { pendingTerminalDelivery: { ...cut.pendingTerminalDelivery, commandId: randomUUID() } }, { pendingProviderCleanup: { commandId: t.orders.attach.commandId } },
        ...["turn.started", "item.started", "semantic_tool.input", "session.resumed", "harness.ready"].map(eventType => ({ outbox: [{ eventType }] })),
        { processedCommands: { ...t.state.processedCommands, [t.orders.attach.commandId]: { ...attach, status: "completed" } } },
        { lastControllerCommandSeq: 4, processedCommands: { ...t.state.processedCommands, turn: { ...attach, commandId: "turn", controllerSeq: 4, commandType: "turn.start" } } }]) {
        expect(await goes({ state }), JSON.stringify(state).slice(0, 200)).toBe(false);
      }
      const undo = new Error("undo");
      const undone = (body: (db: Task["db"]) => Promise<void>) => expect(current.db.transaction(async tx => {
        await body(tx as unknown as Task["db"]);
        throw undo;
      })).rejects.toBe(undo);
      await undone(async db => {
        await appendHeartbeatRunEvent(db, { companyId: t.companyId, agentId: t.agentId, runId: t.failed.id, eventType: "turn.accepted", stream: "system", level: "info" });
        expect(await goes({ db }), "a turn on record").toBe(false);
      });
      await undone(async db => {
        await saveCommands(db, t.binding, [t.orders.attach, t.orders.drain, t.orders.suspend, { ...t.orders.drain, commandId: "turn", type: "turn.start", status: "pending", result: null }]);
        expect(await goes({ db }), "a turn sent").toBe(false);
      });
      // Who still runs, or gives no answer, is asked for ten seconds.
      const silent: Execute = async input => input.args?.[2] === "paperclip-runner-session-inspect" ? { ...await onThisHost(input), exitCode: null } : onThisHost(input);
      expect(await Promise.all([goes({ marker: null }), goes({ execute: silent })]), "no marker, no answer").toEqual([false, false]);
      const alive = spawn(process.execPath, ["-e", "process.stdin.resume()", "--", "--runner-id", t.failed.runnerInstanceId!], { stdio: ["pipe", "ignore", "ignore"] });
      const ended = once(alive, "exit");
      try {
        await once(alive, "spawn");
        expect(await goes(), "a Runner that still runs").toBe(false);
      } finally {
        alive.stdin!.end();
        await ended;
      }
      expect(await goes(), "the same once it has ended").toBe(true);
      checked = true;
    };
    await server(t);
    const runs = await t.drain();
    expect(checked, runs[2]?.error ?? "the next run").toBe(true);
    expect(runs.map(run => run.status), runs[2]?.error ?? "the next run").toEqual(["succeeded", "failed", "succeeded"]);
  }, 300_000);
});

describeEmbeddedPostgres("the start after a fallen one, on another server", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  const WORDS = "Check April too.";
  async function fallOnFirstServer() {
    t.provider.reopenRecordedFolder = true;
    const other = await t.otherServer(), [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    // Observe the first rotation, before the failed attach writes its own state.
    let live = "", archived = "";
    t.provider.beforeArchive = async (source, destination) => { live = source; archived = destination; };
    await t.holdNextResume();
    await t.say(WORDS, { refreshTools: true });
    const fallen = (await t.drain()).at(-1)!;
    expect(fallen, fallen.error ?? "the fallen start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    const identity = async (runId: string) => {
      const journal = await loadNativeRunnerCheckpoint(t.db, { companyId: t.companyId, issueId: t.issueId, runId });
      return inspectDurablePrpCheckpointHeader(journal!.records.get("header")!)!;
    };
    const current = await t.db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups)
      .where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")));
    expect(current).toEqual([{ runId: first!.id }]);
    const writer = await identity(first!.id), failed = await identity(fallen.id);
    const good = await readFile(archived, "utf8"), state = JSON.parse(await readFile(live, "utf8")) as Json;
    expect(JSON.parse(good)).toMatchObject({ ...writer, runId: first!.id, lifecycle: "suspended" });
    expect(state).toMatchObject({ ...failed, runId: fallen.id, lifecycle: "suspended" });
    const fields = ["runnerInstanceId", "environmentLeaseId", "runId", "normalizedSessionId", "turnId", "itemId"] as const;
    expect(fields.filter(key => failed[key] !== writer[key])).toEqual(["runId", "turnId", "itemId"]);
    expect(await t.heard(WORDS)).toBe(0);
    return { first: first!, fallen, other, live, archived, good, state };
  }

  async function continueOnOtherServer(other: Awaited<ReturnType<typeof t.otherServer>>, after: string) {
    await expect.poll(async () => {
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
      await deliverReconciledExecutions(t.db, other.wakeup as never);
      const last = (await t.runs()).at(-1)!;
      return last.id !== after && !["queued", "running"].includes(last.status);
    }, { timeout: 180_000, interval: 1_000 }).toBe(true);
    return (await t.runs()).at(-1)!;
  }

  boxIt.each(["was confirmed", "was not confirmed"])("the other server opens the save. The fallen Runner's last answer %s", async how => {
    const { first, fallen, other, live, archived, good } = await fallOnFirstServer();
    let shaped = 0;
    t.provider.beforeArchive = async (source, destination) => {
      if (source !== live || destination !== archived) return;
      const state = JSON.parse(await readFile(source, "utf8")) as Json;
      const suspend = Object.values<Json>(state.processedCommands).find(command => command.commandType === "runner.suspend");
      if (!suspend || state.runId !== fallen.id) return;
      if (how === "was not confirmed") await writeFile(live, JSON.stringify({ ...state, pendingTerminalDelivery: unconfirmed(suspend) }));
      shaped++;
    };
    const last = await continueOnOtherServer(other, fallen.id);
    expect(last.status, last.error ?? "other server").toBe("succeeded");
    expect(shaped, "it met the fallen Runner's state").toBe(1);
    expect(await readFile(archived, "utf8")).toBe(good);
    const [opened] = await t.opens();
    expect(last).toMatchObject({ retryOfRunId: fallen.id, nativeSessionId: first.nativeSessionId });
    expect(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }, { event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => [turn.thread, turn.before]), "turns the model already knew")
      .toEqual([[opened!.thread, 0], [opened!.thread, 1]]);
    expect(await t.heard(WORDS)).toBe(1);
    expect(t.boxes.size).toBe(1);
  }, 400_000);

  boxIt.each(["during archive", "after resume"])("Reset %s sends the waiting message to a new conversation once", async phase => {
    await t.writeMonthOnNextTurn();
    const { first, fallen, other } = await fallOnFirstServer();
    const board = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true };
      next();
    }).use("/api", agentRoutes(t.db)).use(errorHandler);
    let opening = "";
    const reset = async () => {
      const run = (await t.runs()).at(-1)!;
      expect(run).toMatchObject({ status: "running", nativeSessionId: first.nativeSessionId });
      expect(run.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
      expect(await t.heard(WORDS)).toBe(0);
      const result = await request(board).post(`/api/agents/${t.agentId}/runtime-state/reset-session`)
        .send({ taskKey: phase === "during archive" ? null : t.issueId }).expect(200);
      expect(result.body.clearedTaskSessions).toBe(1);
      opening = run.id;
    };
    if (phase === "during archive") t.provider.beforeArchive = async () => {
      delete t.provider.beforeArchive;
      await reset();
    };
    else await t.pauseResume();
    const continued = continueOnOtherServer(other, fallen.id);
    if (phase === "after resume") {
      try {
        await expect.poll(t.resumed, { timeout: 60_000 }).toBe(true);
        await reset();
      } finally { await t.releaseResume(); }
    }
    await continued;
    expect(opening).toBeTruthy();
    expect(await t.heard(WORDS)).toBe(0);
    const next = await freshAfterReset(t, opening);
    const folder = next.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    expect(await readFile(join(t.boxes.get(folder.providerLeaseId)!.outside(folder.remoteCwd), "month.txt"), "utf8")).toBe("March");
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 0]);
    expect(turns[1]!.thread).not.toBe(turns[0]!.thread);
    expect(await t.heard(WORDS)).toBe(1);
    // The contract can repeat its criterion, not a second request.
    expect(turns[1]!.text!.split(/\\*"criteria\\*":/)[0]!.split(WORDS)).toHaveLength(2);
    expect((await t.holds()).filter(h => h.status === "active")).toEqual([]);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
  }, 400_000);

  boxIt("refuses a foreign item even on the fallen run, then hears her once in a new conversation", async () => {
    const { first, fallen, other, live, archived, good, state } = await fallOnFirstServer();
    const foreign = JSON.stringify({ ...state, itemId: randomUUID() });
    await writeFile(live, foreign);
    let triedToMove = false;
    t.provider.beforeArchive = async () => { triedToMove = true; };
    const refused = await continueOnOtherServer(other, fallen.id);
    expect(refused).toMatchObject({ status: "failed", errorCode: "native_continuation_requires_reconciliation",
      error: "Plugin Runner checkpoint identity mismatch" });
    expect(triedToMove).toBe(false);
    expect(await readFile(live, "utf8")).toBe(foreign);
    expect(await readFile(archived, "utf8")).toBe(good);
    expect(await t.heard(WORDS)).toBe(0);
    const next = await continueOnOtherServer(other, refused.id);
    expect(next.status, next.error ?? "fresh continuation").toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 0]);
    expect(turns[1]!.thread).not.toBe(turns[0]!.thread);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);
});
