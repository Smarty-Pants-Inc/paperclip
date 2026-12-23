// Fork: a start that fell while Pi opened the saved conversation, and had no turn, gives way to the next start of the
// same conversation, whoever begins it. Real queue, PostgreSQL, executor, Runner and archive scripts. The provider is a
// stand-in at its plug-in's RPC edge, and the model does not answer the resume.
import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { inspectDurablePrpCheckpointHeader, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { requestTaskRetry } from "../task-retry.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { resolveRunnerAuthorityCollision } from "./runner-authority-collision.fork.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Decide = Parameters<typeof resolveRunnerAuthorityCollision>[0];
type Command = Parameters<Decide["runner"]["execute"]>[0];

describeEmbeddedPostgres("a start that fell before its turn", () => {
  let t: Task;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  /** One finished turn. Its session then closes as idle and its box stops, as before a message on the next morning. */
  async function sleepingConversation() {
    const first = await savedConversation();
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" }))
      .toMatchObject({ closed: 1, failed: 0 });
    for (const box of t.boxes.values()) box.halt();
    return first;
  }

  async function savedConversation() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    return first!;
  }

  /** The server's own periodic work, some minutes later. */
  async function pass(minutes = 1) {
    const later = new Date(Date.now() + minutes * 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }

  /** The model never answers this start's resume. Cut off: once the Runner has said so, no order of the server reaches
   * it any more, and its box stops with the Runner still up. */
  async function fall(begin: () => Promise<unknown>, cutOff: boolean, live: () => string | undefined) {
    await t.holdNextResume();
    // The Runner writes its answer down before it sends it.
    if (cutOff) t.provider.cutOff = () => {
      const path = live();
      const state = path && existsSync(path) ? JSON.parse(readFileSync(path, "utf8")) : {};
      return Object.values<{ commandType: string; status: string }>(state.processedCommands ?? {})
        .some(command => command.commandType === "run.attach" && command.status === "failed");
    };
    await begin();
    const fallen = (await t.drain()).at(-1)!;
    delete t.provider.cutOff;
    expect(fallen, fallen.error ?? "fallen start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    const journal = await loadNativeRunnerCheckpoint(t.db, { companyId: t.companyId, issueId: t.issueId, runId: fallen.id });
    const rest = cutOff ? "pending" : "completed";
    expect([...journal!.records].filter(([part]) => part.startsWith("command:")).map(([, value]) => JSON.parse(value)))
      .toMatchObject([{ type: "run.attach", status: "failed" }, { type: "runner.drain", status: rest }, { type: "runner.suspend", status: rest }]);
    return fallen;
  }

  /** The server's own repeat falls too, and its files are saved. From here the person has to act. */
  async function secondFall(cutOff: boolean, live: () => string | undefined) {
    const second = await fall(async () => { await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3); }, cutOff, live);
    await expect.poll(async () => { await pass(); return (await t.holds()).map(h => h.evidence.systemRecovery as { state: string } | undefined)
      .filter(save => save && save.state !== "complete").length; }, { timeout: 60_000 }).toBe(0);
    expect((await t.runs()).at(-1)!.id).toBe(second.id);
  }

  async function pressRetry() {
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    expect(retry.accepted).toBe(true);
    await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    return (await t.drain()).at(-1)!;
  }

  /** The last start answered in the first turn's conversation and box, once. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof savedConversation>>, resumes: number) {
    const last = (await t.runs()).at(-1)!, [opened] = await t.opens();
    expect(last, last.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(await t.opens()).toEqual([opened, ...Array.from({ length: resumes }, () => ({ event: "resume", thread: opened!.thread }))]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }

  boxIt.each([["Retry", false], ["Retry", true], ["the server's own repeat", true]] as const)(
    "%s goes on with the saved conversation, the fallen Runner cut off: %s", async (next, cutOff) => {
    const first = await sleepingConversation();
    let live: string | undefined, archive: string | undefined;
    t.provider.beforeArchive = async (path, archived) => { live = path; archive = archived; };
    await fall(() => t.say(WORDS), cutOff && next !== "Retry", () => live);
    const saved = await readFile(archive!);
    if (next === "Retry") {
      await secondFall(cutOff, () => live);
      await pressRetry();
    } else await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    const starts = next === "Retry" ? 3 : 2;
    expect(await t.runs()).toHaveLength(starts + 1);
    await expectSameConversation(first, starts);
    expect(t.boxes.size).toBe(1);
    expect(await readFile(archive!)).toEqual(saved);
  }, 400_000);

  /** Retry is pressed after two falls while the fallen Runner's process record is still out of sight, so it is refused. */
  async function refusedRetry(first: Awaited<ReturnType<typeof savedConversation>>) {
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS), false, () => live);
    await secondFall(true, () => live);
    const marker = join(dirname(live!), "runner-process.identity");
    await rename(marker, `${marker}.unseen`);
    expect(await pressRetry()).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
      error: expect.stringContaining("runner_remote_authority_archive_failed") });
    await rename(`${marker}.unseen`, marker);
  }

  boxIt("the server's next start goes on from the last good turn after a refused Retry", async () => {
    const first = await sleepingConversation();
    await refusedRetry(first);
    await expect.poll(async () => (await pass(20)).length, { timeout: 60_000 }).toBe(5);
    await expectSameConversation(first, 3);
    expect(t.boxes.size).toBe(1);
  }, 400_000);

  boxIt("anything less than a Runner proved gone without a turn keeps its place", async () => {
    const first = await sleepingConversation();
    let live: string | undefined, checked = 0;
    t.provider.beforeArchive = async path => { live = path; };
    const fallen = await fall(() => t.say(WORDS), true, () => live);
    // Decide on copies beside the box, with the rows of the start that really meets the two files.
    t.provider.beforeArchive = async (path, archivedPath, root) => {
      const state = await readFile(path, "utf8"), old = await readFile(archivedPath, "utf8");
      const marker = await readFile(join(dirname(path), "runner-process.identity"), "utf8");
      const next = (await t.runs()).at(-1)!, execution = parseNativeExecutionInput(next.runnerProfileJson!.nativeExecutionInput);
      const priorIdentity = inspectDurablePrpCheckpointHeader(await loadNativeRunnerCheckpointHeader(t.db,
        { companyId: t.companyId, issueId: t.issueId, runId: first.id }) ?? "")!;
      const archiveKey = basename(dirname(archivedPath)).slice("epoch-".length);
      const host = async ({ command, args, timeoutMs }: Command) => {
        const p = spawnSync(command, args ?? [], { encoding: "utf8", timeout: timeoutMs });
        if (p.error) throw p.error;
        return { exitCode: p.status, signal: p.signal, timedOut: false, stdout: p.stdout, stderr: p.stderr, pid: p.pid, startedAt: null };
      };
      type Shape = { state?: Record<string, unknown>; marker?: string | null; db?: Task["db"];
        starts?: Record<string, string>[]; execute?: (command: Command) => ReturnType<typeof host> };
      const decide = async ({ state: changed, marker: mark = marker, db = t.db, starts = [{}], execute = host }: Shape) => {
        const session = join(root, randomUUID(), "sessions", "one"), sourcePath = join(session, "runner", "runner-state.json");
        const archivedStatePath = join(session, "authority-epochs", `epoch-${archiveKey}`, "runner-state.json");
        const before = JSON.stringify({ ...JSON.parse(state), ...changed });
        await mkdir(dirname(sourcePath), { recursive: true });
        await mkdir(dirname(archivedStatePath), { recursive: true });
        await writeFile(sourcePath, before);
        await writeFile(archivedStatePath, old);
        if (mark !== null) await writeFile(join(dirname(sourcePath), "runner-process.identity"), mark);
        const answers = await Promise.all(starts.map(binding => resolveRunnerAuthorityCollision({ sourcePath, archivedStatePath,
          archiveKey, priorIdentity, runner: { execute }, current: { db, execution: { ...execution, binding: { ...execution.binding, ...binding } } },
        }).catch(() => null)));
        const won = answers.filter(answer => answer !== null);
        expect(await readFile(archivedStatePath, "utf8"), "the old state").toBe(old);
        expect(existsSync(sourcePath)).toBe(won.length === 0);
        if (!won.length) expect(await readFile(sourcePath, "utf8")).toBe(before);
        checked++;
        return won.length;
      };
      const parsed = JSON.parse(state), [nonce, , startedAt, runnerId] = marker.trim().split("\n");
      expect(parsed).toMatchObject({ runId: fallen.id, lifecycle: "ready", lastControllerCommandSeq: 1 });
      const rollback = new Error("undo");
      const undone = (body: (db: typeof t.db) => Promise<void>) => expect(t.db.transaction(async tx => {
        await body(tx as unknown as typeof t.db);
        throw rollback;
      })).rejects.toBe(rollback);
      await undone(async db => {
        const other = { ...next, id: randomUUID(), wakeupRequestId: null };
        await db.insert(heartbeatRuns).values(other);
        expect(await decide({ db, starts: [{ runId: other.id }] }), "the other start alone").toBe(1);
        expect(await decide({ db, starts: [{}, { runId: other.id }] }), "two starts at once").toBe(1);
      });
      // The sandbox runs each command a second time and hands back the second answer.
      expect(await decide({ execute: async command => { await host(command); return host(command); } }), "run twice").toBe(1);
      // A Runner that ended in order, but was gone before the server confirmed its last order.
      const journal = await loadNativeRunnerCheckpoint(t.db, { companyId: t.companyId, issueId: t.issueId, runId: fallen.id });
      const [attach, ...orders] = [1, 2, 3].map(seq => JSON.parse(journal!.records.get(`command:${seq}`)!) as { commandId: string; type: string });
      const receipts = orders.map(({ commandId, type }, index) => ({ ...parsed.processedCommands[attach!.commandId], commandId, commandType: type,
        controllerSeq: index + 2, status: "completed", result: null }));
      const unconfirmed = { lifecycle: "suspended", lastControllerCommandSeq: 3, nextSourceSeq: 5, ackedSourceSeq: 4, outbox: [],
        processedCommands: { ...parsed.processedCommands, ...Object.fromEntries(receipts.map(receipt => [receipt.commandId, receipt])) },
        pendingTerminalDelivery: { commandId: orders[1]!.commandId, controllerSeq: 3, commandType: "runner.suspend", lifecycle: "suspended" } };
      expect(await decide({ state: unconfirmed }), "last order not confirmed").toBe(1);
      // Out of sight for its first questions, then there. Never answered at all is not an end.
      let asked = 0;
      const late = (command: Command) => host(command.args?.[2] === "paperclip-runner-port-holders" && asked++ < 2
        ? { ...command, args: ["-c", "exit 127"] } : command);
      const silent = async (command: Command) => {
        const answer = await host(command);
        return command.args?.[2] === "paperclip-runner-port-holder-check" ? { ...answer, exitCode: null } : answer;
      };
      expect(await Promise.all([decide({ execute: late }), decide({ execute: silent }), decide({ marker: null })]), "late, silent, no marker").toEqual([1, 0, 0]);
      expect(asked).toBeGreaterThan(2);
      const alive = spawn(process.execPath, ["-e", "process.stdin.resume()", "--", "--runner-id", runnerId!]);
      const ended = once(alive, "exit");
      try {
        await once(alive, "spawn");
        const aliveMarker = [nonce, alive.pid, startedAt, runnerId, ""].join("\n");
        // The last one: a launch that ran twice. The marker names the Runner that ended, its twin still runs.
        // And its marker can be out of sight while the box is asked who still runs.
        const hidden = async (command: Command) => {
          if (command.args?.[2] !== "paperclip-runner-session-inspect") return host(command);
          const file = join(command.args[4]!, "runner-process.identity");
          await rename(file, `${file}.unseen`);
          try { return await host(command); } finally { await rename(`${file}.unseen`, file); }
        };
        expect(await Promise.all([decide({ marker: aliveMarker }), decide({ marker: aliveMarker, state: unconfirmed }), decide({}), decide({ execute: hidden })]),
          "alive, alive with its last order not confirmed, a twin alive, a twin alive and no marker").toEqual([0, 0, 0, 0]);
      } finally {
        alive.stdin.end();
        await ended;
      }
      const suspend = { commandId: randomUUID(), controllerSeq: 3, commandType: "runner.suspend", lifecycle: "suspended" };
      for (const changed of [{ normalizedSessionId: randomUUID() }, { environmentLeaseId: randomUUID() }, { runId: randomUUID() },
        { lifecycle: "running" }, { lastControllerCommandSeq: 2 }, { pendingTerminalDelivery: suspend }, { warmTransition: {} },
        { outbox: [...parsed.outbox, { eventType: "session.resumed" }] }]) {
        expect(await decide({ state: changed }), JSON.stringify(changed)).toBe(0);
      }
      const others: Record<string, string>[] = [{ issueId: randomUUID() }, { agentId: randomUUID() }, { companyId: randomUUID() }, { runId: first.id }];
      for (const start of others) {
        expect(await decide({ starts: [start] }), JSON.stringify(Object.keys(start))).toBe(0);
      }
      // A provider event of the fallen start, saved late, still counts.
      await undone(async db => {
        await appendHeartbeatRunEvent(db, { companyId: t.companyId, agentId: t.agentId, runId: fallen.id, eventType: "turn.accepted", stream: "system", level: "info" });
        expect(await decide({ db }), "a turn").toBe(0);
      });
    };
    await expect.poll(async () => (await pass()).length, { timeout: 120_000 }).toBe(3);
    expect(checked).toBe(24);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
  }, 400_000);
});
