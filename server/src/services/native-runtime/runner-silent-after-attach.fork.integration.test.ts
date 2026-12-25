// Fork: the Runner opens the saved conversation and then says nothing more, before any turn. The server gives the start up,
// and the next try of the same run finds no state of it that was saved. The conversation is still where the last good turn
// left it, and the next start goes on with it, whoever begins it. Real queue, PostgreSQL, executor, Runner and archive
// scripts; the provider and the model are stand-ins. The server's minute of waiting is cut short, nothing else.
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRuns, issueComments, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { fellOpeningConversation } from "./fallen-start.fork.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { preTurnFailure } from "./pre-turn-session.js";

/** Called once, when the attach was answered and the server begins to wait for the provider's identity. */
const wait = vi.hoisted(() => ({ begins: undefined as undefined | (() => Promise<void>) }));
vi.mock("./native-run-trace.js", async original => {
  const real = await original<typeof import("./native-run-trace.js")>();
  return { ...real, createNativeRunTrace: (...input: Parameters<typeof real.createNativeRunTrace>) => {
    const trace = real.createNativeRunTrace(...input), measure = trace.measure.bind(trace);
    return Object.assign(trace, { measure: async (...call: Parameters<typeof measure>) => {
      const { begins } = wait;
      if (call[0] !== "runner.resume.provider_identity" || !begins) return measure(...call);
      wait.begins = undefined;
      await begins();
      throw new Error("runnerd did not report its provider identity");
    } });
  } };
});

const WORDS = "Check April too.";

describeEmbeddedPostgres("a Runner that falls silent after it opened the conversation", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  afterEach(async () => { wait.begins = undefined; await t?.close(); });

  /** The server's own periodic work. */
  async function pass() {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }

  /** One finished turn in a box that then slept, and a start whose Runner stands still from its attach on, until the server ends it. */
  async function silentStart() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" }))
      .toMatchObject({ closed: 1, failed: 0 });
    for (const box of t.boxes.values()) box.halt();
    let live = "", stoodStill = false;
    t.provider.beforeArchive = async path => { live = path; };
    wait.begins = async () => {
      const [, pid] = (await readFile(join(dirname(live), "runner-process.identity"), "utf8")).split("\n");
      process.kill(Number(pid), "SIGSTOP");
      stoodStill = true;
    };
    await t.say(WORDS);
    await t.drain();
    expect(stoodStill, "the Runner opened the conversation and then stood still").toBe(true);
    const start = async () => {
      const [, run] = await t.runs();
      const [end] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run!.id));
      return { run: run!, end: end! };
    };
    expect((await start()).end).toMatchObject({ phase: "retryable_failure", attempt: 1,
      failureDetail: { message: expect.stringContaining("runnerd did not report its provider identity"), providerEventsExist: false } });
    return { first: first!, start };
  }

  /** The next try of the same run is refused: nothing of this start was saved. */
  async function secondTry({ start }: Awaited<ReturnType<typeof silentStart>>) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    const { run, end } = await start();
    expect(run).toMatchObject({ status: "failed", errorCode: "native_continuation_requires_reconciliation",
      error: "runner_state_identity_mismatch: authority_indeterminate" });
    expect(end).toMatchObject({ phase: "terminal_failure", attempt: 2, runnerRetirement: { stopEvidence: { kind: "process_exit" } } });
    return run;
  }

  /** The files of the fallen start are saved, and its sandbox is stopped again. */
  const filesTakenIn = (runId: string) => expect.poll(async () => {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
    const [hold] = (await t.holds()).filter(hold => hold.evidence.runId === runId && hold.evidence.systemRecovery !== undefined);
    return (hold?.evidence.systemRecovery as { state?: string } | undefined)?.state;
  }, { timeout: 90_000, interval: 250 }).toBe("complete");

  boxIt.each(["the server's next start", "Retry", "a message", "a message that another server takes"])("costs no conversation: %s goes on with it", async next => {
    const silent = await silentStart(), { first } = silent, fallen = await secondTry(silent);
    if (next === "Retry") {
      // The server first takes in this start's files. While it does, its sandbox is open again, and nothing is proved.
      await filesTakenIn(fallen.id);
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
        actorSource: "local_implicit", observedRunId: fallen.id, idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    } else if (next !== "the server's next start") await t.say("Check May as well.", {}, next === "a message" ? undefined : (await t.otherServer()).wakeup);
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 120_000 }).toBe(1);
    const last = (await t.runs()).at(-1)!, [opened] = await t.opens();
    expect(last, last.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect((await t.opens()).filter(open => open.event === "start"), "no new conversation").toEqual([opened]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(line => line.body.startsWith("New session"))).toEqual([]);
  }, 400_000);

  boxIt("proves nothing while its Runner's exit is not on record, or when the provider said a word", async () => {
    const fallen = await secondTry(await silentStart());
    const input = { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, runId: fallen.id, normalizedSessionId: fallen.nativeSessionId! };
    const asked = async () => [await fellOpeningConversation(t.db, input), await preTurnFailure(t.db, input) !== null];
    const [end] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fallen.id));
    const set = (values: Partial<typeof nativeRunFinalizations.$inferInsert>) => t.db.update(nativeRunFinalizations).set(values).where(eq(nativeRunFinalizations.runId, fallen.id));
    expect(await asked()).toEqual([true, true]);
    const { stopEvidence, ...unproven } = end!.runnerRetirement as Record<string, unknown>;
    expect(stopEvidence).toBeDefined();
    await set({ runnerRetirement: unproven });
    expect(await asked(), "no exit on record").toEqual([false, false]);
    await set({ runnerRetirement: end!.runnerRetirement, failureDetail: { ...end!.failureDetail as Record<string, unknown>, providerEventsExist: true } });
    expect(await asked(), "the provider said a word").toEqual([false, false]);
    await set({ failureDetail: end!.failureDetail });
    expect(await asked()).toEqual([true, true]);
  }, 400_000);

  boxIt("reads from the fallen start's journal whether a turn can have begun", async () => {
    const fallen = await secondTry(await silentStart()), binding = { companyId: t.companyId, issueId: t.issueId, runId: fallen.id };
    const input = { ...binding, agentId: t.agentId, normalizedSessionId: fallen.nativeSessionId! };
    const journal = (await loadNativeRunnerCheckpoint(t.db, binding))!;
    type Part = Record<string, any>;
    /** The journal as this start left it, with one thing changed. What `change` leaves out of it is gone. */
    const proves = async (change: (parts: Record<string, Part | undefined>) => void) => {
      const parts: Record<string, Part | undefined> = Object.fromEntries([...journal.records].map(([name, text]) => [name, JSON.parse(text) as Part]));
      change(parts);
      const names = Object.keys(parts).filter(name => parts[name]), count = (kind: string) => names.filter(name => name.startsWith(kind)).length;
      Object.assign(parts.cursor!, { commandCount: count("command:"), eventCount: count("event:") });
      await t.db.transaction(async tx => {
        await tx.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, fallen.id));
        await insertMigratedNativeRunnerCheckpoint(tx, binding, { ...journal, records: new Map(names.map(name => [name, JSON.stringify(parts[name])])) });
      });
      const answers = [await fellOpeningConversation(t.db, input), await preTurnFailure(t.db, input) !== null];
      expect(answers[0]).toBe(answers[1]);
      return answers[0];
    };
    const kinds = [...journal.records.keys()].filter(name => name.startsWith("event:")).sort().map(name => (JSON.parse(journal.records.get(name)!) as Part).eventType);
    expect(kinds, "what a Runner says when it opens a session").toEqual(expect.arrayContaining(["session.resumed", "run.attached"]));
    const said = (parts: Record<string, Part | undefined>, kind: string) => {
      const last = parts[`event:${kinds.length}`]!;
      last.eventType = last.envelope.payload.eventType = kind;
    };
    const attach = (parts: Record<string, Part | undefined>) => parts["command:1"]!;

    for (const [what, change] of Object.entries<Parameters<typeof proves>[0]>({
      "the orders to end, which nobody answered": () => {},
      "only the attach, and no event arrived": parts => {
        for (const name of Object.keys(parts)) if (/^event:|^command:[23]$/.test(name)) parts[name] = undefined;
        Object.assign(parts.cursor!, { ackedSourceSeq: 0, deliveredThrough: 1, deliveryExceptions: {} });
      },
    })) expect.soft(await proves(change), what).toBe(true);
    for (const [what, change] of Object.entries<Parameters<typeof proves>[0]>({
      "no order at all": parts => { for (const seq of [1, 2, 3]) parts[`command:${seq}`] = undefined; },
      "an attach without an answer": parts => { Object.assign(attach(parts), { status: "pending", result: null }); },
      "an attach that failed": parts => { attach(parts).status = "failed"; },
      "a turn that was under way at the attach": parts => { attach(parts).result.result.activeProviderTurnId = "turn"; },
      "an answer that says nothing of a turn": parts => { delete attach(parts).result.result.activeProviderTurnId; },
      "an order for a turn, not yet answered": parts => { parts["command:2"]!.type = "turn.start"; },
      "another order that is work": parts => { parts["command:2"]!.type = "session.goal.set"; },
      "a word of a turn": parts => said(parts, "turn.started"),
      "a finished item": parts => said(parts, "item.completed"),
      "an event that is missing": parts => { parts[`event:${kinds.length}`] = undefined; },
      "orders that were cut away": parts => { parts.header!.state.compactedThroughControllerSeq = 3; },
      "a session taken over from a living Runner": parts => { parts.header!.state.stagedRunAttachment = {}; },
    })) expect.soft(await proves(change), what).toBe(false);
    expect(await proves(() => {})).toBe(true);
  }, 400_000);
});
