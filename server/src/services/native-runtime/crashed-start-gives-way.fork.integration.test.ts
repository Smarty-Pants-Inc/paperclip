// Fork: a start that fell while Pi opened the saved conversation, and had no turn, gives way to the next start of the
// same conversation, whoever begins it. Real queue, PostgreSQL, executor, Runner and archive scripts. The provider is a
// stand-in at its plug-in's RPC edge, and the model does not answer the resume.
import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { mkdir, readdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { inspectDurablePrpCheckpointHeader, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { requestTaskRetry } from "../task-retry.js";
import { settleAnsweredFailureNotice } from "./answered-failure-notice.fork.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { liveWarmConversationOwner } from "./native-restart-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { resolveRunnerAuthorityCollision } from "./runner-authority-collision.fork.js";
import { UNSAVED_LAST_TURN_REASON } from "./unsaved-last-turn.fork.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Decide = Parameters<typeof resolveRunnerAuthorityCollision>[0];
type Command = Parameters<Decide["runner"]["execute"]>[0];

describeEmbeddedPostgres("a start that fell before its turn", () => {
  let t: Task;
  const fixture = nativeRestartFixture();
  const storage = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // Servers that overlap hear each other, as in a deployment: each says when it no longer holds a conversation.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  let stopSignals: undefined | (() => Promise<void>);
  afterEach(async () => { await stopSignals?.(); stopSignals = undefined; await t?.close(); });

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
    await saved(first!);
    return first!;
  }

  /** This run's copy is the conversation's save. */
  const saved = (run: { id: string }) => expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, run.id)))
    .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);

  /** The server's own periodic work, some minutes later. */
  async function pass(minutes = 1, wakeup: Task["heartbeat"]["wakeup"] | undefined = t.heartbeat.wakeup) {
    const later = new Date(Date.now() + minutes * 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, wakeup);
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

  /** Work that no message asked for. When the server's own repeat falls too, nothing comes back to be answered, and the person has to act. */
  const work = async () => {
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: t.owner,
      payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
  };

  /** The server's own repeat falls too, and its files are saved. */
  async function secondFall(cutOff: boolean, live: () => string | undefined) {
    // A Runner that starts anew has 60 seconds to open the saved conversation. This start uses them up, and then it falls.
    const second = await fall(async () => { await expect.poll(async () => (await pass()).length, { timeout: 120_000 }).toBe(3); }, cutOff, live);
    await filesSaved();
    expect((await t.runs()).at(-1)!.id).toBe(second.id);
  }

  /** The sandboxes that the starts got, one after the other. */
  const sandboxes = async () => new Set((await t.runs()).map(run => (run.runnerProfileJson?.remoteWorkspace as { providerLeaseId?: string } | undefined)?.providerLeaseId));

  const filesSaved = () => expect.poll(async () => { await pass(); return (await t.holds()).map(h => h.evidence.systemRecovery as { state: string } | undefined)
    .filter(save => save && save.state !== "complete").length; }, { timeout: 60_000 }).toBe(0);

  async function pressRetry() {
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    expect(retry.accepted).toBe(true);
    await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    return (await t.drain()).at(-1)!;
  }

  async function pressStop(runId?: string) {
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db), errorHandler);
    expect((await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({})).status).toBe(200);
  }

  /** The last start answered in the first turn's conversation and box, once. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof savedConversation>>, resumes: number, words = 1) {
    const last = (await t.runs()).at(-1)!, [opened] = await t.opens();
    expect(last, last.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(await t.opens()).toEqual([opened, ...Array.from({ length: resumes }, () => ({ event: "resume", thread: opened!.thread }))]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(words);
    // Nothing is left to ask: the card of the failed start went with the answer.
    expect(await issueRecoveryActionService(t.db).getActiveForIssue(t.companyId, t.issueId)).toBeNull();
  }

  /** The answer took the failed start's card with it. Put back once more, that card closes again; any other one stays. */
  async function onlyItsOwnCard(firstId: string) {
    const last = (await t.runs()).at(-1)!;
    const failed = (await t.runs()).at(-2)!, scope = { companyId: t.companyId, issueId: t.issueId, runId: last.id };
    const [card] = await t.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId),
      eq(issueRecoveryActions.cause, "native_provider_process_crashed"), sql`${issueRecoveryActions.evidence}->>'runId' = ${failed.id}`));
    const after = async (evidence: Record<string, unknown>, person: string = t.owner, turn = "completed") => {
      let status: string | undefined;
      const undo = new Error("undo");
      await expect(t.db.transaction(async tx => {
        const db = tx as unknown as typeof t.db;
        await tx.update(issueRecoveryActions).set({ status: "active", outcome: null, resolvedAt: null, evidence: { ...card!.evidence, ...evidence } }).where(eq(issueRecoveryActions.id, card!.id));
        if (person !== t.owner) await tx.update(heartbeatRuns).set({ responsibleUserId: person }).where(eq(heartbeatRuns.id, last.id));
        if (turn !== "completed") await tx.update(nativeRunResults).set({ resultJson: sql`jsonb_set(${nativeRunResults.resultJson} - 'acceptedOutcome', '{terminal}',
          ${nativeRunResults.resultJson}->'terminal' || '{"runTerminalState":"failed","turnTerminalState":"failed"}'::jsonb)` }).where(eq(nativeRunResults.runId, last.id));
        await settleAnsweredFailureNotice(db, scope);
        [{ status }] = await tx.select({ status: issueRecoveryActions.status }).from(issueRecoveryActions).where(eq(issueRecoveryActions.id, card!.id)) as [{ status: string }];
        throw undo;
      })).rejects.toBe(undo);
      return status;
    };
    expect([await after({}), await after({ runId: firstId }), await after({ systemRecovery: { ...card!.evidence.systemRecovery as object, state: "running" } }), await after({}, "somebody else"),
      await after({}, t.owner, "failed")]).toEqual(["resolved", "active", "active", "active", "active"]);
  }

  boxIt.each([["Retry", false], ["Retry", true], ["the message by itself, after the server's own repeat fell too,", false], ["the message by itself, after the server's own repeat fell too,", true],
    ["the server's own repeat", true]] as const)(
    "%s goes on with the saved conversation, the fallen Runner cut off: %s", async (next, cutOff) => {
    const first = await sleepingConversation();
    let live: string | undefined, archive: string | undefined;
    t.provider.beforeArchive = async (path, archived) => { live = path; archive = archived; };
    await fall(next === "Retry" ? work : () => t.say(WORDS), cutOff && next === "the server's own repeat", () => live);
    const good = archive!, saved = await readFile(good);
    if (next === "Retry") {
      await secondFall(cutOff, () => live);
      await pressRetry();
    } else if (next === "the server's own repeat") await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    else {
      // Nobody has to press: the message comes back from that start, and gets one of its own.
      await t.holdNextResume();
      await expect.poll(async () => { const last = (await pass()).at(-1)!; return [(await t.runs()).length, last.status]; }, { timeout: 120_000 }).toEqual([4, "succeeded"]);
      await filesSaved();
    }
    const starts = next === "the server's own repeat" ? 2 : 3;
    expect(await t.runs()).toHaveLength(starts + 1);
    await expectSameConversation(first, starts, next === "Retry" ? 0 : 1);
    expect(t.boxes.size).toBe(1);
    expect(await readFile(good)).toEqual(saved);
    if (next === "Retry" && !cutOff) await onlyItsOwnCard(first.id);
  }, 400_000);

  boxIt("a Retry that the person stops leaves the failed start's card, and the next answer takes it along", async () => {
    const first = await sleepingConversation();
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(work, false, () => live);
    await secondFall(false, () => live);
    const card = () => issueRecoveryActionService(t.db).getActiveForIssue(t.companyId, t.issueId), before = await card();
    expect(before).toMatchObject({ cause: "native_provider_process_crashed" });
    await t.holdNextAnswer();
    const fallen = (await t.runs()).at(-1)!, pressed = pressRetry();
    const turn = async () => (await t.db.select({ runId: heartbeatRunEvents.runId }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, (await t.runs()).at(-1)!.id), eq(heartbeatRunEvents.eventType, "turn.started"))))[0]?.runId;
    await expect.poll(async () => await turn() ?? fallen.id, { timeout: 60_000 }).not.toBe(fallen.id);
    await pressStop(await turn());
    expect(await pressed).toMatchObject({ status: "succeeded", resultJson: { personStop: { userId: t.owner } } });
    expect((await card())?.id, "the first card still stands").toBe(before!.id);
    await t.say("Go on then.");
    const answer = (await t.drain()).at(-1)!;
    expect(answer, answer.error ?? "answer").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.heard("Go on then.")).toBe(1);
    expect(await card()).toBeNull();
  }, 400_000);

  boxIt.each(["as it gives up", "when it has just ended"])("a person stops a start that falls by itself, and their next message goes on in the saved conversation: the Stop comes %s", async when => {
    const first = await sleepingConversation(), NEXT = "Check May as well.";
    let live: string | undefined, pressed: Promise<void> | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await t.holdNextResume();
    // The Runner writes down that the conversation didn't open before it tells the server.
    if (when === "as it gives up") t.provider.cutOff = () => {
      const state = live && existsSync(live) ? JSON.parse(readFileSync(live, "utf8")) : {};
      if (Object.values<{ commandType: string; status: string }>(state.processedCommands ?? {}).some(command => command.commandType === "run.attach" && command.status === "failed"))
        pressed ??= t.runs().then(runs => pressStop(runs[1]!.id));
      return false;
    };
    await t.say(WORDS);
    const fallen = (await t.drain()).at(-1)!;
    delete t.provider.cutOff;
    await (pressed ??= pressStop(fallen.id));
    expect((await t.runs()).at(-1)!.resultJson, "the Stop is on record").toMatchObject({ personStop: { userId: t.owner } });
    expect(await t.heard(WORDS)).toBe(0);
    await t.say(NEXT);
    await expect.poll(async () => { await periodicWork(); return t.heard(NEXT); }, { timeout: 120_000 }).toBe(1);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
  }, 400_000);

  boxIt.each([false, true])("another server goes on with the saved conversation in the same sandbox, the fallen Runner cut off: %s", async cutOff => {
    const first = await sleepingConversation(), other = await t.otherServer();
    let live: string | undefined, archive: string | undefined;
    t.provider.beforeArchive = async (path, archived) => { live = path; archive = archived; };
    await fall(() => t.say(WORDS), cutOff, () => live);
    const good = archive!, saved = await readFile(good);
    await expect.poll(async () => (await pass(1, other.wakeup as never)).length, { timeout: 90_000 }).toBe(3);
    await expectSameConversation(first, 2);
    expect(t.boxes.size).toBe(1);
    expect(await readFile(good), "the good state is where it was").toEqual(saved);
  }, 400_000);

  /** Retry is pressed after two falls while the fallen Runner's process record is still out of sight, so it is refused.
   * With `again`, so is the server's own next start, for the same reason. */
  async function refusedRetry(first: Awaited<ReturnType<typeof savedConversation>>, again = false) {
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(work, false, () => live);
    await secondFall(true, () => live);
    const marker = join(dirname(live!), "runner-process.identity");
    await rename(marker, `${marker}.unseen`);
    const refused = { status: "failed", nativeSessionId: first.nativeSessionId, error: expect.stringContaining("runner_remote_authority_archive_failed") };
    expect(await pressRetry()).toMatchObject(refused);
    if (again) {
      await expect.poll(async () => (await pass(20)).length, { timeout: 60_000 }).toBe(5);
      expect((await t.runs()).at(-1)).toMatchObject(refused);
    }
    await rename(`${marker}.unseen`, marker);
  }

  boxIt.each([["a refused Retry", 5], ["a refused Retry and a start of its own refused for the same reason", 6]] as const)(
    "the server's next start goes on from the last good turn after %s", async (_, runs) => {
    const first = await sleepingConversation();
    await refusedRetry(first, runs === 6);
    await expect.poll(async () => (await pass(40)).length, { timeout: 60_000 }).toBe(runs);
    await expectSameConversation(first, 3, 0);
    expect(t.boxes.size).toBe(1);
  }, 400_000);

  /** A start falls, and the copy that it leaves is saved. */
  async function savedAfterAFall() {
    const first = await sleepingConversation();
    const fallen = await fall(() => t.say(WORDS), false, () => undefined);
    await expect.poll(async () => { await pass(0); return (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, fallen.id)))
      .some(b => b.status === "current"); }, { timeout: 60_000 }).toBe(true);
    expect(await t.runs()).toHaveLength(2);
    return first;
  }

  boxIt.each(["this server", "another server"])("the server's own repeat goes on in a new sandbox when the old one is gone after the start fell: %s makes it", async who => {
    const first = await savedAfterAFall(), other = who === "another server" ? await t.otherServer() : null;
    const [old] = t.boxes.keys();
    t.provider.resume = box => box === old ? "expired" : undefined;
    await expect.poll(async () => (await pass(1, other?.wakeup as never)).at(-1)!.status, { timeout: 90_000 }).toBe("succeeded");
    await expectSameConversation(first, 2);
    expect((await sandboxes()).size).toBe(2);
  }, 400_000);

  boxIt.each(["is lost before that turn is saved", "is lost and its save was refused", "is taken by another server"])("a turn answered after a fallen start stays part of the conversation when its sandbox %s", async what => {
    const first = await savedAfterAFall(), NEXT = "Check May as well.", elsewhere = what.includes("another server");
    // Without the save after each turn, the only one comes when the session closes as idle.
    if (!elsewhere) vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    const other = elsewhere ? await t.otherServer() : null;
    if (!what.includes("before that turn")) t.provider.refuse = async tr => tr.direction === "out" && tr.from.includes("/sessions/") && await t.heard(WORDS) > 0;
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    await expectSameConversation(first, 2);
    if (!what.includes("before that turn")) await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const box of t.boxes.values()) box.halt();
    t.provider.refuse = () => false;
    const [old] = t.boxes.keys();
    if (!elsewhere) t.provider.resume = box => box === old ? "expired" : undefined;
    await t.say(NEXT, {}, other?.wakeup);
    await expect.poll(async () => {
      // The other server's start asks again whether this one still holds the conversation.
      if (elsewhere) await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await pass();
      return t.heard(NEXT);
    }, { timeout: 120_000 }).toBe(1);
    const last = (await t.turns()).at(-1)!, [opened] = await t.opens(), runs = await t.runs();
    if (elsewhere) {
      expect(last, JSON.stringify(runs.map(run => run.error))).toMatchObject({ thread: opened!.thread, before: 2 });
      expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "succeeded", "succeeded"]);
    } else {
      // What is nowhere any more can't be opened. The new conversation gets the words of the lost turn.
      expect(last.thread, "not an older copy of the conversation").not.toBe(opened!.thread);
      expect(last.text).toContain(WORDS);
    }
  }, 400_000);

  boxIt("a turn answered after a fallen start on another server, which still keeps it ready, stays part of the conversation", async () => {
    const first = await savedAfterAFall(), NEXT = "Check May as well.", other = await t.otherServer();
    t.provider.refuse = async tr => tr.direction === "out" && tr.from.includes("/sessions/") && await t.heard(WORDS) > 0;
    await expect.poll(async () => (await pass(1, other.wakeup as never)).at(-1)!.status, { timeout: 90_000 }).toBe("succeeded");
    await expectSameConversation(first, 2);
    await expect.poll(() => t.transfers.some(transfer => transfer.refused), { timeout: 60_000, message: "its save was refused" }).toBe(true);
    // The newest copy is still the fallen start's. Whoever asks for the owner of that copy hears of the run that holds the conversation.
    const [, fallen, answered] = await t.runs();
    expect((await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(copy => copy.status === "current")
      .map(copy => copy.runId)).toEqual([fallen!.id]);
    const row = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    const here = await row(fallen!.id), there = { ...await row(answered!.id), runId: fallen!.id, failureDetail: here.failureDetail };
    const owners = [];
    for (const owner of [here, there]) owners.push((await liveWarmConversationOwner(t.db, { owner, finishedAt: fallen!.finishedAt, idleTimeoutMs: 600_000, waitingRunId: randomUUID() }))?.runId);
    expect(owners, "the start fell on this server, on the other one").toEqual([answered!.id, answered!.id]);
    t.provider.refuse = () => false;
    await t.say(NEXT);
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await pass();
      return t.heard(NEXT);
    }, { timeout: 120_000 }).toBe(1);
    const [opened] = await t.opens(), runs = await t.runs();
    expect((await t.turns()).at(-1), JSON.stringify(runs.map(run => run.error))).toMatchObject({ thread: opened!.thread, before: 2 });
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "succeeded", "succeeded"]);
  }, 400_000);

  boxIt.each(["its sandbox is gone", "the agent's model was changed"])("a start that waited while a run made later worked, and then fell, still gives way: %s", async then => {
    const first = await savedAfterAFall(), [, fallen] = await t.runs(), [old] = t.boxes.keys();
    // No route makes a later-made run go first on demand, so the fallen start's first times are written by hand: made before the
    // good turn, begun once and put back into the queue. When it was claimed is as it was.
    const early = new Date(first.createdAt.getTime() - 3_000);
    await t.db.update(heartbeatRuns).set({ createdAt: early, startedAt: early }).where(eq(heartbeatRuns.id, fallen!.id));
    if (then.includes("sandbox")) t.provider.resume = box => box === old ? "expired" : undefined;
    else await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"model":"example/second"}'::jsonb` }).where(eq(agents.id, t.agentId));
    await expect.poll(async () => (await pass()).at(-1)!, { timeout: 90_000 }).not.toMatchObject({ id: first.id });
    await expect.poll(async () => (await pass()).at(-1)!.status, { timeout: 90_000 }).toBe("succeeded");
    await expectSameConversation(first, 2);
  }, 400_000);

  boxIt("the conversation goes on when the agent's model was changed after the start fell", async () => {
    const first = await savedAfterAFall();
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"model":"example/second"}'::jsonb` }).where(eq(agents.id, t.agentId));
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    await expectSameConversation(first, 2);
  }, 400_000);

  /** Two answered turns, the second one saved; the session closes and its box stops. */
  async function twoTurnsAsleep() {
    const first = await savedConversation(), [one] = await t.histories();
    await t.say("Check March again.");
    const second = (await t.drain()).at(-1)!;
    expect(second.status, second.error ?? "second turn").toBe("succeeded");
    await saved(second);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const box of t.boxes.values()) box.halt();
    return { first, one: one! };
  }

  boxIt.each((["this server", "another server"] as const).flatMap(who => [true, false].map(cutOff => ({ who, cutOff }))))(
    "a sandbox that shows an older version of the conversation is not taken at its word: $who starts next, the fallen Runner cut off: $cutOff", async ({ who, cutOff }) => {
    const { first, one } = await twoTurnsAsleep(), other = who === "another server" ? await t.otherServer() : null;
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    const fallen = await fall(() => t.say(WORDS), cutOff, () => live);
    if (!cutOff) await expect.poll(async () => { await pass(0); return (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, fallen.id)))
      .some(b => b.status === "current"); }, { timeout: 60_000 }).toBe(true);
    const file = join(dirname(live!), "pi-sessions", "model", "session.jsonl"), whole = await readFile(file, "utf8");
    expect(whole.startsWith(one) && whole.length > one.length, "one more turn than after the first").toBe(true);
    await writeFile(file, one);
    await expect.poll(async () => (await pass(1, other?.wakeup as never)).length, { timeout: 90_000 }).toBe(4);
    const next = (await t.runs()).at(-1)!;
    expect(next).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: first.nativeSessionId });
    expect(await readFile(file, "utf8"), "nothing was added to it").toBe(one);
    // The whole file is there again.
    await writeFile(file, whole);
    await expect.poll(async () => (await pass(20)).at(-1)!, { timeout: 90_000 }).toMatchObject({ status: "succeeded" });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(new Set((await t.opens()).map(open => open.thread)).size).toBe(1);
  }, 400_000);

  /** From the next start on the sandbox shows the conversation as it was after the first turn. */
  function showsOlder(one: string) {
    const seen: { live?: string; file?: string; whole?: string } = {};
    t.provider.beforeArchive = async path => {
      if (seen.live) return;
      Object.assign(seen, { live: path, file: join(dirname(path), "pi-sessions", "model", "session.jsonl") });
      seen.whole = await readFile(seen.file!, "utf8");
      expect(seen.whole.startsWith(one) && seen.whole.length > one.length, "one more turn than after the first").toBe(true);
      await writeFile(seen.file!, one);
    };
    return seen as { live: string; file: string; whole: string };
  }

  const savedRuns = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
    .filter(b => b.status === "current").map(b => b.runId);

  boxIt.each([["in the same sandbox", "this server"], ["in the same sandbox", "another server"], ["in a new sandbox", "this server"], ["in a new sandbox", "another server"]] as const)(
    "an older version of the conversation, shown while the start falls, never becomes the save: the next start comes %s from %s", async (where, who) => {
    const { one } = await twoTurnsAsleep(), other = who === "another server" ? await t.otherServer() : null, [good] = await savedRuns();
    const shown = showsOlder(one);
    const fallen = await fall(() => t.say(WORDS), false, () => shown.live);
    expect(await readFile(shown.file, "utf8")).toBe(one);
    if (where === "in a new sandbox") {
      // First what the fallen start left behind is dealt with, the task's own files too.
      await expect.poll(async () => { await pass(0); return (await t.holds()).some(h => h.evidence.runId === fallen.id
        && (h.evidence.systemRecovery as { state?: string } | undefined)?.state === "complete"); }, { timeout: 60_000 }).toBe(true);
      expect(await savedRuns()).toEqual([good]);
      const [old] = t.boxes.keys();
      t.provider.resume = box => box === old ? "expired" : undefined;
    } else {
      await expect.poll(async () => (await pass(1, other?.wakeup as never)).length, { timeout: 90_000 }).toBe(4);
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_session_interrupted" });
      expect(await readFile(shown.file, "utf8"), "nothing was added to it").toBe(one);
      expect(await savedRuns()).toEqual([good]);
      await writeFile(shown.file, shown.whole);
    }
    await expect.poll(async () => (await pass(where === "in a new sandbox" ? 1 : 20, other?.wakeup as never)).at(-1)!, { timeout: 90_000 }).toMatchObject({ status: "succeeded" });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(new Set((await t.opens()).map(open => open.thread)).size).toBe(1);
    expect((await sandboxes()).size).toBe(where === "in a new sandbox" ? 2 : 1);
    expect(await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, fallen.id))).toEqual([]);
  }, 400_000);

  boxIt("a sandbox that hides the fallen start's state is asked about the conversation all the same", async () => {
    const { first, one } = await twoTurnsAsleep();
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS), true, () => live);
    const file = join(dirname(live!), "pi-sessions", "model", "session.jsonl"), whole = await readFile(file, "utf8");
    await writeFile(file, one);
    await rename(live!, `${live}.unseen`);
    await expect.poll(async () => (await pass()).length, { timeout: 90_000 }).toBe(4);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: first.nativeSessionId });
    expect(await readFile(file, "utf8"), "nothing was added to it").toBe(one);
    await writeFile(file, whole);
    await rename(`${live}.unseen`, live!);
    await expect.poll(async () => (await pass(20)).at(-1)!, { timeout: 90_000 }).toMatchObject({ status: "succeeded" });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(new Set((await t.opens()).map(open => open.thread)).size).toBe(1);
  }, 400_000);

  boxIt("a copy taken after a turn from a sandbox that shows an older version never becomes the save, and the next copy does", async () => {
    const { one } = await twoTurnsAsleep(), [good] = await savedRuns(), NEXT = "Check May as well.";
    let live: string | undefined, whole: string | undefined, copies = 0;
    t.provider.beforeArchive = async path => { live = path; };
    t.provider.refuse = async transfer => {
      if (transfer.direction !== "out" || !transfer.from.includes("/sessions/") || !await t.heard(WORDS)) return false;
      const file = join(dirname(live!), "pi-sessions", "model", "session.jsonl");
      if (++copies === 1) { whole = await readFile(file, "utf8"); await writeFile(file, one); }
      else if (copies === 2) { expect(await savedRuns()).toEqual([good]); await writeFile(file, whole!); }
      return false;
    };
    await t.say(WORDS);
    const third = (await t.drain()).at(-1)!;
    expect(third.status, third.error ?? "third turn").toBe("succeeded");
    await expect.poll(async () => { await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" }); return savedRuns(); },
      { timeout: 60_000 }).toEqual([third.id]);
    expect(copies).toBeGreaterThan(1);
    for (const box of t.boxes.values()) box.halt();
    const [old] = t.boxes.keys();
    t.provider.resume = box => box === old ? "expired" : undefined;
    await t.say(NEXT);
    await expect.poll(async () => { await pass(); return t.heard(NEXT); }, { timeout: 120_000 }).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3]);
    expect(new Set((await t.opens()).map(open => open.thread)).size).toBe(1);
  }, 400_000);

  const idleClose = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });

  // One entry of the conversation is one line. Pi gives each an id, and a newer Pi may write the whole file anew.
  const entries = (text: string) => text.trim().split("\n").map(line => JSON.parse(line) as Record<string, unknown>);
  const file = (all: Record<string, unknown>[]) => all.map(entry => `${JSON.stringify(entry)}\n`).join("");
  const withIds = (text: string) => file(entries(text).map((entry, index) => ({ id: `entry-${index}`, ...entry })));
  const anew = (text: string) => file(entries(text).map((entry, index) => ({ ...entry, [index ? "v" : "version"]: 4 })));
  const without = (text: string, index: number) => file(entries(text).toSpliced(index, 1));
  boxIt.each<[string, "stays" | "gives way", (saved: string) => string | null, ((text: string) => string)?]>([
    ["its last entry is cut short", "stays", saved => saved.slice(0, -5)],
    ["it isn't there", "stays", () => null],
    ["it is empty", "stays", () => ""],
    ["it holds only zeros", "stays", saved => "\0".repeat(saved.length)],
    ["one of two equal entries without an id is missing", "stays", saved => without(saved, -1), text => text + file(entries(text).slice(-1))],
    ["a newer Pi has written it anew without one entry", "stays", saved => without(anew(saved), 1)],
    ["a newer Pi has written it anew with every entry", "gives way", anew],
    ["it is another conversation", "gives way", saved => file([{ ...entries(saved)[0], id: "another" }])],
  ])("the conversation's file as it is found when the session closes: %s, and the save %s", async (_what, save, found, written = withIds) => {
    const history = () => {
      const files = [...t.boxes.values()][0]?.outside("/box"), path = files && readdirSync(files, { recursive: true, encoding: "utf8" }).find(name => name.endsWith("pi-sessions/model/session.jsonl"));
      return path ? join(files, path) : null;
    };
    // The first command after the answer finds the file as this case wants it, before anything is copied.
    let saved = "";
    t.provider.loseCommand = () => {
      const path = saved ? null : history(), text = path ? readFileSync(path, "utf8") : "";
      if (text.includes("assistant")) writeFileSync(path!, saved = written(text));
      return false;
    };
    const first = await savedConversation(), path = history()!, shown = found(saved);
    expect(await readFile(path, "utf8")).toBe(saved);
    if (shown === null) await rm(path); else await writeFile(path, shown);
    expect(await idleClose()).toMatchObject({ closed: 1, failed: 0 });
    expect(await savedRuns()).toEqual([first.id]);
    const current = (await readdir(t.controller, { recursive: true })).filter(name => name.endsWith("failover-backups/current/runner/pi-sessions/model/session.jsonl"));
    expect(await Promise.all(current.map(name => readFile(join(t.controller, name), "utf8")))).toEqual([save === "stays" ? saved : shown]);
  }, 400_000);

  boxIt("a sandbox that shows an older version for good closes at once when the save has the last turn, and the next messages are answered", async () => {
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await savedConversation();
    const [one] = await t.histories();
    // A turn after a pause: then the test knows where the file is.
    await idleClose();
    await t.say("Check March again.");
    const second = (await t.drain()).at(-1)!;
    expect(second.status, second.error ?? "second turn").toBe("succeeded");
    await saved(second);
    const file = join(dirname(live!), "pi-sessions", "model", "session.jsonl"), whole = await readFile(file, "utf8");
    expect(whole.startsWith(one!) && whole.length > one!.length, "one more turn than after the first").toBe(true);
    await writeFile(file, one!);
    expect(await idleClose()).toMatchObject({ closed: 1, failed: 0 });
    expect(await savedRuns(), "the save is not the older version").toEqual([second.id]);
    for (const words of [WORDS, "Check May as well."]) {
      await t.say(words);
      await expect.poll(async () => { await pass(); return t.heard(words); }, { timeout: 120_000 }).toBe(1);
      expect((await t.runs()).at(-1)!.status).toBe("succeeded");
    }
  }, 400_000);

  /** The third turn is answered, or stopped by the person, and its only copy doesn't get through. From then on the sandbox shows the older version. */
  async function lastTurnInNoSave(stopped = false) {
    const { one } = await twoTurnsAsleep(), [good] = await savedRuns();
    let live: string | undefined, copies = 0;
    t.provider.beforeArchive = async path => { live = path; };
    t.provider.refuse = async transfer => {
      if (transfer.direction !== "out" || !transfer.from.includes("/.paperclip-checkpoint-") || !await t.heard(WORDS)) return false;
      await writeFile(join(dirname(live!), "pi-sessions", "model", "session.jsonl"), one);
      return ++copies === 1;
    };
    if (stopped) await t.holdNextAnswer();
    await t.say(WORDS);
    const ended = t.drain();
    if (stopped) {
      const begun = async () => (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, (await t.runs()).at(-1)!.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length;
      await expect.poll(async () => await t.heard(WORDS) && await begun(), { timeout: 60_000 }).toBeGreaterThan(0);
      await pressStop((await t.runs()).at(-1)!.id);
    }
    const third = (await ended).at(-1)!;
    expect(third.status, third.error ?? "third turn").toBe("succeeded");
    await expect.poll(() => copies, { timeout: 30_000 }).toBeGreaterThan(0);
    /** The sandbox has shown the older version since then. */
    const since = async (minutes: number) => {
      const rows = await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{savedHistoryOutOfSightSince}', to_jsonb(clock_timestamp() - make_interval(mins => ${minutes}::int)))` })
        .where(and(eq(heartbeatRuns.id, third.id), sql`${heartbeatRuns.runnerProfileJson} ? 'savedHistoryOutOfSightSince'`)).returning();
      expect(rows, "counted from the first time").toHaveLength(1);
    };
    return { good, third, since };
  }

  boxIt.each(["was answered", "was stopped by the person", "left no accepted result", "belongs to a run that has an older save of its own"])("a sandbox that shows an older version for good, and the last turn is in no save: after ten minutes the session closes, and the next message is answered in a new conversation: that turn %s", async how => {
    const { good, third, since } = await lastTurnInNoSave(how.includes("stopped")), NEXT = "Check May as well.";
    // No way was found to bring about these two on demand, so the row is written by hand.
    if (how.includes("no accepted")) await t.db.update(nativeRunResults).set({ schemaStatus: "rejected" }).where(eq(nativeRunResults.runId, third.id));
    if (how.includes("of its own")) await t.db.update(nativeHarnessBackups).set({ runId: third.id }).where(eq(nativeHarnessBackups.runId, good!));
    const save = how.includes("of its own") ? third.id : good;
    for (let asked = 0; asked < 2; asked++) expect(await idleClose(), "it can be there again in a moment").toMatchObject({ closed: 0, failed: 1 });
    expect(await savedRuns()).toEqual([save]);
    await since(11);
    expect(await idleClose()).toMatchObject({ closed: 1, failed: 0 });
    expect(await savedRuns()).toEqual([save]);
    await t.say(NEXT);
    await expect.poll(async () => { await pass(); return t.heard(NEXT); }, { timeout: 120_000 }).toBe(1);
    const last = (await t.turns()).at(-1)!, [opened] = await t.opens();
    expect(last.thread).not.toBe(opened!.thread);
    expect(last.text, "its words are not lost").toContain(WORDS);
    expect(JSON.stringify(await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))).toContain(UNSAVED_LAST_TURN_REASON);
  }, 400_000);

  /** All of the server's periodic work, with what is due within the next minutes: its own repeats, and the sandboxes that it still has to release. */
  async function periodicWork() {
    await pass(20);
    await t.db.execute(sql`update environment_leases set metadata = jsonb_set(metadata, '{releaseDeferral,retryAt}', to_jsonb('2000-01-01T00:00:00.000Z'::text)) where metadata ? 'releaseDeferral'`);
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0 });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 20 * 60_000));
    return t.drain();
  }

  boxIt.each([["in minutes 1, 5 and 11", ["Check May as well.", "And June.", "And July."]], ["in minute 1, and nothing after it", ["Check May as well."]]] as const)(
    "what a person writes while a sandbox shows an older version for good is answered in one new conversation, without another word: %s", async (_when, messages) => {
    const { since } = await lastTurnInNoSave(), [early, ...later] = messages, late = later.pop();
    await idleClose();
    await since(1);
    await t.say(early);
    // Its start can't have the conversation yet. The server's own repeat waits.
    await expect.poll(async () => { await periodicWork(); return (await t.runs()).slice(3).map(run => [run.status, run.errorCode]); }, { timeout: 150_000 })
      .toEqual([["failed", "native_predecessor_retirement_unproven"], ["queued", null]]);
    for (const words of later) { await t.say(words); await periodicWork(); }
    await since(11);
    if (late) await t.say(late);
    expect(await idleClose()).toMatchObject({ closed: 1, failed: 0 });
    await expect.poll(async () => { await periodicWork(); return Promise.all(messages.map(words => t.heard(words))); }, { timeout: 120_000 }).toEqual(messages.map(() => 1));
    const [opened, ...after] = await t.opens(), last = (await t.turns()).at(-1)!;
    expect(after.filter(open => open.event === "start"), "one new conversation").toEqual([{ event: "start", thread: last.thread }]);
    expect(last.thread).not.toBe(opened!.thread);
    expect(last.text, "the words of the turn that is in no save").toContain(WORDS);
    expect(JSON.stringify(await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))).toContain(UNSAVED_LAST_TURN_REASON);
    expect(await issueRecoveryActionService(t.db).getActiveForIssue(t.companyId, t.issueId)).toBeNull();
    expect((await t.runs()).filter(run => !["succeeded", "failed"].includes(run.status))).toEqual([]);
  }, 400_000);

  boxIt.each(["is still kept ready", "sleeps", "is gone"])("a turn answered on an older version of the conversation leaves the save as it was, and its words are not lost: the sandbox %s", async then => {
    const { one } = await twoTurnsAsleep(), [good] = await savedRuns(), NEXT = "Check May as well.";
    showsOlder(one);
    await t.say(WORDS);
    const third = (await t.drain()).at(-1)!;
    expect(third.status, third.error ?? "third turn").toBe("succeeded");
    if (then === "is still kept ready") {
      // The copy taken right after the turn has said it.
      await expect.poll(async () => (await t.runs()).at(-1)!.runnerProfileJson?.nativeProviderStateUnsaved, { timeout: 30_000 }).toBeTruthy();
    } else {
      expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
      for (const box of t.boxes.values()) box.halt();
    }
    expect(await savedRuns()).toEqual([good]);
    const [old] = t.boxes.keys(), [opened] = await t.opens();
    if (then === "is gone") t.provider.resume = box => box === old ? "expired" : undefined;
    await t.say(NEXT);
    const next = (await t.drain()).at(-1)!;
    expect(next.status, next.error ?? "the next message's own run").toBe("succeeded");
    expect(await t.heard(NEXT)).toBe(1);
    const last = (await t.turns()).at(-1)!;
    expect(last.thread, "not a conversation that lacks a turn").not.toBe(opened!.thread);
    expect(last.text).toContain(WORDS);
    // The "New session" line says why.
    expect(JSON.stringify(await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))).toContain(UNSAVED_LAST_TURN_REASON);
  }, 400_000);

  boxIt("a sandbox that doesn't answer the question about the conversation is asked again by a later start", async () => {
    const first = await sleepingConversation();
    let live: string | undefined, lost = 0;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS), true, () => live);
    const fallen = await readFile(live!);
    t.provider.loseCommand = args => args[0] === "-e" && args[1]!.includes("stdout.write('whole')") && ++lost > 0;
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    expect(lost).toBeGreaterThan(0);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: first.nativeSessionId });
    expect(await readFile(live!), "nothing was moved").toEqual(fallen);
    delete t.provider.loseCommand;
    await expect.poll(async () => (await pass(20)).at(-1)!.status, { timeout: 90_000 }).toBe("succeeded");
    await expectSameConversation(first, 2);
  }, 400_000);

  boxIt("a save that can't be fetched for a while costs no conversation", async () => {
    const first = await sleepingConversation();
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS), true, () => live);
    // The server's own copy is gone when the next start needs it, and the storage gives no answer until that start has ended.
    t.provider.beforeArchive = async () => {
      storage.refuse = method => method === "GET";
      for (const session of await readdir(t.controller)) await rm(join(t.controller, session, "failover-backups", "current"), { recursive: true, force: true });
    };
    // The server asks the storage for about a minute before this start gives up. That round itself ends only with an answer.
    const rounds = (async () => { while ((await t.runs()).length < 3) await pass(); })();
    await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 150_000 }).toBe("failed");
    delete storage.refuse;
    await rounds;
    t.provider.beforeArchive = undefined;
    expect((await t.runs())[2]).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: first.nativeSessionId });
    await expect.poll(async () => (await pass(20)).at(-1)!.status, { timeout: 90_000 }).toBe("succeeded");
    await expectSameConversation(first, 2);
  }, 400_000);

  boxIt("a save that is gone for good ends in an answer in a new conversation, without a word of the person", async () => {
    const first = await sleepingConversation();
    let live: string | undefined, asked = 0;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS), true, () => live);
    // The storage says that there is no such file, at every start, and the server has no copy of its own.
    storage.refuse = (method, path) => method === "GET" && path.includes("/native-harness-backups/") && ++asked > 0 && 404;
    t.provider.beforeArchive = async () => {
      for (const session of await readdir(t.controller)) await rm(join(t.controller, session, "failover-backups", "current"), { recursive: true, force: true });
    };
    try {
      await expect.poll(async () => (await pass(20)).at(-1)!.status, { timeout: 120_000 }).toBe("succeeded");
    } finally { delete storage.refuse; }
    const runs = await t.runs();
    expect(asked).toBeGreaterThan(0);
    expect(runs.map(run => run.status), JSON.stringify(runs.map(run => run.error))).toEqual(["succeeded", "failed", "failed", "failed", "succeeded"]);
    expect(runs.at(-1)!.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);

  /** The board gives the task to its agent. */
  const assign = async () => {
    await t.heartbeat.wakeup(t.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", requestedByActorType: "user", requestedByActorId: t.owner,
      payload: { issueId: t.issueId, mutation: "update" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_assigned", source: "issue.update" } });
  };

  boxIt.each(["the model doesn't open the conversation", "an upload is refused"])("a task's first run, an assignment, that falls before its turn is followed by one that answers: %s", async why => {
    if (why.includes("upload")) t.provider.refuse = tr => { if (tr.direction !== "in") return false; t.provider.refuse = () => false; return true; };
    else await t.holdNextStart();
    await assign();
    const [fallen] = await t.drain();
    expect(fallen!.status, fallen!.error ?? "first run").toBe("failed");
    await expect.poll(async () => (await pass(20)).at(-1)!.status, { timeout: 120_000 }).toBe("succeeded");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0]);
  }, 400_000);

  boxIt("the server's own repeat goes on with a conversation that was still kept ready", async () => {
    const first = await savedConversation();
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS, { refreshTools: true }), false, () => live);
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    await expectSameConversation(first, 2);
    expect(t.boxes.size).toBe(1);
  }, 400_000);

  boxIt("a saved state that is out of sight for a while is not replaced, and the server asks again", async () => {
    const first = await sleepingConversation();
    let live: string | undefined, hide: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS), true, () => live);
    const fallen = await readFile(live!);
    t.provider.beforeArchive = async (_, archived) => { if (!hide) await rename(hide = archived, `${archived}.unseen`); };
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: first.nativeSessionId });
    // The fallen start's state stayed where it was, and did not take the place of the one that was out of sight.
    expect(await readFile(live!)).toEqual(fallen);
    expect(existsSync(hide!)).toBe(false);
    await rename(`${hide}.unseen`, hide!);
    await expect.poll(async () => (await pass(20)).length, { timeout: 60_000 }).toBe(4);
    await expectSameConversation(first, 2);
    expect(t.boxes.size).toBe(1);
  }, 400_000);

  boxIt("a start that can't take over says what Retry does, and the answer says that it comes in a new conversation", async () => {
    const first = await sleepingConversation();
    let live: string | undefined;
    t.provider.beforeArchive = async path => { live = path; };
    await fall(() => t.say(WORDS), true, () => live);
    // The fallen Runner's process record is gone for good, so nothing can prove that it ended.
    await rename(join(dirname(live!), "runner-process.identity"), join(dirname(live!), "lost"));
    await expect.poll(async () => (await pass()).length, { timeout: 60_000 }).toBe(3);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    const card = () => issueRecoveryActionService(t.db).getActiveForIssue(t.companyId, t.issueId);
    await expect.poll(async () => { await pass(); return card(); }, { timeout: 60_000 }).toMatchObject({ cause: "native_checkpoint_resume_refused", ownerType: "board",
      nextAction: "Your message is saved, so you don’t need to send it again. Press Retry to get an answer. Your agent may have to start fresh and no longer remember what’s above. If something in it still matters, remind it." });
    const answer = await pressRetry();
    expect(answer, answer.error ?? "answer").toMatchObject({ status: "succeeded" });
    expect(answer.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
    const lines = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(comment => comment.body).filter(body => body.startsWith("New session"));
    expect(lines.at(-1)).toBe("New session · Your saved conversation couldn't be opened, so this answer comes in a new conversation. Earlier messages are still available.");
    expect(await card()).toBeNull();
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
