// Fork: kill only the Runner in the disposable provider's network namespace.
// PostgreSQL, the controller, PRP registration, runnerd and the warm save are real.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { closeWarmNativeSessionsForEnvironment, registeredPendingPiAttach } from "./native-session-executor.js";

const words = "Check April too.";
describeEmbeddedPostgres("Pi resume after a stopped start", () => {
  let active: Awaited<ReturnType<typeof refusingSandboxTask>> | undefined;
  afterEach(async () => { await active?.close(); active = undefined; });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  realProcessIt("only the registered controller and its exact run own the pending attachment", async () => {
    const { runtimeRoot, companyId } = fixture.current;
    const source = await fixture.seedRun(randomUUID());
    const { db, runId, issueId } = source;
    const identity = fixture.transportOptions(source, runtimeRoot).prpIdentity;
    const authority = new DurablePrpControlPlane({ identity, stateDirectory: join(runtimeRoot, runId, "control-plane"),
      expectedRunnerVersion: "warm", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    const bootId = randomUUID(), claim = { runId, controllerGeneration: 2, leaseOwner: randomUUID() };
    try {
      await db.update(nativeRunFinalizations).set({ controllerBootId: bootId, controllerGeneration: claim.controllerGeneration,
        leaseOwner: claim.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, runId));
      const attach = authority.queueCommand("run.attach", {});
      const runner = { ...identity, lifecycle: "ready", lastControllerCommandSeq: 1,
        processedCommands: { [attach.commandId]: { commandType: "run.attach", status: "pending" } } };
      expect(await registeredPendingPiAttach(authority, bootId, claim, runner)).toBe(false);
      await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId }, bootId, authority });
      expect(await registeredPendingPiAttach(authority, bootId, claim, runner)).toBe(true);
      expect(await registeredPendingPiAttach(authority, randomUUID(), claim, runner)).toBe(false);
      for (const changed of [{ runId: randomUUID() }, { controllerGeneration: 3 }, { leaseOwner: randomUUID() }]) {
        expect(await registeredPendingPiAttach(authority, bootId, { ...claim, ...changed }, runner)).toBe(false);
      }
      expect(await registeredPendingPiAttach(authority, bootId, claim, { ...runner, runId: randomUUID() })).toBe(false);
      authority.queueCommand("turn.start", {});
      expect(await registeredPendingPiAttach(authority, bootId, claim, runner)).toBe(false);
    } finally { await authority.stop(); }
  }, 60_000);

  boxIt.each(["pending attach", "turn sent"])("the Runner dies with its last command outstanding: %s", async shape => {
    const t = active = await refusingSandboxTask(fixture);
    const [first] = await t.wake();
    expect(first!.status).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.runId, first!.id))).some(b => b.status === "current"), { timeout: 20_000 }).toBe(true);
    const [opened] = await t.opens();
    const sent = shape === "turn sent";
    if (sent) await t.holdNextTurn();
    else await t.holdNextResume();
    await t.say(words, { refreshTools: true });
    const [, incoming] = await t.runs();
    const events = () => t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, incoming!.id));
    await expect.poll(async () => sent ? await t.heard(words) === 1 : (await t.opens()).length > 1, { timeout: 35_000 }).toBe(true);
    expect((await events()).some(e => e.eventType === "native.process_identity_recorded")).toBe(true);
    const checkpoint = await loadNativeRunnerCheckpoint(t.db, { companyId: t.companyId, runId: incoming!.id, issueId: t.issueId });
    const commands = [...checkpoint!.records].filter(([part]) => part.startsWith("command:"))
      .map(([, value]) => JSON.parse(value) as { type: string; status: string });
    expect(commands.some(command => command.type === "turn.start")).toBe(sent);
    if (!sent) expect(commands).toMatchObject([{ type: "run.attach", status: "pending" }]);
    expect(t.boxes.size).toBe(1);
    t.boxes.values().next().value!.halt();
    await t.drain();
    const coordinator = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, incoming!.id)))[0]!;
    const failed = await coordinator();
    expect(failed).toMatchObject({ phase: "retryable_failure", attempt: 1 });
    // Advance the stored deadline, never sleep or launch an extra run.
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, incoming!.id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const history = await t.drain();
    const result = await coordinator();
    const journal = await events();
    const replaced = journal.some(e => e.payload?.span === "provider.session.archive_before_replacement" ||
      e.payload?.span === "provider.session.continuity_break" || e.eventType === "session.started");
    expect(failed.failureDetail?.originalFailureCode).toBe("native_runner_process_exited");
    if (sent) {
      // The existing reconciliation hold wins once a turn was sent.
      expect(result).toMatchObject({ phase: "terminal_failure", attempt: 2, failureCode: "native_continuation_requires_reconciliation" });
      expect(replaced).toBe(false);
      expect(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }]);
      expect(await t.heard(words)).toBe(1);
      expect(await t.answerCount()).toBe(1); // the original completed turn only
      return;
    }
    expect.soft(replaced).toBe(false);
    expect.soft(journal.some(e => e.eventType === "session.resumed")).toBe(true);
    expect(history).toHaveLength(2);
    expect(history[1]).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId, sessionIdAfter: first!.sessionIdAfter });
    expect(result).toMatchObject({ phase: "committed", attempt: 2 });
    const resume = { event: "resume", thread: opened!.thread };
    expect(await t.opens()).toEqual([opened, resume, resume]);
    expect(await t.heard(words)).toBe(1);
    expect(await t.answerCount()).toBe(2);
    await t.say("Check June.");
    const last = (await t.drain()).at(-1)!;
    expect(last.status).toBe("succeeded");
    const closed = await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    expect(closed).toMatchObject({ closed: 1, failed: 0 });
    const copies = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    expect(copies.some(c => c.runId === last.id && c.status === "current")).toBe(true);
    await t.say("Check July.");
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", sessionIdAfter: first!.sessionIdAfter });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3]);
    expect((await t.opens()).every(o => o.thread === opened!.thread)).toBe(true);
    expect(await t.heard(words)).toBe(1);
    expect(await t.answerCount()).toBe(4);
  }, 240_000);
});
