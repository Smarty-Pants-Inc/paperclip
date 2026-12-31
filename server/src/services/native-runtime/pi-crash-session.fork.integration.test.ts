import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentTaskSessions, heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { freshAfterReset } from "../../__tests__/helpers/reset-before-turn.fork.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("Pi provider crash at run.attach", () => {
  const task = piCrashFixture();

  realProcessIt("Reset Sessions during the publication wait cannot be undone by failure completion", async () => {
    const t = await task("exit", "reset");
    expect(t.earlyPass).toEqual({ pointer: t.first.id, owner: "system" });
    const runs = await t.recover("ok");
    expect({ calls: await t.opens(), runs: runs.length }).toEqual({ calls: ["thread/start:-", t.resume], runs: 2 });
    expect(await t.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, t.companyId),
      eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)))).toEqual([]);
  }, 120_000);

  realProcessIt.each(["pending", "claimed", "selected", "backend setup"])("Reset Sessions wins over a %s Pi recovery", async phase => {
    const t = await task();
    await t.settle();
    const reset = async () => {
      const result = await t.heartbeat.resetRuntimeSession(t.agentId, phase === "pending" ? undefined : { taskKey: t.issueId });
      expect(result?.clearedTaskSessions).toBe(1);
    };
    if (phase === "pending") await reset();
    else if (phase === "claimed") t.edits.beforeCheckout = reset;
    else if (phase === "backend setup") t.edits.duringSetup = async () => { delete t.edits.duringSetup; await reset(); };
    else t.edits.beforeDispatch = async () => { delete t.edits.beforeDispatch; await reset(); };
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await t.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, t.companyId),
      eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)))).toEqual([]);
    if (phase === "selected" || phase === "backend setup") {
      await freshAfterReset(t, runs[2]!.id);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
      expect((await t.holds()).filter(h => h.status === "active")).toEqual([]);
      return;
    }
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
    if (phase === "pending") {
      expect(runs).toHaveLength(2);
      expect((await t.holds())[0]!.evidence.continuationDelivery).toBe("invalidated");
    }
    expect(await t.recover("ok")).toHaveLength(runs.length);
  }, 120_000);

  realProcessIt.each(["beforeDispatch", "afterResume"] as const)("a different writer cannot authorize the same session: %s", async phase => {
    const t = await task();
    await t.settle();
    t.edits[phase] = async () => {
      await t.db.update(agentTaskSessions).set({ lastRunId: t.first.id }).where(and(eq(agentTaskSessions.companyId, t.companyId),
        eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId)));
    };
    const runs = await t.recover("ok");
    expect(runs[2]?.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, ...(phase === "afterResume" ? [t.resume] : [])]);
    expect(await t.db.select({ lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId))))
      .toEqual([{ lastRunId: t.first.id }]);
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
  }, 120_000);

  realProcessIt.each(["changed contract", "different session", "non-Pi", "other source", "wrong delivery", "missing keep"])(
    "refuses a superseded source before dispatch: %s", async mismatch => {
    const t = await task();
    await t.settle();
    const profile = t.crashed.runnerProfileJson!;
    const execution = profile.nativeExecutionInput as NativeExecutionInput;
    if (mismatch === "missing keep") {
      await t.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,session}'` })
        .where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    } else if (mismatch === "wrong delivery") {
      await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
        '{crashSession,nativeSessionId}', to_jsonb(${randomUUID()}::text))` }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    } else {
      await t.db.update(heartbeatRuns).set(mismatch === "other source" ? { errorCode: "native_session_interrupted" }
        : mismatch === "different session" ? { nativeSessionId: randomUUID() }
        : { runnerProfileJson: { ...profile, ...(mismatch === "non-Pi" ? { nativeExecutionInput: {
          ...execution, provider: { kind: "codex", model: "test-model" } } } : { nativeToolContractFingerprint: "changed" }) } })
        .where(eq(heartbeatRuns.id, t.crashed.id));
    }
    const runs = await t.recover("ok");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(runs[2]).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect((await t.holds()).filter(h => h.status === "active")).toMatchObject([{ ownerType: "board" }]);
  }, 120_000);
});
