// test-budget:allow-standalone-db: the card decision and finalizer need independent connections to the same isolated task.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createNativeRestartSuspensionHarness } from "../../__tests__/helpers/heartbeat-native-restart-suspension-harness.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { routeApp } from "../../__tests__/helpers/route-test-harness.js";
import { issueRoutes } from "../../routes/issues.js";
import { settleAnsweredFailureNotice } from "./answered-failure-notice.fork.js";

describeEmbeddedPostgres("a failed start's Retry card", () => {
  const fixture = nativeRestartFixture();
  const { seedAcceptedResult } = createNativeRestartSuspensionHarness(fixture);

  it.each(["click alone", "answer alone", "click just before the answer"])("records the first decision: %s", async order => {
    const { db, issueId, runId } = await seedAcceptedResult(randomUUID(), () => randomUUID());
    const { companyId, agentId } = fixture.current;
    const [answer] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const userId = answer!.responsibleUserId!, previousRunId = randomUUID(), actionId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: previousRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      invocationSource: "assignment", status: "failed", responsibleUserId: userId, finishedAt: answer!.createdAt, createdAt: answer!.createdAt });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), contextSnapshot: { issueId, previousRunId } })
      .where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(issues).set({ status: "todo", executionRunId: null, responsibleUserId: userId }).where(eq(issues.id, issueId));
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog", ownerType: "board",
      cause: "native_provider_process_crashed", fingerprint: actionId, nextAction: "Retry", evidence: { runId: previousRunId } });
    const settle = () => settleAnsweredFailureNotice(db, { companyId, issueId, runId });
    const card = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0];
    if (order === "answer alone") {
      await settle();
      expect(await card()).toMatchObject({ status: "resolved", outcome: "restored" });
      return;
    }
    const app = routeApp(db, { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] }, issueRoutes);
    const resolutionNote = "Continue with the saved answer.";
    const waiting = async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
      where datname = current_database() and cardinality(pg_blocking_pids(pid)) > 0`))[0]!.n;
    // Queue the click first. Only release the task when automatic settlement has either joined the queue or passed it.
    const { click, close } = await db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      const click = request(app).post(`/api/issues/${issueId}/recovery-actions/resolve`)
        .send({ actionId, outcome: "restored", sourceIssueStatus: "todo", resolutionNote }).then(response => response.status);
      await expect.poll(waiting, { timeout: 10_000 }).toBe(1);
      let done = false;
      const close = order !== "click alone" && settle().then(() => { done = true; });
      if (close) await expect.poll(async () => done || await waiting() === 2, { timeout: 10_000 }).toBe(true);
      return { click, close };
    });
    await close;
    expect(await click).toBe(200);
    expect(await card()).toMatchObject({ status: "resolved", resolutionNote });
  }, 60_000);
});
