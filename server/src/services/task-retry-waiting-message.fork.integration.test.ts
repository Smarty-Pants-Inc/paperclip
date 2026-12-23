// Fork: a message waits while an attempt made after it has failed. The task's page shows the waiting message. A Retry of
// the failed attempt, asked for from an older screen, still counts, and the waiting message does not withdraw it.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../__tests__/helpers/route-test-harness.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
import { requestTaskRetry, retireSupersededTaskRetry } from "./task-retry.js";

describeEmbeddedPostgres("a Retry beside a message that waits", () => {
  const ctx = useEmbeddedPostgres("paperclip-retry-waiting-");
  const ago = (seconds: number) => new Date(Date.now() - seconds * 1000);

  async function seed() {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Waiting message");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Worker", adapterType: "process" }).returning();
    const [issue] = await ctx.db.insert(issues).values({ companyId, title: "Count the coins", status: "in_progress",
      assigneeAgentId: agent!.id, createdByUserId: userId }).returning();
    const base = { companyId, agentId: agent!.id, issueId: issue!.id, scopeKind: "issue" as const, contextSnapshot: { issueId: issue!.id } };
    const waiting = randomUUID(), failed = randomUUID();
    await ctx.db.insert(heartbeatRuns).values([{ ...base, id: waiting, status: "queued", createdAt: ago(900) },
      { ...base, id: failed, status: "failed", errorCode: "adapter_failed", createdAt: ago(200), startedAt: ago(180), finishedAt: ago(60) }]);
    const press = (observedRunId: string) => requestTaskRetry({ db: ctx.db, companyId, issueId: issue!.id, actorId: userId,
      actorSource: "session", idempotencyKey: randomUUID(), observedRunId });
    return { companyId, issue: issue!, waiting, failed, press };
  }

  it("shows the waiting message, and a press on it is not out of date", async () => {
    const f = await seed();
    expect(await taskInterruptionPresentation(ctx.db, f.issue)).toMatchObject({ state: "working", canRetry: false, observedRunId: f.waiting });
    expect(await f.press(f.waiting)).toMatchObject({ stale: false, observedRunId: f.waiting });
  });

  it("takes a Retry of the attempt that failed last, and keeps it", async () => {
    const f = await seed(), receipt = await f.press(f.failed);
    expect(receipt).toMatchObject({ accepted: true, stale: false, observedRunId: f.failed });
    await expect(ctx.db.transaction(tx => retireSupersededTaskRetry(tx as unknown as typeof ctx.db, { companyId: f.companyId,
      issueId: f.issue.id, requestId: receipt.requestId!, sourceRunId: f.failed }))).resolves.toBe(false);
    const [wake] = await ctx.db.select({ error: agentWakeupRequests.error }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(wake!.error).toBeNull();
  });
});
