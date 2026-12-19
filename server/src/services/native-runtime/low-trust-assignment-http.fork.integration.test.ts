import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, projects } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

type StartBridge = (options: {
  tools: Array<Record<string, unknown>>;
  handler: (call: Parameters<PaperclipRunnerToolAuthority["execute"]>[0]) => Promise<unknown>;
}) => Promise<{ url: string; secret: string; close(): Promise<void> }>;
const { startRunnerToolBridge } = await import(new URL("../../../../packages/paperclip-runner/src/drivers/runner-tool-bridge.ts", import.meta.url).href) as { startRunnerToolBridge: StartBridge };

describe("assignment through the runner HTTP bridge", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("assignment-http-");
    db = createDb(temporary.connectionString);
  });
  afterAll(async () => {
    await db?.$client.end();
    await temporary?.cleanup();
  });

  for (const tool of ["create_task", "reassign_task"] as const) {
    it.each(["outside", "ordinary"] as const)(`${tool}: %s assignee`, async kind => {
      const companyId = randomUUID(), agentId = randomUUID(), recipient = randomUUID();
      const issueId = randomUUID(), targetId = randomUUID(), runId = randomUUID();
      const allowed = randomUUID(), projectId = randomUUID();
      const userId = randomUUID(), now = new Date();
      await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
      await db.insert(companies).values({ id: companyId, name: "Assignment", issuePrefix: `A${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
      await db.insert(projects).values([{ id: allowed, companyId, name: "Reviews" }, { id: projectId, companyId, name: "Other" }]);
      await db.insert(agents).values([
        { id: agentId, companyId, name: "Manager", role: "ceo", status: "running", adapterType: "paperclip_runner" },
        { id: recipient, companyId, name: "Worker", role: "engineer", status: "running", adapterType: "paperclip_runner",
          runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } },
          permissions: kind === "ordinary" ? {} : { trustPreset: "low_trust_review", authorizationPolicy: {
            trustBoundary: { mode: "low_trust_review", companyId, projectIds: [allowed] },
          } } },
      ]);
      await db.insert(issues).values([
        { id: issueId, companyId, projectId, title: "Coordinate", status: "in_progress", assigneeAgentId: agentId },
        { id: targetId, companyId, projectId, title: "Existing", status: "todo", assigneeAgentId: agentId },
      ]);
      // Occupy the recipient's sole slot: admission is real, no provider starts.
      await db.insert(heartbeatRuns).values([
        { id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, contextSnapshot: { issueId } },
        { companyId, agentId: recipient, status: "running", startedAt: new Date() },
      ]);
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId, enqueueWakeup: heartbeatService(db).wakeup });
      const bridge = await startRunnerToolBridge({ tools: authority.definitions(), handler: call => authority.execute(call) });
      try {
        const args = { idempotencyKey: randomUUID(), assigneeActorId: recipient, ...(tool === "create_task" ? { title: "New task" }
          : { taskId: targetId, expectedStatusVersion: 0, expectedAssigneeActorId: agentId, reason: "Please continue" }) };
        const response = await fetch(bridge.url, { method: "POST", headers: {
          Authorization: `Bearer ${bridge.secret}`, "Content-Type": "application/json",
        }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: tool, arguments: args } }) });
        expect(response.status).toBe(200);
        const rpc = await response.json() as { result: { isError?: boolean; content: Array<{ text: string }> } };
        const text = rpc.result.content[0]!.text;
        const accepted = kind === "ordinary";
        expect.soft(Boolean(rpc.result.isError)).toBe(!accepted);
        if (accepted) expect(JSON.parse(text)).toMatchObject({ disposition: "applied" });
        else expect.soft(text).toContain(`The task was not ${tool === "create_task" ? "created" : "assigned"}.`);
        const tasks = await db.select().from(issues).where(eq(issues.companyId, companyId));
        expect.soft(tasks).toHaveLength(accepted && tool === "create_task" ? 3 : 2);
        const moved = accepted && tool === "reassign_task";
        expect.soft(tasks.find(t => t.id === targetId)?.assigneeAgentId).toBe(moved ? recipient : agentId);
        expect.soft(tasks.filter(t => t.assigneeAgentId === recipient)).toHaveLength(accepted ? 1 : 0);
        expect.soft(await db.select().from(issueComments).where(eq(issueComments.issueId, targetId))).toHaveLength(moved ? 1 : 0);
        expect.soft(await db.select().from(activityLog).where(and(eq(activityLog.entityId, targetId),
          eq(activityLog.action, "issue.reassigned")))).toHaveLength(moved ? 1 : 0);
        expect.soft(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, recipient))).toHaveLength(accepted ? 1 : 0);
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))).toHaveLength(accepted ? 3 : 2);
      } finally { await bridge.close(); }
    });
  }
});
