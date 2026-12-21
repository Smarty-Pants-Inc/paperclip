import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, authUsers, heartbeatRuns, issues } from "@paperclipai/db";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { issueRoutes } from "../routes/issues.js";
import { onePasswordSecretValues } from "../services/connectors/onepassword/catalog.js";
import { heartbeatService } from "../services/heartbeat.js";
import { providerInputRedactor, PROVIDER_INPUT_ID_HOLDS_VALUE } from "../services/provider-input-redaction.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a task identifier in an earlier protected note", () => {
  const pg = useEmbeddedPostgres("task-identifier-note-");

  it.each([
    ["mentioned", "succeeded", "DEMO-10001"],
    ["unrelated", "succeeded", "DEMO-10002"],
    ["equal", "failed", "DEMO-10003"],
    ["contains", "failed", "DEMO-10004"],
    ["whole line", "failed", "DEMO-10005"],
  ] as const)("takes the next comment only if the ID contains no protected value: %s", async (shape, expected, identifier) => {
    const { db } = pg;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Task note");
    const agentId = randomUUID(), issueId = randomUUID(), earlier = randomUUID();
    const now = new Date(), before = new Date(now.getTime() - 120_000);
    await db.insert(authUsers).values({ id: userId, name: "Tester", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, identifier, title: "Continue the work", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(heartbeatRuns).values({ id: earlier, companyId, agentId, issueId, invocationSource: "on_demand",
      status: "succeeded", responsibleUserId: userId, contextSnapshot: { issueId }, createdAt: before, startedAt: before, finishedAt: before });

    // A synthetic item result. Pass it through the same selector and both stores as the tool gateway.
    const notes = shape === "mentioned" ? `Example note for ${identifier}`
      : shape === "unrelated" ? "Example note for a different task"
      : shape === "contains" ? identifier.slice(1)
      : shape === "whole line" ? `Example note\n${identifier}` : identifier;
    const values = onePasswordSecretValues("onepassword_get_item", { notes });
    expect(values).toHaveLength(1);
    await createRunSecretRedactionRegistry(db).registerToolValues(companyId, earlier, values);
    await createRunOutputSecretStore(db).registerAll(companyId, earlier, values);

    const mask = await providerInputRedactor(db, { companyId, issueId });
    expect(mask(notes)).toBe(REDACTED_EVENT_VALUE);
    if (shape === "mentioned") {
      expect(mask(identifier)).toBe(REDACTED_EVENT_VALUE);
      expect(() => mask({ metadata: { [identifier]: "name" } })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
      expect.soft(() => mask({ identifier })).not.toThrow();
    }
    const sent = await request(routeApp(db, actor, issueRoutes)).post(`/api/issues/${issueId}/comments`)
      .send({ body: "Please continue." }).expect(201);
    const read = async () => (await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, earlier),
    ))).find(row => row.contextSnapshot?.wakeCommentId === sent.body.id);
    await expect.poll(async () => (await read())?.finishedAt != null, { timeout: 15_000 }).toBe(true);
    await heartbeatService(db).drainActiveRunExecutions();
    const run = await read();
    expect({ status: run?.status, error: run?.error }).toEqual({ status: expected,
      error: expected === "failed" ? PROVIDER_INPUT_ID_HOLDS_VALUE : null });
    if (expected === "succeeded") expect((run?.contextSnapshot?.paperclipWake as { issue?: { identifier?: string } })?.issue?.identifier === identifier).toBe(true);
  }, 45_000);
});
