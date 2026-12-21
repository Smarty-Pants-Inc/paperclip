import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, authUsers, heartbeatRuns, issues } from "@paperclipai/db";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { leaveOutRefusedSelection, withholdAfterEnvironment } from "../services/withheld-answers.js";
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
      const issue = { id: issueId, identifier };
      expect(mask({ issue }).issue).toEqual(issue);
      expect(mask({ paperclipIssue: issue, paperclipWake: { issue }, paperclipWakePayload: { issue } }))
        .toEqual({ paperclipIssue: issue, paperclipWake: { issue }, paperclipWakePayload: { issue } });
      expect.soft(() => mask({ identifier })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
      expect.soft(() => mask({ issue: { ...issue, id: randomUUID() } })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
      expect.soft(() => mask({ metadata: { issue } })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
      expect.soft(() => mask({ questionId: identifier })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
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

  it.each(["initial", "after environment"])("leaves a shortened checkbox ID out of the rendered wake: %s", async pass => {
    const { db } = pg;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Choice");
    const agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Choice", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "on_demand", status: "running" });
    const value = `example-${randomUUID()}-end`;
    const fragment = value.slice(9, 21);
    const scope = { companyId, issueId, runId };
    const contextFor = (id: string) => ({ issueId, wakeReason: "issue_commented", checkboxSelection: {
      prompt: "Which plan?", selectedOptionIds: [id], selectedOptions: [{ id, label: "Choose the plan", description: null }],
    } });
    const inputs = [contextFor("plain-choice"), contextFor(fragment)];
    const build = (contextSnapshot: Record<string, unknown>) => buildPaperclipWakePayload({ db, ...scope, agentId, contextSnapshot });
    const early = pass === "after environment" ? await Promise.all(inputs.map(build)) : null;
    await createRunOutputSecretStore(db).registerAll(companyId, runId, [value]);
    const prompts = await Promise.all(inputs.map(async (context, index) => {
      if (!early) await leaveOutRefusedSelection(db, scope, context);
      const wake = early ? (await withholdAfterEnvironment(db, scope, { context, wakePayload: early[index], continuation: null })).wakePayload
        : await build(context);
      return renderPaperclipWakePrompt(wake);
    }));
    expect(prompts[0]).toContain("plain-choice");
    expect(prompts[1]?.includes(fragment)).toBe(false);
    expect(prompts[1]).not.toContain("Choose the plan");
  });
});
