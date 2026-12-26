// test-budget:allow-standalone-db: fork-only caught RED for a stored comment whose post answers 500 when the activity snippet cuts an emoji in half; the owning route suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, boardEvents, issueComments, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// The activity entry of a comment keeps its first 120 UTF-16 code units. An emoji takes two, so the cut can keep half of
// one, and PostgreSQL's jsonb refuses that. The real server over HTTP, and a real PostgreSQL.
describe.skipIf(!recoveryPostgresSupport.supported)("a comment with an emoji across its 120th character", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const oldCrossProcess = process.env.PAPERCLIP_CROSS_PROCESS_WORK;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    // The API admits the wake. No controller or model runs in this test process.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    server = await startRunnerApiTestServer();
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
    if (oldCrossProcess === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = oldCrossProcess;
  });

  async function taskForAnotherAgent() {
    const f = await server.fixture({ conversation: true, disableWakeOnDemand: true });
    const assigneeId = randomUUID();
    const issueId = randomUUID();
    await server.db.insert(agents).values({
      id: assigneeId, companyId: f.companyId, name: "Task assignee", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", cwd: f.workspace },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, status: "active",
    });
    await server.db.insert(issues).values({
      id: issueId, companyId: f.companyId, issueNumber: 3, identifier: `C${f.companyId.replaceAll("-", "").slice(0, 8)}-3`,
      title: "Work assigned to another agent", status: "todo", assigneeAgentId: assigneeId, responsibleUserId: f.responsibleUserId,
    });
    const token = createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", f.runId, f.responsibleUserId);
    if (!token) throw new Error("Missing test agent identity");
    return { f, assigneeId, issueId, token };
  }

  async function send({ f, issueId, token }: Awaited<ReturnType<typeof taskForAnotherAgent>>, method: string, path: string, input: unknown) {
    const response = await fetch(`${server.apiUrl}/api/issues/${issueId}${path}`, {
      method,
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json", "X-Paperclip-Run-Id": f.runId },
      body: JSON.stringify(input),
    });
    return { status: response.status, answer: await response.text() };
  }

  const storedComments = (issueId: string) => server.db.select({ id: issueComments.id, body: issueComments.body })
    .from(issueComments).where(eq(issueComments.issueId, issueId));

  const cutEmoji = `${"a".repeat(119)}\u{1F600} and more`;
  const wholeEmoji = `${"a".repeat(118)}\u{1F600} and more`;

  it.each([
    { name: "posted", method: "POST", path: "/comments", input: { body: cutEmoji }, body: cutEmoji, snippet: "a".repeat(119) },
    { name: "posted with a request id", method: "POST", path: "/comments", input: { body: cutEmoji, clientRequestId: randomUUID() }, body: cutEmoji, snippet: "a".repeat(119) },
    { name: "sent with a change of the task", method: "PATCH", path: "", input: { comment: cutEmoji, priority: "high" }, body: cutEmoji, snippet: "a".repeat(119) },
    { name: "posted, with the emoji just before the cut (control)", method: "POST", path: "/comments", input: { body: wholeEmoji }, body: wholeEmoji, snippet: `${"a".repeat(118)}\u{1F600}` },
  ])("answers, is there once, is in the activity log and wakes the assignee: $name", async ({ method, path, input, body, snippet }) => {
    const target = await taskForAnotherAgent();
    const { assigneeId, issueId } = target;
    const { status, answer } = await send(target, method, path, input);
    const stored = await storedComments(issueId);
    const logged = await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.comment_added")));
    const wakes = () => server.db.select({ reason: agentWakeupRequests.reason, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, assigneeId));

    expect.soft(status, answer).toBe(method === "POST" ? 201 : 200);
    expect.soft(stored).toEqual([{ id: expect.any(String), body }]);
    expect.soft(logged.map(entry => entry.details)).toEqual([expect.objectContaining({ commentId: stored[0]?.id, bodySnippet: snippet })]);
    await expect.poll(wakes, { timeout: 10_000 }).toEqual([
      { reason: "issue_commented", payload: expect.objectContaining({ issueId, commentId: stored[0]?.id }) },
    ]);
  }, 60_000);

  // Unlike a stored comment, the update fields go straight from the request into the activity details.
  it("masks a token joined by removing half an emoji from the activity entry", async () => {
    const target = await taskForAnotherAgent();
    const description = `Example: gh\uD83Dp_${"a".repeat(36)}`;
    const { status, answer } = await send(target, "PATCH", "", { description, comment: cutEmoji });
    expect(status, answer).toBe(200);

    const logged = await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, target.issueId), eq(activityLog.action, "issue.updated")));
    expect(logged.map(entry => entry.details?.description)).toEqual(["Example: ***REDACTED***"]);
  }, 60_000);

  // A comment with labels goes into the board's event log too, with its first 4,000. Such a comment wakes nobody.
  it("answers and is there once when it has labels and an emoji across its 4,000th character", async () => {
    const target = await taskForAnotherAgent();
    const body = `${"a".repeat(3_999)}\u{1F600} and more`;
    const { status, answer } = await send(target, "POST", "/comments", { body, labels: { area: "chat" } });
    const events = await server.db.select({ payload: boardEvents.payload }).from(boardEvents)
      .where(and(eq(boardEvents.issueId, target.issueId), eq(boardEvents.eventType, "comment.posted")));

    expect.soft(status, answer).toBe(201);
    expect.soft(await storedComments(target.issueId)).toEqual([{ id: expect.any(String), body }]);
    expect(events).toEqual([{ payload: expect.objectContaining({ body: "a".repeat(3_999) }) }]);
  }, 60_000);
});
