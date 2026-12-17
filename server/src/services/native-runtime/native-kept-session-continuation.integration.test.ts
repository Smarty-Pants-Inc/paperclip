import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issueComments, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// A KEPT native session already holds the task's history. Its next turn opens with only what the session lacks (the
// compact continuation), not the task's full bounded history again. Built here on the real path: the wake input the
// server builds from the task's rows, then the native input the Runner receives.
describe("the opening of a kept native session's next turn", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), owner = randomUUID();
  const previousRunId = randomUUID(), runId = randomUUID(), normalizedSessionId = randomUUID();
  const FULL_HISTORY = "FULL_BOUNDED_TASK_HISTORY ".repeat(4_000);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("native-kept-session-continuation-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Kept session", issuePrefix: "KPT" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", adapterType: "paperclip_runner" });
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function task() {
    const issueId = randomUUID();
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Bridge", description: "Keep the bridge running.",
      status: "in_progress", priority: "medium", assigneeAgentId: agentId }).returning();
    return issue!;
  }

  /** The native input of the kept session's next turn, from the wake the server builds for this context. */
  async function nextTurn(issue: Awaited<ReturnType<typeof task>>, contextSnapshot: Record<string, unknown>,
    newMessages: Array<{ id: string; body: string }>, extraWake: Record<string, unknown> = {}) {
    const messages = newMessages.map(message => ({ id: message.id, body: message.body, authorType: "user", authorId: owner,
      createdByRunId: null, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), deleted: false }));
    // On this line the wake input takes the continuation run preparation built from the run's context snapshot.
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: { issueId: issue.id, ...contextSnapshot,
      executionContinuation: { version: 1, objective: "Keep the bridge running.", messages,
        resumeDelta: { baseRunId: previousRunId, messages } } } });
    const taskShape = { id: issue.id, identifier: issue.identifier, title: issue.title, description: issue.description, workMode: "standard" };
    const input = buildNativeExecutionInput({
      companyId, runId, agentId, issue: taskShape,
      taskPrompt: FULL_HISTORY,
      resumedSession: true,
      previousTurn: { runId: previousRunId, task: taskShape },
      wakePayload: { ...(wake as Record<string, unknown>), ...extraWake },
      workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId,
      provider: "codex",
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Keep the bridge running.", criteria: [{ id: "objective", requirement: "Answer the wake" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    return { wake: wake as Record<string, unknown>, input };
  }
  const openingBytes = (input: { continuationPrompt?: string | null; task: { prompt: string } }) =>
    Buffer.byteLength(input.continuationPrompt ?? input.task.prompt, "utf8");

  it("opens with the compact continuation when a wake comment is longer than the wake input keeps", async () => {
    const issue = await task();
    const body = `Bridge post: ${"x".repeat(5_000)} END_OF_LONG_COMMENT`;
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner, body }).returning();
    const { wake, input } = await nextTurn(issue, { wakeReason: "issue_commented", wakeCommentIds: [comment!.id] },
      [{ id: comment!.id, body }]);
    // The wake input cut the comment (so the full wake framing asks for a fallback fetch).
    expect(wake.fallbackFetchNeeded).toBe(true);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    // The whole comment is in it: the continuation carries the comment's own row, not the cut wake copy.
    expect(input.continuationPrompt).toContain("END_OF_LONG_COMMENT");
    expect(input.continuationPrompt).not.toContain("FULL_BOUNDED_TASK_HISTORY");
    console.info(`opening bytes, long comment: ${openingBytes(input)} (full bootstrap ${Buffer.byteLength(input.task.prompt, "utf8")})`);
  }, 60_000);

  it("opens with the compact continuation carrying a monitor-due wake's own framing", async () => {
    const issue = await task();
    const { input } = await nextTurn(issue, { wakeReason: "issue_monitor_due", source: "issue.monitor",
      nextCheckAt: new Date().toISOString(), monitorNotes: "Check the bridge's last heartbeat." }, []);
    expect(input.continuationPrompt, "the compact continuation").toEqual(expect.any(String));
    const opening = JSON.parse(input.continuationPrompt!) as Record<string, unknown>;
    expect(opening.wake).toMatchObject({ reason: "issue_monitor_due" });
    expect(input.continuationPrompt).not.toContain("FULL_BOUNDED_TASK_HISTORY");
    console.info(`opening bytes, monitor due: ${openingBytes(input)} (full bootstrap ${Buffer.byteLength(input.task.prompt, "utf8")})`);
  }, 60_000);

  // Paths that need the full framing for a reason keep it.
  it.each([
    ["an agent-instructions update", { agentInstructionsUpdate: "Your instructions changed." }],
    ["a recovery wake", { recovery: { cause: "process_lost", attemptCount: 1 } }],
  ])("keeps the full framing for %s", async (_label, extraWake) => {
    const issue = await task();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: owner,
      body: "Short follow-up." }).returning();
    const { input } = await nextTurn(issue, { wakeReason: "issue_commented", wakeCommentIds: [comment!.id] },
      [{ id: comment!.id, body: "Short follow-up." }], extraWake);
    expect(input.continuationPrompt).toBeNull();
  }, 60_000);
});
