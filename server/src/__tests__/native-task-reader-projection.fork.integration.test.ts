// Fork guard: a plain message or task description must not disclose values registered for the run.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { continuationPromptOmissionNote } from "@paperclipai/adapter-utils/execution-continuation-bounds";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { PaperclipRunnerSemanticAuthority } from "../services/native-runtime/runner-semantic-authority.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { taskHistoryReadsForRun } from "../services/queued-comment-delivery.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const readers = ["tool", "semantic"] as const;
type Page = { contextDigest: string; jsonText: string; nextOffset: number | null; code?: string };

describeEmbeddedPostgres("native task reads use the registered-value projection", () => {
  const ctx = useEmbeddedPostgres("native-task-reader-projection-");

  async function seed(reader: typeof readers[number], padding = "") {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Read projection");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const binding = { companyId, agentId, issueId, runId };
    const toolValue = `tool-${randomUUID()}`, outputValue = `output-${randomUUID()}`;
    const text = `before ${toolValue} between ${outputValue} after`;
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Reader", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Check the task", description: padding + text,
      status: "in_progress", assigneeAgentId: agentId });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "on_demand", startedAt: new Date(), contextSnapshot: { issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const [comment] = await ctx.db.insert(issueComments).values({ companyId, issueId, body: text,
      authorType: "user", authorUserId: userId }).returning();
    const tool = new PaperclipRunnerToolAuthority(ctx.db, binding);
    const semantic = new PaperclipRunnerSemanticAuthority(ctx.db, binding);
    async function read(operationId: "get_task_context" | "get_task_history", input: Record<string, string | number> = {}) {
      const callId = randomUUID();
      if (reader === "tool") return tool.execute({ tool: operationId, callId, arguments: input });
      const result = await semantic.dispatch({ operationId, callId, input,
        correlation: { runId, normalizedSessionId: randomUUID(), turnId: "read", itemId: callId } });
      if (!result.ok) throw new Error("Semantic task read failed");
      return result.value;
    }
    const register = async () => {
      await createRunSecretRedactionRegistry(ctx.db).register(companyId, runId, toolValue);
      await createRunOutputSecretStore(ctx.db).registerAll(companyId, runId, [outputValue]);
    };
    const check = (result: unknown, visible: string) => {
      const serialized = JSON.stringify(result);
      return { tool: serialized.includes(toolValue), output: serialized.includes(outputValue),
        surrounding: ["before ", " between ", " after"].every(part => visible.includes(part)) };
    };
    const page = async (offset = 0, contextDigest?: string) => await read("get_task_context", {
      view: "full", offset, ...(contextDigest ? { contextDigest } : {}),
    }) as Page;
    return { ...binding, comment: comment!, text, read, page, register, check };
  }

  it.each(readers)("masks both registries in plain comment history (%s)", async reader => {
    const f = await seed(reader);
    await f.register();
    const history = await f.read("get_task_history") as { comments: Array<{ id: string; body: string }> };
    expect(history.comments.map(comment => comment.id)).toEqual([f.comment.id]);
    const [stored] = await ctx.db.select().from(issueComments).where(eq(issueComments.id, f.comment.id));
    expect(stored!.body === f.text).toBe(true);
    expect(await taskHistoryReadsForRun(ctx.db, f)).toMatchObject([{ commentId: f.comment.id, revision: f.comment.updatedAt }]);
    expect(f.check(history, history.comments[0]!.body)).toEqual({ tool: false, output: false, surrounding: true });
  }, 60_000);

  it("returns as many messages of the task history as an opening's omission note says it can", async () => {
    const f = await seed("tool");
    const at = Date.now();
    await ctx.db.insert(issueComments).values(Array.from({ length: 230 }, (_, index) => ({ companyId: f.companyId, issueId: f.issueId,
      body: `Message ${index}`, authorType: "user" as const, authorUserId: f.comment.authorUserId, createdAt: new Date(at + (index + 1) * 1_000) })));
    const note = continuationPromptOmissionNote({ messages: 31, clippedMessages: 0, oldestIncludedMessageId: null,
      completedActions: 0, completedActionResults: 0 });
    const said = Number(/get_task_history \(\D*(\d+)/.exec(note)?.[1]);
    const history = await f.read("get_task_history", { limit: 200 }) as { comments: Array<{ body: string }> };
    expect(history.comments.map(comment => comment.body)).toEqual(Array.from({ length: said }, (_, index) => `Message ${230 - said + index}`));
    // An older message is read on its own.
    expect(note).toContain(`"GET /api/issues/{id}/comments/{commentId}"`);
  }, 60_000);

  it.each(readers)("masks the description before the overview and full snapshot (%s)", async reader => {
    const f = await seed(reader);
    await f.register();
    const context = await f.read("get_task_context") as { activeTask: { description: string } };
    const page = await f.page();
    expect(page.nextOffset).toBeNull();
    const full = JSON.parse(page.jsonText);
    const [stored] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(stored!.description === f.text).toBe(true);
    const safe = { tool: false, output: false, surrounding: true };
    expect([f.check(context, context.activeTask.description), f.check(page, full.activeTask.description)]).toEqual([safe, safe]);
  }, 60_000);

  it.each(readers)("does not serve a stale page after a new registration (%s)", async reader => {
    const f = await seed(reader, "x".repeat(34_000));
    const first = await f.page();
    expect(first.nextOffset).not.toBeNull();
    await f.register();
    const stale = await f.page(first.nextOffset!, first.contextDigest);
    const fresh = await f.page();
    const last = await f.page(fresh.nextOffset!, fresh.contextDigest);
    const description = JSON.parse(fresh.jsonText + last.jsonText).activeTask.description;
    expect({ stale: stale.code, returnedOldText: Boolean(stale.jsonText), changed: fresh.contextDigest !== first.contextDigest,
      stable: last.contextDigest === fresh.contextDigest && last.nextOffset === null, ...f.check([fresh, last], description) })
      .toEqual({ stale: "paperclip_runner_context_changed", returnedOldText: false, changed: true, stable: true,
        tool: false, output: false, surrounding: true });
  }, 60_000);
});
