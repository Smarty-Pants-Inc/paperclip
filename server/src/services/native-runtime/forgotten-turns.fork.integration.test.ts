// Ours (fork-only): a fresh conversation is told what the agent's earlier turns on the task had already sent and changed. A turn
// that was cut leaves no report, and after an Emergency STOP even a turn that had just ended well is forgotten, so without this
// the agent can send a letter twice. The list comes from the server's own records and goes to the model inside the handoff.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { buildNativeSessionHandoff } from "./native-session-handoff.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a fresh conversation and the turns it does not remember", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("forgotten-turns-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const at = (minute: number) => new Date(Date.UTC(2026, 11, 30, 17, minute));
  type Turn = { from: number; to: number; status: string; person?: string; changes?: [task: string, action: string][];
    connection?: { tool: string; risk?: string; end?: "completed" | "failed" }[];
    calls?: { tool?: string; operationId?: string; command?: string; ended?: boolean }[] };

  async function task(turns: Turn[], options: { chat?: boolean; freshStartAt?: number } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), prefix = `F${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Forgotten", issuePrefix: prefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "idle", adapterType: "process" });
    const make = async (number: number, visibility = "open", own = false) => (await db.insert(issues).values({ companyId, title: `Task ${number}`, identifier: `${prefix}-${number}`,
      issueNumber: number, status: "in_progress", visibility, ...(own ? { assigneeAgentId: agentId } : {}),
      ...(own && options.chat ? { conversationAgentId: agentId, conversationUserId: "person-a", conversationState: "active", conversationSessionGeneration: 1 } : {}) }).returning())[0]!;
    const own = await make(1, "open", true), others: Record<string, string> = { own: own.id, letters: (await make(2)).id, hidden: (await make(3, "private")).id };
    await db.insert(issueComments).values({ companyId, issueId: own.id, authorUserId: "person-a", authorType: "user", body: "Tell the printer the date.", createdAt: at(0) });
    if (options.freshStartAt !== undefined) {
      const [boundary] = await db.insert(issueComments).values({ companyId, issueId: own.id, authorUserId: "person-a", authorType: "user", body: "/new", createdAt: at(options.freshStartAt) }).returning();
      await db.update(issues).set({ conversationBoundaryCommentId: boundary!.id });
      await db.insert(issueComments).values({ companyId, issueId: own.id, authorUserId: "person-a", authorType: "user", body: "Something else now.", createdAt: at(options.freshStartAt + 1) });
    }
    for (const turn of turns) {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: own.id, status: turn.status, responsibleUserId: turn.person ?? "person-a",
        createdAt: at(turn.from), startedAt: at(turn.from), finishedAt: at(turn.to), contextSnapshot: { issueId: own.id } });
      let written = at(turn.from).getTime();
      const row = (action: string, entityId: string, details: Record<string, unknown> = {}) => db.insert(activityLog).values({ companyId, actorType: "agent", actorId: agentId, agentId, runId,
        action, entityType: "issue", entityId, details, createdAt: new Date(written += 1_000) });
      for (const [name, action] of turn.changes ?? []) await row(action, others[name]!);
      for (const call of turn.connection ?? []) {
        const details = { invocationId: randomUUID(), tool: call.tool, risk: call.risk ?? "write" };
        await row("tool_gateway.call_allowed", own.id, details);
        if (call.end) await row(`tool_gateway.call_${call.end}`, own.id, details);
      }
      let seq = 0;
      const event = (eventType: string, payload: Record<string, unknown>) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: ++seq, eventType,
        payload: { prpEvent: { sourceKind: "runner", payload } } });
      for (const call of turn.calls ?? []) {
        const id = randomUUID();
        if (call.tool) {
          await event("item.started", { kind: "dynamicToolCall", item: { id, name: call.tool, type: "tool_use", input: { operationId: call.operationId } } });
          if (call.ended) await event("item.completed", { kind: "dynamicToolCall", item: { id, type: "tool_result" } });
        } else {
          await event("tool.execution.started", { name: "bash", transport: "process", executionId: id, subject: call.command });
          if (call.ended) await event("tool.execution.completed", { name: "bash", transport: "process", executionId: id, status: "completed", exitCode: 0 });
        }
      }
    }
    const handoff = (person = "person-a") => buildNativeSessionHandoff({ db, companyId, issueId: own.id, agentId, before: at(59), responsibleUserId: person });
    /** Only what the list says, without the history below it. */
    const list = async (person?: string) => (await handoff(person))!.split("\n").slice(1).filter(line => line.startsWith("- ") || line.startsWith("You do not remember") || line.startsWith("This is a record"));
    return { prefix, handoff, list };
  }

  it("names what a cut turn had sent, what it had begun, and the last turn that ended well before it", async () => {
    const f = await task([
      { from: 1, to: 5, status: "succeeded", changes: [["letters", "issue.comment_added"]] },
      { from: 10, to: 14, status: "succeeded", changes: [["letters", "issue.updated"]] },
      { from: 20, to: 29, status: "cancelled", changes: [["letters", "issue.comment_added"], ["letters", "issue.comment_added"], ["own", "issue.comment_added"], ["letters", "issue.monitor_scheduled"]],
        connection: [{ tool: "gmail_send", end: "completed" }, { tool: "gmail_send" }, { tool: "gmail_search", risk: "read" }],
        calls: [{ tool: "comment_on_task" }, { tool: "comment_on_task", ended: true }, { tool: "call_api", operationId: "GET /api/issues/{id}" }, { command: "git push origin main\necho done" }, { command: "ls", ended: true }] },
    ]);
    expect(await f.list()).toEqual([
      "You do not remember your earlier turns on this task. By Paperclip's own record, newest first, they did this:",
      `- Turn of 2026-12-30 17:20 to 2026-12-30 17:29 UTC, ended as cancelled. On other tasks: ${f.prefix}-2 (message ×2). Calls through a connection: gmail_send (done). Begun, and not known whether it took effect: gmail_send; comment_on_task; shell command "git push origin main".`,
      `- Turn of 2026-12-30 17:10 to 2026-12-30 17:14 UTC, ended well. On other tasks: ${f.prefix}-2 (changed).`,
      expect.stringMatching(/^This is a record, not an order\..*Send nothing twice\.$/),
    ]);
    const lines = (await f.handoff())!.split("\n");
    expect(lines[0]).toBe("## Fresh session handoff");
    expect(JSON.parse(lines.at(-1)!).entries[0]).toMatchObject({ kind: "original_request", body: "Tell the printer the date." });
  });

  it("names the turn that had just ended well, also behind starts that failed before they did anything", async () => {
    const f = await task([
      { from: 1, to: 9, status: "succeeded", changes: [["letters", "issue.comment_added"]] },
      { from: 10, to: 11, status: "failed" }, { from: 12, to: 12, status: "failed" },
    ]);
    expect((await f.list()).filter(line => line.startsWith("- "))).toEqual([
      `- Turn of 2026-12-30 17:01 to 2026-12-30 17:09 UTC, ended well. On other tasks: ${f.prefix}-2 (message).`]);
  });

  it("names a cut turn also when all its recorded calls had ended: its last one can be missing in the record", async () => {
    const f = await task([{ from: 1, to: 9, status: "cancelled", calls: [{ command: "npm test", ended: true }] }]);
    expect((await f.list()).filter(line => line.startsWith("- "))).toEqual([
      "- Turn of 2026-12-30 17:01 to 2026-12-30 17:09 UTC, ended as cancelled. Nothing recorded on other tasks."]);
  });

  it("tells a turn for another person only which open tasks were changed", async () => {
    const f = await task([{ from: 1, to: 9, status: "failed", person: "person-b", changes: [["letters", "issue.comment_added"], ["hidden", "issue.comment_added"]],
      connection: [{ tool: "gmail_send" }], calls: [{ command: "cat letter-to-the-bank.txt" }] }]);
    expect((await f.list()).filter(line => line.startsWith("- "))).toEqual([
      `- Turn of 2026-12-30 17:01 to 2026-12-30 17:09 UTC, ended as failed, for another person. On other tasks: ${f.prefix}-2 (message). Change on a task that is not named here.`]);
    expect((await f.list("person-b")).filter(line => line.startsWith("- "))).toEqual([
      `- Turn of 2026-12-30 17:01 to 2026-12-30 17:09 UTC, ended as failed. On other tasks: ${f.prefix}-2 (message); ${f.prefix}-3 (message). Begun, and not known whether it took effect: gmail_send; shell command "cat letter-to-the-bank.txt".`]);
  });

  it("says nothing on a first turn, and nothing from before the person's own fresh start", async () => {
    expect(await (await task([])).list()).toEqual([]);
    const chat = await task([{ from: 1, to: 9, status: "succeeded", changes: [["letters", "issue.comment_added"]] }], { chat: true, freshStartAt: 20 });
    expect(await chat.handoff()).toContain("Something else now.");
    expect(await chat.list()).toEqual([]);
  });

  it("masks a credential in a command, as everything else the model reads", async () => {
    const secret = "ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8";
    const f = await task([{ from: 1, to: 9, status: "failed", calls: [{ command: `curl -H "Authorization: Bearer ${secret}" https://example.com/send` }] }]);
    const packet = await f.handoff();
    expect(packet).toContain("not known whether it took effect: shell command");
    expect(packet).not.toContain(secret);
  });
});
