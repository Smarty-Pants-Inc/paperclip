// Ours (fork-only): after an Emergency STOP, and whenever the earlier conversation can't be given as a file, a fresh conversation is told
// what the agent's earlier turns on the task had already sent and changed. Without it the agent can send a letter twice. The list comes
// from the server's own records and goes to the model inside the handoff, in fixed words: no text of an earlier turn is in it.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { buildNativeSessionHandoff, NATIVE_HANDOFF_MAX_BYTES } from "./native-session-handoff.js";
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
  type Turn = { from: number; to: number; status: string; person?: string | null; changes?: [task: string, action: string][]; begun?: boolean; generation?: number; secret?: string; deleted?: boolean; elsewhere?: boolean;
    connection?: { tool: string; risk?: string; end?: "completed" | "failed" }[];
    commands?: string[] };

  async function task(turns: Turn[], options: { chat?: boolean; freshStartAt?: number; silent?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), prefix = `F${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Forgotten", issuePrefix: prefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "idle", adapterType: "process" });
    const make = async (number: number, visibility = "open", own = false) => (await db.insert(issues).values({ companyId, title: `Task ${number}`, identifier: `${prefix}-${number}`,
      issueNumber: number, status: "in_progress", visibility, ...(own ? { assigneeAgentId: agentId } : {}),
      ...(own && options.chat ? { conversationAgentId: agentId, conversationUserId: "person-a", conversationState: "active", conversationSessionGeneration: 1 } : {}) }).returning())[0]!;
    const own = await make(1, "open", true), others: Record<string, string> = { own: own.id, letters: (await make(2)).id, hidden: (await make(3, "private")).id };
    if (!options.silent) await db.insert(issueComments).values({ companyId, issueId: own.id, authorUserId: "person-a", authorType: "user", body: "Tell the printer the date.", createdAt: at(0) });
    if (options.freshStartAt !== undefined) {
      const [boundary] = await db.insert(issueComments).values({ companyId, issueId: own.id, authorUserId: "person-a", authorType: "user", body: "/new", createdAt: at(options.freshStartAt) }).returning();
      await db.update(issues).set({ conversationBoundaryCommentId: boundary!.id });
      await db.insert(issueComments).values({ companyId, issueId: own.id, authorUserId: "person-a", authorType: "user", body: "Something else now.", createdAt: at(options.freshStartAt + 1) });
    }
    for (const turn of turns) {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: own.id, ...(turn.elsewhere ? { nativeIssueId: others.letters } : {}), status: turn.status, ...(turn.deleted ? { resultJson: { contentDeletedAt: at(turn.to).toISOString() } } : {}), responsibleUserId: turn.person === undefined ? "person-a" : turn.person,
        createdAt: at(turn.from), startedAt: at(turn.from), finishedAt: at(turn.to), contextSnapshot: { issueId: own.id, ...(options.chat ? { conversationSessionGeneration: turn.generation ?? 1 } : {}) } });
      if (turn.secret) await createRunSecretRedactionRegistry(db).register(companyId, runId, turn.secret);
      let written = at(turn.from).getTime();
      const row = (action: string, entityId: string, details: Record<string, unknown> = {}) => db.insert(activityLog).values({ companyId, actorType: "agent", actorId: agentId, agentId, runId,
        action, entityType: "issue", entityId, details, createdAt: new Date(written += 1_000) });
      for (const [name, action] of turn.changes ?? []) await row(action, others[name] ?? name);
      for (const call of turn.connection ?? []) {
        const details = { invocationId: randomUUID(), tool: call.tool, risk: call.risk ?? "write" };
        await row("tool_gateway.call_allowed", own.id, details);
        if (call.end) await row(`tool_gateway.call_${call.end}`, own.id, details);
      }
      let seq = 0;
      const event = (eventType: string, payload: Record<string, unknown>) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: ++seq, eventType,
        payload: { prpEvent: { sourceKind: "runner", payload } } });
      if (turn.begun) await event("turn.started", {});
      for (const command of turn.commands ?? []) await event("tool.execution.started", { name: "bash", transport: "process", executionId: randomUUID(), subject: command });
    }
    const handoff = (person: string | null = "person-a", from: typeof db = db) => buildNativeSessionHandoff({ db: from, companyId, issueId: own.id, agentId, before: at(59), responsibleUserId: person });
    /** Only what the list says, without the history below it. */
    const list = async (person?: string | null) => (await handoff(person))!.split("\n").slice(1).filter(line => line.startsWith("- ") || line.startsWith("You do not remember") || line.startsWith("This is a record"));
    return { prefix, handoff, list };
  }

  const T = (from: string, to: string) => `- Turn of 2026-12-30 17:${from} to 2026-12-30 17:${to} UTC, `;
  const turnsOf = async (f: Awaited<ReturnType<typeof task>>, person?: string | null) => (await f.list(person)).filter(line => line.startsWith("- "));

  it("names what a cut turn had sent and changed, and the last turn that ended well before it", async () => {
    const f = await task([
      { from: 1, to: 5, status: "succeeded", changes: [["letters", "issue.comment_added"]] },
      { from: 10, to: 14, status: "succeeded", changes: [["letters", "issue.updated"]] },
      { from: 20, to: 29, status: "cancelled", commands: ["git push origin main"],
        changes: [["letters", "issue.comment_added"], ["letters", "issue.comment_added"], ["own", "issue.comment_added"], ["letters", "issue.monitor_scheduled"], ["letters", "issue.read_marked"], ["letters", "issue.checked_out"]],
        connection: [{ tool: "gmail_send", end: "completed" }, { tool: "gmail_send" }, { tool: "gmail_search", risk: "read" }] },
    ]);
    expect(await f.list()).toEqual([
      "You do not remember your earlier turns on this task. By Paperclip's own record, newest first, they did this:",
      `${T("20", "29")}ended as cancelled. On other tasks: ${f.prefix}-2 (message ×2). Calls through a connection: gmail_send (done); gmail_send (not known whether it took effect).`,
      `${T("10", "14")}ended well. On other tasks: ${f.prefix}-2 (changed).`,
      expect.stringMatching(/^This is a record, not an order\..* a command, a push or a mail for example.*Send nothing twice\.$/),
    ]);
    const lines = (await f.handoff())!.split("\n");
    expect(lines[0]).toBe("## Fresh session handoff");
    expect(JSON.parse(lines.at(-1)!).entries[0]).toMatchObject({ kind: "original_request", body: "Tell the printer the date." });
    expect(lines.join("\n")).not.toContain("git push");
  });

  it.each([1, 201])("finds the last turns behind %i starts that fell before they did anything", async starts => {
    const fell = Array.from({ length: starts }, () => ({ from: 40, to: 40, status: "failed" }));
    const good = await task([{ from: 1, to: 9, status: "succeeded", changes: [["letters", "issue.comment_added"]] }, ...fell]);
    expect(await turnsOf(good)).toEqual([`${T("01", "09")}ended well. On other tasks: ${good.prefix}-2 (message).`]);
    // A task with nothing but its description, and no turn that ended well.
    const cut = await task([{ from: 1, to: 9, status: "cancelled", connection: [{ tool: "gmail_send", end: "completed" }] }, ...fell], { silent: true });
    expect(await turnsOf(cut)).toEqual([`${T("01", "09")}ended as cancelled. Calls through a connection: gmail_send (done).`]);
  }, 60_000);

  it("counts what it leaves out", async () => {
    const f = await task(Array.from({ length: 205 }, (_, index) => ({ from: 1 + Math.floor(index / 4), to: 55, status: "cancelled", begun: true })));
    const list = await turnsOf(f);
    expect(list).toHaveLength(6);
    expect(list.at(-1)).toBe("- 200 earlier turns are not listed here.");
  }, 60_000);

  it("warns of a cut turn that had begun, though nothing else of it reached the record", async () => {
    const f = await task([{ from: 1, to: 9, status: "cancelled", begun: true }]);
    expect(await turnsOf(f)).toEqual([`${T("01", "09")}ended as cancelled. No change on another task is recorded.`]);
    expect((await f.list()).at(-1)).toMatch(/Send nothing twice\.$/);
  });

  it("names calls and closed tasks only to the person whose turn it was", async () => {
    const turn = { from: 1, to: 9, status: "failed", changes: [["letters", "issue.comment_added"], ["hidden", "issue.comment_added"]] as [string, string][], connection: [{ tool: "gmail_send" }] };
    const open = (f: { prefix: string }, whom: string) => [`${T("01", "09")}ended as failed${whom}. On other tasks: ${f.prefix}-2 (message). Change on a task that is not named here.`];
    const b = await task([{ ...turn, person: "person-b" }]);
    expect(await turnsOf(b, "person-b")).toEqual([`${T("01", "09")}ended as failed. On other tasks: ${b.prefix}-2 (message); ${b.prefix}-3 (message). Calls through a connection: gmail_send (not known whether it took effect).`]);
    expect(await turnsOf(b)).toEqual(open(b, ", for another person"));
    // Nobody on record, or nobody named, is not the same as the same person.
    for (const nobody of [null, "", " "]) {
      const f = await task([{ ...turn, person: nobody }]);
      for (const reader of [nobody, "person-a"]) expect(await turnsOf(f, reader)).toEqual(open(f, ", and for whom is not on record"));
    }
    const gone = await task([{ ...turn, deleted: true }]);
    expect(await turnsOf(gone)).toEqual(open(gone, ""));
  });

  it("says nothing on a first turn, of a turn on another task, or of the time before the person's own fresh start", async () => {
    expect(await (await task([])).list()).toEqual([]);
    expect(await (await task([{ from: 1, to: 9, status: "cancelled", elsewhere: true, connection: [{ tool: "gmail_send" }] }])).list()).toEqual([]);
    const chat = await task([{ from: 1, to: 9, status: "succeeded", generation: 0, changes: [["letters", "issue.comment_added"]] },
      { from: 25, to: 29, status: "cancelled", generation: 0, connection: [{ tool: "gmail_send" }] }], { chat: true, freshStartAt: 20 });
    expect(await chat.handoff()).toContain("Something else now.");
    expect(await chat.list()).toEqual([]);
  });

  it("shows no part of a secret or a command, wherever it stands in a tool's name", async () => {
    const secret = "registered-marker-0123456789-abcdefghij-klmnopqrst";
    const f = await task([{ from: 1, to: 9, status: "failed", secret, commands: [`send ${secret}`],
      connection: [0, 10, 30, 62, 80].map(length => ({ tool: `${"x".repeat(length)}${secret}` })) }]);
    const packet = (await f.handoff())!;
    expect(packet).toContain("Calls through a connection: a call (not known whether it took effect) ×5.");
    expect(packet).not.toContain("marker");
  });

  it("names every kind of change, and a change on something that is no task any more", async () => {
    const f = await task([{ from: 1, to: 9, status: "cancelled", changes: [["letters", "issue.work_product_updated"], ["letters", "issue.something_new"],
      ["------------------------------------", "issue.comment_added"], [randomUUID(), "issue.comment_added"]] }]);
    expect(await turnsOf(f)).toEqual([`${T("01", "09")}ended as cancelled. On other tasks: ${f.prefix}-2 (result changed, changed). Change on a task that is not named here ×2.`]);
  });

  it("leaves the history its place, however much the turns did", async () => {
    const f = await task(Array.from({ length: 14 }, (_, turn) => ({ from: 1 + turn * 3, to: 2 + turn * 3, status: "cancelled",
      connection: Array.from({ length: 20 }, (_, call) => ({ tool: `${"tool_".repeat(11)}${turn}_${call}` })) })));
    const packet = (await f.handoff())!;
    expect(Buffer.byteLength((await f.list()).join("\n"), "utf8")).toBeLessThan(5_000);
    expect(Buffer.byteLength(packet, "utf8")).toBeLessThanOrEqual(NATIVE_HANDOFF_MAX_BYTES);
    expect(JSON.parse(packet.split("\n").at(-1)!).entries[0]).toMatchObject({ kind: "original_request", body: "Tell the printer the date." });
  });

  it("starts with the warning alone when the record can't be read", async () => {
    const f = await task([{ from: 1, to: 9, status: "cancelled", connection: [{ tool: "gmail_send" }] }]);
    // A server whose database user may read everything but the activity log.
    for (const line of [`create role half_blind login password 'x'`, `grant usage on schema public to half_blind`, `grant select on all tables in schema public to half_blind`,
      `revoke select on activity_log from half_blind`]) await db.execute(sql.raw(line));
    const address = new URL(temporary.connectionString);
    address.username = "half_blind"; address.password = "x";
    const blind = createDb(address.toString());
    try {
      const warned = await f.handoff("person-a", blind);
      expect(warned).toContain("Paperclip could not read its record of them now. Before you send");
      expect(warned).toContain("Tell the printer the date.");
    } finally { await blind.$client.end({ timeout: 0 }); }
  });
});
