// Fork: another run of a chat's agent, or another agent, writes into the chat between two turns, and the person answers that message in two words.
// The chat's next turn must open with the message, whole, with who wrote it and from which task, before the person's words; the turn after it must not get
// it again. Real PostgreSQL, routes, heartbeat, executor and steering; only the provider session is a stand-in (chat-card-turns.fork.ts).
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { sendAgentChatMessage } from "../services/agent-chat-messages.js";
import { issueService } from "../services/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { chatCardTurns } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

// The routes start runs with a run service of their own. It gets the same stand-in for the provider session as the test's own service.
type Service = typeof import("../services/heartbeat.js");
type Backend = NonNullable<import("../services/heartbeat.js").HeartbeatServiceOptions["nativeSessionBackendFactory"]>;
const standIn = vi.hoisted(() => ({ backend: undefined as unknown, lost: false, opening: undefined as (() => Promise<void>) | undefined }));
vi.mock("../services/heartbeat.js", async load => {
  const real = await load<Service>();
  return { ...real, heartbeatService: ((db, options = {}) => {
    standIn.backend = options.nativeSessionBackendFactory ?? standIn.backend;
    return real.heartbeatService(db, { ...options, nativeSessionBackendFactory: (...input) => {
      const backend = (standIn.backend as Backend)(...input);
      return { ...backend, openSession: async options => { await standIn.opening?.(); return backend.openSession(options); },
        // The provider says for certain that it has lost the saved conversation: the Runner begins a new one in the same run.
        recoverSession: async (...state) => standIn.lost ? { recovered: false, reason: "provider_state_incompatible", failureClass: "provider_state_incompatible", resumeStateUnavailable: true } : backend.recoverSession!(...state) };
    } });
  }) as Service["heartbeatService"] };
});

const PERSON = "chat-person"; // as chat-card-turns.fork.ts names whoever writes there
const QUESTION = "Three answers are open: the fence, the gate and the shed.\n\n```\nfence: green\n```\n\nIf you agree with all my picks, write \"agree for all\".";

describeEmbeddedPostgres("what others wrote in a chat between two of its turns", () => {
  const t = chatCardTurns();
  const occurrences = (text: string, part: string) => text.split(JSON.stringify(part).slice(1, -1)).length - 1;
  /** The prompt of one turn, as the provider got it. */
  const prompt = (turn: { opening: string }) => String((JSON.parse(turn.opening) as { task?: { prompt?: string } }).task?.prompt ?? "");

  /** A run of this agent, or of another one, at work on a task of its own. */
  async function atWork(f: { companyId: string }, agentId: string, title: string) {
    const db = t.db(), runId = randomUUID(), identifier = `GDN-${Math.floor(Math.random() * 1e6)}`;
    const [task] = await db.insert(issues).values({ companyId: f.companyId, title, identifier, status: "in_progress", assigneeAgentId: agentId, responsibleUserId: PERSON }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date(),
      issueId: task!.id, nativeIssueId: task!.id, responsibleUserId: PERSON, contextSnapshot: { issueId: task!.id, taskId: task!.id } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, task!.id));
    return { runId, identifier, taskId: task!.id, over: async () => {
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null, status: "done" }).where(eq(issues.id, task!.id));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    } };
  }
  /** The agent's own tool for writing to its person from a task. */
  async function fromAnotherRun(f: { companyId: string; agentId: string }, body: string) {
    const work = await atWork(f, f.agentId, "Collect the open answers");
    const receipt = await sendAgentChatMessage(t.db(), { companyId: f.companyId, agentId: f.agentId, runId: work.runId }, { body, idempotencyKey: randomUUID() });
    await work.over();
    return { commentId: receipt!.commentId, identifier: work.identifier };
  }
  /** Another agent's comment in this chat, saved as its route saves it. It starts no turn here. */
  async function fromAnotherAgent(f: { companyId: string; issueId: string }, body: string) {
    const db = t.db(), agentId = randomUUID(), name = `Neighbour ${agentId.slice(0, 6)}`;
    await db.insert(agents).values({ id: agentId, companyId: f.companyId, name, role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const work = await atWork(f, agentId, "Look at the fence");
    const comment = await issueService(db).addComment(f.issueId, body, { agentId, runId: work.runId });
    await work.over();
    return { commentId: comment.id, identifier: work.identifier, name };
  }

  it("the person answers another run's question in two words: the turn has the question before them, whole and with its task, and the next turn doesn't get it again", async () => {
    const f = await t.chat();
    t.play(async turn => { await turn.final(`Answer ${turn.number}.`); });
    await f.send("Good morning.");
    await f.settled();
    const own = await fromAnotherRun(f, QUESTION);
    const other = await fromAnotherAgent(f, "The fence is rotten at the back. I'd take it down.");
    await f.send("agree for all");
    await f.settled();
    const second = prompt(t.turns()[1]!);
    expect({ runs: t.turns().length, question: second.includes(QUESTION), from: second.includes(own.identifier), other: second.includes("The fence is rotten at the back. I'd take it down."),
      otherNamed: second.includes(other.name) && second.includes(other.identifier), own: second.includes("Good morning.") || second.includes("Answer 1.") }, second.slice(0, 6_000))
      .toEqual({ runs: 2, question: true, from: true, other: true, otherNamed: true, own: false });
    expect(second.indexOf(QUESTION)).toBeLessThan(second.indexOf("The fence is rotten"));
    expect(second.indexOf("The fence is rotten")).toBeLessThan(second.indexOf("agree for all", second.indexOf("The fence is rotten")));
    await f.send("And the shed?");
    await f.settled();
    const third = t.turns()[2]!.opening;
    expect({ question: occurrences(third, "Three answers are open"), other: occurrences(third, "The fence is rotten") }).toEqual({ question: 0, other: 0 });
  }, 120_000);

  it("a message that another run writes while a turn is at work comes with the next turn", async () => {
    const f = await t.chat(), written = Promise.withResolvers<void>();
    t.play(async turn => { if (turn.number === 1) await written.promise; await turn.final(`Answer ${turn.number}.`); });
    try {
      await f.send("Good morning.");
      await waitForCondition("the first turn to be at work", async () => t.turns().length === 1, 40_000);
      await fromAnotherRun(f, QUESTION);
    } finally { written.resolve(); }
    await f.settled();
    await f.send("agree for all");
    await f.settled();
    expect({ first: occurrences(t.turns()[0]!.opening, "Three answers are open"), second: occurrences(t.turns()[1]!.opening, "Three answers are open") }).toEqual({ first: 0, second: 1 });
  }, 120_000);

  it("the person's answer is put into a running turn: it brings the question that another run asked since the turn began, once", async () => {
    const f = await t.chat(), read: string[] = [];
    t.play(async turn => { if (turn.number === 1) { read.push(await turn.read()); read.push(await turn.read()); } await turn.final(`Answer ${turn.number}.`); });
    await f.send("Good morning.");
    await waitForCondition("the first turn to be at work", async () => t.turns().length === 1, 40_000);
    const own = await fromAnotherRun(f, QUESTION);
    await f.sendInto("agree for all");
    await waitForCondition("the answer to be read", async () => read.length === 1, 40_000);
    await f.sendInto("And the shed?");
    await f.settled();
    await f.send("Thanks.");
    await f.settled();
    expect({ words: read[0]!.startsWith("agree for all"), question: read[0]!.includes(QUESTION), from: read[0]!.includes(own.identifier), again: read[1]!.includes("Three answers are open"),
      next: occurrences(t.turns()[1]!.opening, "Three answers are open") }, JSON.stringify(read)).toEqual({ words: true, question: true, from: true, again: false, next: 0 });
  }, 120_000);

  it.each(["before", "after"] as const)("another agent writes %s the person while a turn is at work: each message has its turn, and the person's turn knows the agent's", async when => {
    const f = await t.chat(), db = t.db(), written = Promise.withResolvers<void>(), agentId = randomUUID(), words = "The fence is rotten at the back. I'd take it down.";
    await db.insert(agents).values({ id: agentId, companyId: f.companyId, name: "Neighbour", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const work = await atWork(f, agentId, "Look at the fence");
    t.play(async turn => { if (turn.number === 1) await written.promise; await turn.final(`Answer ${turn.number}.`); });
    try {
      await f.send("Good morning.");
      await waitForCondition("the first turn to be at work", async () => t.turns().length === 1, 40_000);
      const app = express();
      app.use(express.json(), (req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "agent", agentId, companyId: f.companyId, runId: work.runId, source: "agent_jwt", onBehalfOfUserId: PERSON,
        onBehalfOfMemberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }] }; next(); });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), errorHandler);
      if (when === "after") await f.send("Do what the neighbour says.");
      const posted = await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body: words });
      expect(posted.status, JSON.stringify(posted.body)).toBe(201);
      if (when === "before") await f.send("Do what the neighbour says.");
    } finally { written.resolve(); }
    await f.ended();
    await waitForCondition("every message to be heard", async () => !(await f.waiting()), 40_000);
    await f.ended();
    const turns = t.turns().slice(1).map(turn => {
      const [before, wake] = prompt(turn).split("## Paperclip Wake Payload") as [string, string];
      return { opensWith: wake.includes(words) ? "the agent's" : "the person's", toldBefore: before.includes(words), leavesTheReply: before.includes("it gets a turn of its own after this one") };
    });
    // Either can come first. The person's turn is told of the agent's message, unless the conversation had it as an opening before.
    const agentFirst = turns[0]?.opensWith === "the agent's";
    expect(turns).toEqual(agentFirst ? [{ opensWith: "the agent's", toldBefore: false, leavesTheReply: false }, { opensWith: "the person's", toldBefore: false, leavesTheReply: false }]
      : [{ opensWith: "the person's", toldBefore: true, leavesTheReply: true }, { opensWith: "the agent's", toldBefore: false, leavesTheReply: false }]);
    if (when === "after") expect(agentFirst).toBe(false);
    await work.over();
  }, 120_000);

  it("a turn that broke off before it was done hands its messages on: the next one has them again", async () => {
    const f = await t.chat();
    let broken = false;
    t.play(async turn => { if (turn.number === 2 && !broken) { broken = true; throw new Error("the program broke"); } await turn.final(`Answer ${turn.number}.`); });
    await f.send("Good morning.");
    await f.settled();
    await fromAnotherRun(f, QUESTION);
    await f.send("agree for all");
    await f.ended();
    if (t.turns().length === 2) { await f.send("Are you there?"); await f.ended(); }
    const last = t.turns().at(-1)!.opening;
    expect({ turns: t.turns().length > 2, question: occurrences(last, "Three answers are open") > 0 }, await f.dump()).toEqual({ turns: true, question: true });
  }, 120_000);

  /** Another account, folder or person ends a conversation so: the chat's saved session is gone. */
  const endConversation = (f: { agentId: string }) => t.db().execute(sql`delete from agent_task_sessions where agent_id = ${f.agentId}::uuid`);
  const answering = () => t.play(async turn => { await turn.final(`Answer ${turn.number}.`); });
  const counts = (part: string) => t.turns().map(turn => occurrences(turn.opening, part));

  it("a new conversation has them whole as well, with their writers, and not a second time in its history", async () => {
    const f = await t.chat();
    answering();
    await f.send("Good morning.");
    await f.settled();
    // Longer than an entry of the history may be, with the choice in its middle.
    const long = `Please choose.\n${"The fence, the gate and the shed. ".repeat(90)}\nThe choice: paint the gate green.\n${"Take your time with it. ".repeat(130)}`;
    const own = await fromAnotherRun(f, long), other = await fromAnotherAgent(f, "The fence is rotten at the back.");
    await endConversation(f);
    await f.send("agree for all");
    await f.settled();
    const second = prompt(t.turns()[1]!);
    expect({ whole: second.includes(long.trim()), choice: counts("The choice: paint the gate green."), other: counts("The fence is rotten at the back."),
      named: [own.identifier, other.identifier, other.name].map(name => second.includes(name)) }).toEqual({ whole: true, choice: [0, 1], other: [0, 1], named: [true, true, true] });
    await f.send("And the shed?");
    await f.settled();
    expect({ choice: counts("The choice: paint the gate green."), other: counts("The fence is rotten at the back.") }).toEqual({ choice: [0, 1, 0], other: [0, 1, 0] });
    // The person answers only now, and the conversation has changed again: what the chat's last turn had found new is whole there, too.
    await fromAnotherRun(f, `${long} Once more.`);
    await f.send("Later.");
    await f.settled();
    await endConversation(f);
    await f.send("agree for all, as I said");
    await f.settled();
    expect(prompt(t.turns()[4]!)).toContain(`${long} Once more.`);
  }, 120_000);

  const CHOICE = "The choice: paint the gate green.";
  const LONG = `Please choose.\n${"The fence, the gate and the shed. ".repeat(90)}\n${CHOICE}\n${"Take your time with it. ".repeat(130)}`;
  /** A message whose transaction begins now and is saved only when it is told to. */
  async function savedLate(f: { companyId: string; agentId: string; issueId: string }, body: string) {
    const work = await atWork(f, f.agentId, "Take long");
    await work.over();
    const begun = Promise.withResolvers<void>(), save = Promise.withResolvers<void>();
    const saving = t.db().transaction(async tx => {
      await tx.execute(sql`select now()`);
      begun.resolve(); await save.promise;
      await tx.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId, createdByRunId: work.runId, body });
    });
    await begun.promise;
    return async () => { save.resolve(); await saving; };
  }

  it("the Runner finds the saved conversation lost and begins a new one in the same run: what the last turn found new is whole there, and what the prompt tells comes once", async () => {
    const f = await t.chat(), db = t.db();
    await db.update(agents).set({ adapterConfig: { provider: "codex", lifecycleMode: "per_turn" } }).where(eq(agents.id, f.agentId));
    answering();
    await f.send("Good morning.");
    await f.settled();
    await fromAnotherRun(f, LONG);
    await f.send("I need time.");
    await f.settled();
    await fromAnotherRun(f, "A short note.");
    standIn.lost = true;
    try { await f.send("agree for all"); await f.settled(); } finally { standIn.lost = false; }
    await f.send("And now?");
    await f.settled();
    expect({ choice: counts(CHOICE), note: counts("A short note."), whole: prompt(t.turns()[2]!).includes(LONG.trim()), history: prompt(t.turns()[2]!).includes("Fresh session handoff") })
      .toEqual({ choice: [0, 1, 1, 0], note: [0, 0, 1, 0], whole: true, history: true });
  }, 120_000);

  it("a question that is written behind a waiting /new belongs to the new conversation, whole", async () => {
    const f = await t.chat(), db = t.db(), goOn = Promise.withResolvers<void>();
    t.play(async turn => { if (turn.number === 1) await goOn.promise; await turn.final(`Answer ${turn.number}.`); });
    try {
      await f.send("Good morning.");
      await waitForCondition("the first turn to be at work", async () => t.turns().length === 1, 40_000);
      await fromAnotherRun(f, "Written before the command.");
      await f.send("/new");
      await fromAnotherRun(f, LONG);
    } finally { goOn.resolve(); }
    await waitForCondition("the new session", async () => (await db.select({ generation: issues.conversationSessionGeneration }).from(issues).where(eq(issues.id, f.issueId)))[0]!.generation === 1, 40_000);
    await f.settled();
    for (const words of ["agree for all", "And now?"]) { await f.send(words); await f.settled(); }
    expect({ choice: counts(CHOICE), before: counts("Written before the command.") }).toEqual({ choice: [0, 1, 0], before: [0, 0, 0] });
  }, 120_000);

  it.each(["Compact now", "a start that fell"] as const)("%s is no turn: a new conversation after it still has the last turn's question whole", async what => {
    const f = await t.chat(), db = t.db();
    answering();
    await f.send("Good morning.");
    await f.settled();
    await fromAnotherRun(f, LONG);
    await f.send("I need time.");
    await f.settled();
    await fromAnotherRun(f, "A short note.");
    // As such a run leaves its row: with a record of its own, and without a turn that had a text.
    const [last] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turns()[1]!.runId)), id = randomUUID();
    const { at, ids } = (last!.contextSnapshot as { chatMessagesTold: { at: string; ids: string[] } }).chatMessagesTold;
    await db.insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, nativeIssueId: f.issueId, invocationSource: "on_demand", responsibleUserId: PERSON,
      status: what === "Compact now" ? "succeeded" : "failed", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId, conversationMode: true, conversationSessionGeneration: 0,
        ...(what === "Compact now" ? { contextCompactionRequestId: randomUUID() } : {}), chatMessagesTold: { at, ids, runId: id, shown: [], before: { at, ids } } } });
    if (what === "Compact now") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: id, agentId: f.agentId, seq: 1, eventType: "turn.completed", payload: {} });
    await endConversation(f);
    await f.send("agree for all");
    await f.ended();
    expect({ choice: counts(CHOICE), note: counts("A short note.") }).toEqual({ choice: [0, 1, 1], note: [0, 0, 1] });
  }, 120_000);

  it("a message that is saved late is told once: across an update of the server, behind many known ones, and between the opening and the history", async () => {
    const f = await t.chat(), db = t.db();
    answering();
    const early = await savedLate(f, "Saved while the first turn opens.");
    standIn.opening = early;
    try { await f.send("Good morning."); await f.settled(); } finally { standIn.opening = undefined; }
    const late = await savedLate(f, "Saved after the turn, before the update.");
    await f.send("And now?");
    await f.settled();
    await late();
    await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot - 'chatMessagesTold' where agent_id = ${f.agentId}::uuid`);
    await f.send("And then?");
    await f.settled();
    const behind = await savedLate(f, "Saved behind many.");
    const work = await atWork(f, f.agentId, "Write a lot");
    await work.over();
    for (const words of ["One.", "Two."]) {
      await db.insert(issueComments).values(Array.from({ length: 51 }, (_, index) => ({ companyId: f.companyId, issueId: f.issueId, authorType: "agent" as const, authorAgentId: f.agentId, createdByRunId: work.runId, body: `Note ${words} ${index}` })));
      await f.send(words);
      await f.settled();
    }
    await behind();
    for (const words of ["Three.", "Four."]) { await f.send(words); await f.settled(); }
    expect({ early: counts("Saved while the first turn opens."), late: counts("Saved after the turn, before the update."), behind: counts("Saved behind many."), many: counts("Note One. 50") })
      .toEqual({ early: [1, 0, 0, 0, 0, 0, 0], late: [0, 0, 1, 0, 0, 0, 0], behind: [0, 0, 0, 0, 0, 1, 0], many: [0, 0, 0, 1, 0, 0, 0] });
  }, 180_000);

  it("messages of the same millisecond as the person's words are all told, once, wherever their numbers sort", async () => {
    const f = await t.chat(), db = t.db(), at = new Date();
    answering();
    const [first, opening, last] = [randomUUID(), randomUUID(), randomUUID()].sort() as [string, string, string];
    const work = await atWork(f, f.agentId, "Collect the open answers");
    const base = { companyId: f.companyId, issueId: f.issueId, createdAt: at, updatedAt: at };
    await db.insert(issueComments).values([{ ...base, id: first, authorType: "agent", authorAgentId: f.agentId, createdByRunId: work.runId, body: "Sorts before." },
      { ...base, id: last, authorType: "agent", authorAgentId: f.agentId, createdByRunId: work.runId, body: "Sorts behind." },
      { ...base, id: opening, authorType: "user", authorUserId: PERSON, body: "Good morning." }]);
    await work.over();
    await t.heartbeat().wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: PERSON,
      idempotencyKey: `conversation-comment:${opening}`, payload: { issueId: f.issueId, commentId: opening },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, taskKey: f.issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: opening, wakeCommentId: opening } });
    await f.settled();
    await f.send("And now?");
    await f.settled();
    expect({ before: counts("Sorts before."), behind: counts("Sorts behind.") }).toEqual({ before: [1, 0], behind: [1, 0] });
  }, 120_000);

  it("after an update of the server, what the conversation has in its history doesn't come again", async () => {
    const f = await t.chat(), db = t.db();
    answering();
    await fromAnotherRun(f, "Written before the update.");
    await f.send("Good morning.");
    await f.settled();
    // A server from before this change leaves no record.
    await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot - 'chatMessagesTold' where agent_id = ${f.agentId}::uuid`);
    await fromAnotherRun(f, "Written after the update.");
    for (const words of ["And now?", "And then?"]) { await f.send(words); await f.settled(); }
    expect({ before: counts("Written before the update."), after: counts("Written after the update.") }).toEqual({ before: [1, 0, 0], after: [0, 1, 0] });
  }, 120_000);

  it("the number of a task that has become private since is not named, in a kept and in a new conversation", async () => {
    const f = await t.chat(), db = t.db();
    answering();
    await f.send("Good morning.");
    await f.settled();
    for (const end of [false, true]) {
      const own = await fromAnotherRun(f, `From a task that closes its door (${end ? "new" : "kept"}).`);
      const [task] = await db.select({ id: issues.id }).from(issues).where(eq(issues.identifier, own.identifier));
      await issueService(db).update(task!.id, { visibility: "private" } as never);
      expect((await db.select({ visibility: issues.visibility }).from(issues).where(eq(issues.id, task!.id)))[0]!.visibility).toBe("private");
      if (end) await endConversation(f);
      await f.send("agree for all");
      await f.settled();
      const opening = t.turns().at(-1)!.opening;
      expect({ words: occurrences(opening, `From a task that closes its door (${end ? "new" : "kept"}).`), number: opening.includes(own.identifier) }).toEqual({ words: 1, number: false });
    }
  }, 120_000);

  it("after /new, what was written before it stays behind", async () => {
    const f = await t.chat(), db = t.db();
    t.play(async turn => { await turn.final(`Answer ${turn.number}.`); });
    await f.send("Good morning.");
    await f.settled();
    await fromAnotherRun(f, QUESTION);
    await f.send("/new");
    await waitForCondition("the new session", async () => (await db.select({ generation: issues.conversationSessionGeneration }).from(issues).where(eq(issues.id, f.issueId)))[0]!.generation === 1, 40_000);
    await f.settled();
    await f.send("Good evening.");
    await f.settled();
    expect(occurrences(t.turns().at(-1)!.opening, "Three answers are open")).toBe(0);
    expect((await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.body, QUESTION)))).length).toBe(1);
  }, 120_000);
});
