// The queued run is already on disk. Exercise the real dispatch gate, including its locks and cancellation
// reason. The provider and the races at checkout are covered in chat-card-then-answer.fork.integration.test.ts.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issues, issueThreadInteractions, provisionProcessWorkClaims,
} from "@paperclipai/db";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { answersNotBrought } from "../services/answers-not-brought.fork.js";
import { returnStoppedWaitingTaskToTodo } from "../services/heartbeat/stopped-waiting-task.js";
import { personBlockMark, PERSON_BLOCKED_ACTION } from "../services/native-runtime/person-block.fork.js";
import { startsLikeMessage } from "../services/person-answer-start.fork.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("the run that brings a person's answer", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
  const earlier = new Date("2026-01-01T08:00:00Z"), change = new Date("2026-01-01T09:00:00Z"), later = new Date("2026-01-01T10:00:00Z");

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("person-answer-start-");
    db = createDb(temporary.connectionString);
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") await provisionProcessWorkClaims(db);
    await db.insert(authUsers).values({ id: userId, name: "Reader", email: "reader@example.test", createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: "Orchard", issuePrefix: "ORC", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ companyId, id: agentId, name: "Gardener", role: "engineer", status: "idle", adapterType: "process" });
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await temporary?.cleanup(); });

  async function task(status: string, options: {
    answer?: Date; message?: Date; carried?: Date; card?: "yes" | "no" | "tool" | "agent" | "external" | "withdrawn";
  } = {}) {
    const issueId = randomUUID(), interactionId = randomUUID();
    const scope = { companyId, issueId };
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, status, title: "Plant a tree", assigneeAgentId: agentId,
      responsibleUserId: userId, startedAt: earlier, blockedTransitionAt: status === "blocked" ? change : null }).returning();
    const confirmation = options.card === "yes" || options.card === "tool";
    const interactionKind = confirmation ? "request_confirmation" : options.card === "no" ? "request_checkbox_confirmation" : "ask_user_questions";
    const interactionStatus = confirmation ? "accepted" : options.card === "no" ? "rejected" : options.card === "withdrawn" ? "cancelled" : "answered";
    const byAgent = options.card === "agent" || options.card === "withdrawn";
    await db.insert(issueThreadInteractions).values({ ...scope, id: interactionId, kind: interactionKind, status: interactionStatus,
      createdByAgentId: agentId, resolvedByUserId: byAgent ? null : userId, resolvedByAgentId: byAgent ? agentId : null,
      resolvedAt: options.answer ?? earlier, createdAt: earlier,
      payload: confirmation ? { version: 1, prompt: "Plant it?", ...(options.card === "tool" ? { toolAction: {
        version: 1, actionRequestId: randomUUID(), invocationId: randomUUID(), toolName: "add", toolDisplayName: "Add",
        connectionId: null, applicationId: null, appDisplayName: null, risk: "write", previewMarkdown: "Add a tree",
        argumentsSummaryJson: "{}", argumentsHash: "example", expiresAt: null,
      } } : {}) } : options.card === "no" ? { version: 1, prompt: "Plant it?", options: [{ id: "oak", label: "Oak" }] }
        : { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", options: [{ id: "oak", label: "Oak" }] }] },
    });
    const message = async (createdAt: Date) => {
      const id = randomUUID();
      await db.insert(issueComments).values({ ...scope, id, authorType: "user", authorUserId: userId, body: "On the left.", createdAt });
      return id;
    };
    const context = { issueId, taskId: issueId, source: "issue.interaction.respond", wakeReason: "issue_commented", mutation: "interaction",
      interactionKind, interactionStatus, interactionId, externalChatContinuation: options.card === "external",
      wakeCommentIds: options.message ? [await message(options.message)] : [],
      carriedQuestionCommentIds: options.carried ? [await message(options.carried)] : [] };
    const log = (actorType: string, details: Record<string, unknown> = { status }, createdAt = change, action = "issue.updated") =>
      db.insert(activityLog).values({ companyId, entityType: "issue", entityId: issueId, actorType,
        actorId: actorType === "user" ? userId : actorType === "agent" ? agentId : "system", action, details, createdAt });
    const gate = async (reader = db) => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ ...scope, id: runId, agentId, status: "queued", invocationSource: "automation", contextSnapshot: context });
      const result = await createRunDispatch(reader).cancelStaleQueuedRun({ ...scope, runId, expectedStatus: "queued" });
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      expect(run!.status).toBe(result.outcome === "not_stale" ? "queued" : "cancelled");
      if (result.outcome === "cancelled") expect(run!.errorCode).toBe("issue_not_in_progress");
      return result.outcome;
    };
    return { ...scope, context, log, gate, state: { status, statusVersion: issue!.statusVersion } };
  }

  it.each(["in_progress", "in_review"])("leaves %s to the ordinary interaction rule", async status => {
    const f = await task(status);
    expect(await startsLikeMessage(db, f)).toBeNull();
    expect(await f.gate()).toBe("not_stale");
  });

  it.each(["only its creation is recorded", "a workspace rescue", "a server edit"])("starts an answer alone on a started task back on To do: %s", async cause => {
    const f = await task("todo");
    // As the routes write it: without a status.
    if (cause === "only its creation is recorded") await f.log("user", { title: "Plant a tree" }, earlier, "issue.created");
    if (cause === "a workspace rescue") await f.log("system", {}, change, "issue.workspace_recovered");
    if (cause === "a server edit") await f.log("system");
    expect(await f.gate()).toBe("not_stale");
    expect(await startsLikeMessage(db, f)).toEqual(f.state);
  });

  it("on To do without any entry an answer alone waits at once, and a message starts", async () => {
    for (const message of [undefined, earlier]) {
      const f = await task("todo", { message });
      // "release" would ask for another look later.
      expect(await startsLikeMessage(db, f, "release")).toEqual(message ? f.state : null);
      expect(await f.gate()).toBe(message ? "not_stale" : "cancelled");
    }
  });

  it("holds the answer behind a later Stop of a waiting run, then brings it once", async () => {
    const f = await task("in_progress");
    const run = { companyId, agentId, issueId: f.issueId, contextSnapshot: { issueId: f.issueId } };
    const [stopped] = await db.insert(heartbeatRuns).values({ ...run, status: "cancelled", finishedAt: new Date() }).returning();
    expect(await returnStoppedWaitingTaskToTodo(db, stopped!, { userId })).toEqual({ issueId: f.issueId });
    expect(await f.gate()).toBe("cancelled");
    const next = async () => {
      const [done] = await db.insert(heartbeatRuns).values({ ...run, status: "succeeded", finishedAt: new Date() }).returning();
      return (await answersNotBrought(db, { companyId, agentId, issueId: f.issueId, runId: done!.id })).cardIds;
    };
    expect(await next()).toEqual([f.context.interactionId]);
    expect(await next()).toEqual([]);
  });

  it("uses the person's Blocked, not the later publication of the same edit", async () => {
    const f = await task("blocked", { answer: later });
    await f.log("user", personBlockMark({ newBlockAt: change, standingBlockAt: change, awaitsTasks: false }), change, PERSON_BLOCKED_ACTION);
    await f.log("user", { status: "blocked" }, new Date());
    expect(await f.gate()).toBe("not_stale");
  });

  it("a person saying Blocked again overrides the old server block even before the ordinary edit appears", async () => {
    const f = await task("blocked", { answer: later, carried: earlier });
    await f.log("system", { toStatus: "blocked" });
    await f.log("user", personBlockMark({ newBlockAt: null, standingBlockAt: change, awaitsTasks: false }), new Date(), PERSON_BLOCKED_ACTION);
    expect(await f.gate()).toBe("cancelled");
  });

  it.each(["blocked", "backlog"])("starts from %s set by the server or an agent, even after the answer", async status => {
    for (const by of ["system", "agent"]) {
      const f = await task(status);
      await f.log(by, by === "system" ? { toStatus: status } : { status });
      expect(await f.gate()).toBe("not_stale");
      expect(await startsLikeMessage(db, f)).toEqual(f.state);
    }
  });

  it.each(["the row arrives", "the task closes"])("releases the task and reads it again after a missing Backlog entry: %s", async outcome => {
    const f = await task("backlog");
    const reader = createDb(temporary.connectionString, { maxConnections: 1 });
    try {
      const [connection] = await reader.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      let ended = false;
      const decision = f.gate(reader).finally(() => { ended = true; });
      // Wait for the log read outside the transaction, then take the task from another connection, without waiting.
      await expect.poll(async () => ended || (await db.execute(sql`select 1 from pg_stat_activity where pid = ${connection!.pid}
        and state = 'idle' and xact_start is null and query like '%activity_log%'`)).length > 0, { interval: 5, timeout: 5_000 }).toBe(true);
      expect(ended).toBe(false);
      await db.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update", { noWait: true });
        if (outcome === "the task closes") await tx.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
        await tx.insert(activityLog).values({ companyId, actorType: "system", actorId: "system", entityType: "issue",
          entityId: f.issueId, action: "issue.updated", details: { status: "backlog" } });
      });
      expect(await decision).toBe(outcome === "the row arrives" ? "not_stale" : "cancelled");
    } finally {
      await reader.$client.end({ timeout: 5 });
    }
  });

  it.each(["blocked", "backlog"])("if %s has no entry, only a held message can start, even with a future clock", async status => {
    for (const message of [undefined, earlier]) {
      const f = await task(status, { message });
      const future = new Date(Date.now() + 3_600_000);
      await db.update(issues).set({ updatedAt: future, blockedTransitionAt: status === "blocked" ? future : null }).where(eq(issues.id, f.issueId));
      expect(await f.gate()).toBe(message ? "not_stale" : "cancelled");
    }
  }, 20_000);

  it.each(["done", "cancelled"])("runs beside a task already %s for a message, never an answer alone", async status => {
    for (const message of [undefined, later]) {
      const f = await task(status, { answer: later, message });
      await f.log("user");
      expect(await f.gate()).toBe(message ? "not_stale" : "cancelled");
      expect(await startsLikeMessage(db, f)).toEqual(message ? f.state : null);
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe(status);
    }
  });

  it.each(["done", "cancelled"])("a person's later %s holds even over a message with the answer", async status => {
    const f = await task(status, { message: earlier });
    await f.log("user");
    expect(await f.gate()).toBe("cancelled");
  });

  it.each([
    ["answer after the edit", later, earlier, earlier, "not_stale"],
    ["queued message after the edit", earlier, later, earlier, "not_stale"],
    ["carried message after the edit", earlier, earlier, later, "not_stale"],
    ["edit after all three", earlier, earlier, earlier, "cancelled"],
  ] as const)("uses the latest of the person's words: %s", async (_order, answer, message, carried, verdict) => {
    const f = await task("backlog", { answer, message, carried });
    await f.log("user");
    expect(await f.gate()).toBe(verdict);
  });

  it.each(["yes", "no", "tool", "agent", "external"] as const)("checks what kind of answer actually waits: %s", async card => {
    const f = await task("backlog", { card });
    await f.log("system");
    expect(await f.gate()).toBe(card === "yes" || card === "no" ? "not_stale" : "cancelled");
  });

  it("the messages returned by a withdrawn card still count without a person's answer", async () => {
    const f = await task("backlog", { card: "withdrawn", message: later });
    await f.log("user");
    expect(await f.gate()).toBe("not_stale");
  });
});
