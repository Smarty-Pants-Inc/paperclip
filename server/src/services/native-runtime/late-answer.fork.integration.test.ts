// Fork: a turn ends well and its files can't be copied back. Its answer goes on the task when the first copy has failed, once, whatever
// becomes of the files. Real queue, worker, PostgreSQL, executor and Runner, and real boxes; the sandbox provider is a stand-in at its
// plug-in's RPC edge and refuses the copies, and the model is scripted.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, issueComments, issueThreadInteractions, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { instanceSettingsService } from "../instance-settings.js";
import { issueService } from "../issues.js";
import { nativeResponsePresentationWork } from "./native-response-presentation-work.js";

const CLOSING = "April is right, and May has one gap.", SUMMARY = "Checked.";

describeEmbeddedPostgres("the answer of a turn whose files can't be copied back", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, peer: string, opened: string[];
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    opened = [];
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    peer = randomUUID();
    await t.db.insert(agents).values({ ...agent!, id: peer, name: "Another agent" });
  });
  afterEach(async () => { await t?.close(); });

  /**
   * The first turn is saved. After that the provider refuses the folder's copies until `failing` tries of the server have failed; one try
   * asks several times. `before` is called once before each try, with the number of tries that have failed so far.
   */
  async function start(failing: number, before: (failed: number) => unknown = () => undefined) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    opened = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(comment => comment.id);
    const [box] = t.boxes.keys();
    t.provider.reopenRecordedFolder = true;
    let tries = -1;
    t.provider.refuse = async transfer => {
      if (transfer.providerLeaseId !== box || transfer.direction !== "out") return false;
      const [saving] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await last()).id));
      const failed = Number(saving?.failureDetail?.workspaceFinalizeAttempt ?? 0);
      if (failed > tries) { tries = failed; await before(failed); }
      return failed < failing;
    };
  }
  /** Another agent's message starts the turn. */
  async function anotherAgentAsks(body: string) {
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [message] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body, authorType: "agent", authorAgentId: peer }).returning();
    opened.push(message!.id);
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
      requestedByActorId: peer, payload: { issueId: t.issueId, commentId: message!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: message!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }
  /** The task has a check booked by its agent, and a card that an earlier turn put up. */
  async function bookCheckBesideCard() {
    const at = new Date(Date.now() + 3_600_000);
    await t.db.update(issues).set({ monitorNextCheckAt: at, monitorScheduledBy: "assignee", executionPolicy: { mode: "normal", commentRequired: true, stages: [],
      monitor: { nextCheckAt: at.toISOString(), notes: "Look again.", scheduledBy: "assignee" } } }).where(eq(issues.id, t.issueId));
    await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, createdByAgentId: t.agentId, addresseeUserId: t.owner,
      kind: "request_confirmation", status: "pending", effectiveResolverPolicy: "human_only", continuationPolicy: "wake_assignee", title: "Shall it go in?",
      payload: { version: 1, prompt: "Shall it go in?" } });
  }
  /** The chat's person writes, over the board's own route. */
  async function personWrites(body: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body, clientRequestId: randomUUID() });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
  }
  /** The server's next looks at the run, each with its wait already over. */
  async function settle() {
    for (let look = 0; look < 6 && (await last()).status === "running"; look++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, (await last()).id));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
    }
  }
  const last = async () => (await t.runs()).at(-1)!;
  /** What stands on the task since the first turn, without the messages that asked. */
  const answers = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
    .filter(comment => !opened.includes(comment.id));
  const bodies = async () => (await answers()).map(comment => comment.body);
  /** The look over everything, as the server's worker makes it at its start and at intervals. */
  async function presentationWorker() {
    const work = nativeResponsePresentationWork(t.db);
    for (const entry of await work.load()) await work.check(entry);
  }
  /** The database refuses the agent's comments from now on, or takes them again. */
  const refuseComments = (on: boolean) => t.db.execute(sql.raw(on
    ? `create or replace function refuse_answer() returns trigger language plpgsql as $f$ begin if new.created_by_run_id is not null then raise exception 'refused by the test'; end if; return new; end $f$;
       create trigger refuse_answer before insert on issue_comments for each row execute function refuse_answer();`
    : "drop trigger if exists refuse_answer on issue_comments;"));

  boxIt.each([
    ["waits for a message", "a message", CLOSING, CLOSING],
    ["is finished, without a closing message", undefined, null, SUMMARY],
    ["is finished", undefined, CLOSING, CLOSING],
  ] as const)("a turn that %s: the answer stands there after the first try, and once when the third one works", async (_name, waits, closing, expected) => {
    const seen: string[][] = [];
    await start(2, async () => { seen.push(await bodies()); });
    t.provider.waits = waits;
    await t.closeWith(closing);
    await anotherAgentAsks("Please check May.");
    await t.drain();
    await settle();
    expect((await last()).status).toBe("succeeded");
    // Before the first try, before the second one and before the one that works.
    expect(seen).toEqual([[], [expected], [expected]]);
    await presentationWorker();
    expect(await bodies()).toEqual([expected]);
  }, 120_000);

  boxIt("the files never come: the answer stands there although the run counts as failed, and no later look repeats it", async () => {
    await start(Infinity);
    await t.closeWith(null);
    await anotherAgentAsks("Please check May.");
    await t.drain();
    await settle();
    expect(await last()).toMatchObject({ status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" });
    expect(await bodies()).toEqual([SUMMARY]);
    await presentationWorker();
    expect(await bodies()).toEqual([SUMMARY]);
  }, 120_000);

  boxIt.each([["waits for a message", "a message"], ["has booked a check, beside a card from before", "a check"], ["is finished", undefined]] as const)(
    "the files are saved, but the server ended before it posted the answer of a turn that %s: its next start posts it, once", async (_name, waits) => {
    await start(2);
    if (waits === "a check") await bookCheckBesideCard();
    t.provider.waits = waits;
    await t.closeWith(CLOSING);
    await refuseComments(true);
    await anotherAgentAsks("Please check May.");
    await t.drain();
    await settle();
    await refuseComments(false);
    expect((await last()).status).toBe("succeeded");
    expect(await bodies()).toEqual([]);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: null }).where(eq(nativeRunFinalizations.runId, (await last()).id));
    await presentationWorker();
    await presentationWorker();
    expect(await bodies()).toEqual([CLOSING]);
  }, 120_000);

  boxIt.each([["the same words", CLOSING], ["them inside a longer comment", `For the lead:\n\n${CLOSING}\n\nMore on the page.`]])(
    "the agent had posted %s itself in that run: nothing is added", async (_name, own) => {
    await start(2, async failed => {
      if (failed === 0) await issueService(t.db).addComment(t.issueId, own, { agentId: t.agentId, runId: (await last()).id });
    });
    t.provider.waits = "a message";
    await t.closeWith(CLOSING);
    await anotherAgentAsks("Please check May.");
    await t.drain();
    await settle();
    expect((await last()).status).toBe("succeeded");
    expect(await bodies()).toEqual([own]);
  }, 120_000);

  boxIt.each([["the answer stands there after the first try, with its summary, and once", false, [`${CLOSING}\n\n${SUMMARY}`]], ["with a request for a review it's left to the rule for a person's turn", true, []]] as const)(
    "a person's comment on a task, and the turn waits for a reply: %s", async (_name, review, expected) => {
    const seen: string[][] = [];
    await start(2, async () => { seen.push(await bodies()); });
    t.provider.waits = "a message";
    t.provider.asksReview = review;
    await t.closeWith(CLOSING);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await personWrites("Please check May.");
    opened.push((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt))).at(-1)!.id);
    await t.drain();
    await settle();
    expect((await last()).status).toBe("succeeded");
    expect(seen).toEqual([[], expected, expected]);
    await presentationWorker();
    expect(await bodies()).toEqual(expected);
  }, 120_000);

  boxIt("a person's comment on a task: an answer that somebody took away before the files were saved doesn't come back", async () => {
    await start(2, async failed => {
      if (failed === 2) await t.db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.createdByRunId, (await last()).id));
    });
    t.provider.waits = "a message";
    await t.closeWith(CLOSING);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await personWrites("Please check May.");
    await t.drain();
    await settle();
    const run = await last();
    expect(run.status).toBe("succeeded");
    await presentationWorker();
    const own = await t.db.select().from(issueComments).where(eq(issueComments.createdByRunId, run.id));
    expect(own.map(comment => comment.deletedAt !== null)).toEqual([true]);
  }, 120_000);

  boxIt("a chat: the answer stands above the person's next message, both are answered once, and the chat's turn closes", async () => {
    await instanceSettingsService(t.db).updateExperimental({ enableAgentChat: true });
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    let next: Promise<void> | undefined;
    await start(2, async failed => {
      if (failed !== 1) return;
      await t.closeWith("June is right.");
      next = personWrites("And June?");
    });
    await t.closeWith(CLOSING);
    await personWrites("Please check May.");
    await t.drain();
    await settle();
    await next;
    // What the server does at intervals: it lets the ended turn's task go and starts the message that waited behind it.
    await presentationWorker();
    await t.heartbeat.sweepStaleIssueLocks({ companyId: t.companyId });
    await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.status, "deferred_issue_execution"));
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.drain();
    await settle();
    const all = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt))).map(comment => comment.body);
    expect(all.slice(-4)).toEqual(["Please check May.", CLOSING, "And June?", "June is right."]);
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ conversationState: "waiting" });
  }, 120_000);

  boxIt.each([
    ["at once", 0, [CLOSING]],
    ["three minutes later, with the server's line under it", 3, [CLOSING, "posted late."]],
    ["after a day it doesn't, because it would read as said today", 25 * 60, []],
  ] as const)("the files never come, and the server ended before it could post the answer. At its next start it does: %s", async (_name, minutes, expected) => {
    await start(Infinity);
    t.provider.waits = "a message";
    await t.closeWith(CLOSING);
    await refuseComments(true);
    await anotherAgentAsks("Please check May.");
    await t.drain();
    await settle();
    await refuseComments(false);
    expect((await last()).status).toBe("failed");
    expect(await bodies()).toEqual([]);
    await t.db.update(nativeRunResults).set({ createdAt: new Date(Date.now() - minutes * 60_000) }).where(eq(nativeRunResults.runId, (await last()).id));
    await presentationWorker();
    await presentationWorker();
    expect((await bodies()).map(body => body.endsWith("posted late.") ? "posted late." : body)).toEqual(expected);
  }, 120_000);
});
