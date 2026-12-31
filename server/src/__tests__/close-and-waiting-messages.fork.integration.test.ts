// Fork: a person writes on task X, and no run has received her message yet. Then an agent's run closes X, puts it aside or the like. That would end what is
// to bring her words, and nobody would hear them. It gets 409, everything on X stays as it is, and she is heard afterwards. It doesn't matter how her
// message waits. What nobody brings any more keeps no task open. Real routes, services, queue and PostgreSQL. Runs that a case makes itself are rows.
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, channels, chatConversations, chatMessageLinks, companyMemberships, executionWorkspaces, heartbeatRuns, issueComments, issueRecoveryActions, issues, issueThreadInteractions,
  principalPermissionGrants, projects, projectWorkspaces } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { agentmailMessageSchema } from "../services/agentmail-api.js";
import { emailChannelService } from "../services/email-channels.js";
import { dispatchManagedChannelPool } from "../services/headless-managed-pool.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { createReassignmentStop } from "../services/heartbeat/runtime-execution.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { checkedWith, taskWritesDatabase } from "./helpers/task-writes.fork.js";
import { waitingMessages } from "./helpers/waiting-messages.fork.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a run closes a task on which a person's message waits", () => {
  let database: Awaited<ReturnType<typeof taskWritesDatabase>>, t: Awaited<ReturnType<typeof waitingMessages>>;
  beforeAll(async () => { database = await taskWritesDatabase("close-and-waiting-messages-"); }, 120_000);
  afterAll(async () => {
    await t?.heartbeat.drainActiveRunExecutions();
    // The route goes on after its answer: it tidies up behind a closed task. The database may only go when that is over.
    await vi.waitFor(async () => {
      const [row] = await database.db.execute<{ quiet: boolean }>(sql`select coalesce(max(query_start) < now() - interval '1 second', true) as quiet
        from pg_stat_activity where datname = current_database() and query not like '%pg_stat_activity%'`);
      expect(row!.quiet).toBe(true);
    }, { timeout: 30_000, interval: 100 });
    await database?.close();
  });
  beforeEach(async () => { t = await waitingMessages(database); });

  type Change = { status: "done" | "cancelled"; assigneeAgentId?: string };
  const change = (server: Parameters<typeof request>[0], body: Change) => request(server).patch(`/api/issues/${t.x}`).send(body);
  const byY = (body: Change) => change(t.as(t.yRun), body);
  /** A run of another agent that may manage running tasks, at work without a task of its own. */
  async function lead() {
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "agent", principalId: t.colleague, status: "active", membershipRole: "member" });
    await t.db.insert(principalPermissionGrants).values((["tasks:manage_active_checkouts", "tasks:assign"] as const)
      .map(permissionKey => ({ companyId: t.companyId, principalType: "agent" as const, principalId: t.colleague, permissionKey })));
    return t.as(await t.run(null, { agentId: t.colleague }), t.colleague);
  }
  const set = (values: Partial<typeof issues.$inferInsert>) => t.db.update(issues).set(values).where(eq(issues.id, t.x));
  const setRun = (id: string, values: Partial<typeof heartbeatRuns.$inferInsert>) => t.db.update(heartbeatRuns).set(values).where(eq(heartbeatRuns.id, id));
  /** What must stay as it is: the task's state, who holds it, its runs, its wakes and its recoveries. */
  const asItIs = async () => ({ status: (await t.task()).status, assignee: (await t.task()).assigneeAgentId, ...await t.entered(),
    runs: (await t.runsOf(t.x)).map(run => `${run.id} ${run.status}`).sort(), wakes: (await t.wakesOf()).map(wake => `${wake.id} ${wake.status}`).sort(),
    recoveries: (await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.x))).map(row => `${row.id} ${row.status}`).sort() });
  async function isRefused(ask: () => PromiseLike<{ status: number; body: { details?: { code?: string }; error?: string } }>, code: string = expect.stringMatching(/^person_message_waits$/)) {
    const before = await asItIs(), answer = await ask();
    expect({ status: answer.status, code: answer.body.details?.code }, JSON.stringify(answer.body).slice(0, 300)).toEqual({ status: 409, code });
    expect(await asItIs(), "nothing on the task is stopped or changed").toEqual(before);
    return answer;
  }
  async function goesThrough(answer: { status: number; body: unknown }, status = "done") {
    expect(answer.status, JSON.stringify(answer.body).slice(0, 300)).toBe(200);
    expect((await t.task()).status).toBe(status);
  }
  /** The same database, with one step right after the first transaction whose result fits. */
  function onceSaved(fits: (result: unknown) => boolean, step: () => Promise<void>) {
    let over = false;
    const save = t.db.transaction.bind(t.db);
    return Object.assign(Object.create(t.db) as typeof t.db, { transaction: async (...args: Parameters<typeof save>) => {
      const result: unknown = await save(...args);
      if (!over && fits(result)) { over = true; await step(); }
      return result;
    } }) as typeof t.db;
  }
  /** X's agent has asked her something on a card, and she answers. Returns the card. */
  async function sheAnswers() {
    const card = await answersCard();
    await expect.poll(async () => (await t.carrying(card)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
    return card;
  }
  async function answersCard() {
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.x, createdByAgentId: t.worker, kind: "ask_user_questions",
      status: "pending", title: "Which month?", continuationPolicy: "wake_assignee", addresseeUserId: t.person, payload: { version: 1, questions: [{ id: "month", prompt: "Which month?",
        options: [{ id: "march", label: "March" }, { id: "april", label: "April" }], selectionMode: "single", required: true }] } }).returning();
    const answered = await request(t.asPerson()).post(`/api/issues/${t.x}/interactions/${card!.id}/respond`).send({ answers: [{ questionId: "month", optionIds: ["april"] }] });
    expect(answered.status, JSON.stringify(answered.body)).toBe(200);
    return card!.id;
  }
  /** X's agent has asked her for a yes, and she gives it. Returns the card. */
  async function sheSaysYes() {
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.x, createdByAgentId: t.worker, kind: "request_confirmation", status: "pending", title: "Send it?",
      continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Send it?" } }).returning();
    const accepted = await request(t.asPerson()).post(`/api/issues/${t.x}/interactions/${card!.id}/accept`).send({});
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(200);
    await expect.poll(async () => (await t.carrying(card!.id)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
    return card!.id;
  }
  /** A run has worked on X before, and is long over. */
  const workedOn = async () => {
    const then = (seconds: number) => new Date(Date.now() - seconds * 1_000);
    await set({ startedAt: then(60) });
    return t.run(t.x, { status: "succeeded", createdAt: then(60), startedAt: then(60), finishedAt: then(30) });
  };
  /** A native run that holds the task is refused by its own rule. Which rule comes first depends on whether the change before it has taken the task. */
  const EITHER = expect.stringMatching(/^(person_message_waits|native_run_status_reported_by_finish)$/) as string;
  /** The run that brings her message, as the queue has saved it. */
  const carrierOf = async (commentId: string) => (await t.runsWith(commentId))[0]!;
  /** That run falls before its model has begun, for a reason that passes. The server has not taken it up yet: the task still names it. */
  async function falls(runId: string) {
    const [run] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await setRun(runId, { status: "failed", startedAt: new Date(), finishedAt: new Date(), errorCode: "native_runner_process_exited", error: "The box went away",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false }, errorFamily: "transient_upstream" } });
    await t.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, run!.wakeupRequestId!));
    await t.enter(t.x, { checkoutRunId: null, executionRunId: runId });
  }
  /** The server books the fallen run's next try. */
  async function booksNextTry(runId: string) {
    await t.db.update(agents).set({ adapterType: "codex_local" }).where(eq(agents.id, t.worker));
    expect(await t.heartbeat.scheduleBoundedRetry(runId, { now: new Date(), random: () => 0 })).toMatchObject({ outcome: "scheduled" });
    await t.db.update(agents).set({ adapterType: "process" }).where(eq(agents.id, t.worker));
  }
  const heardAtTheNextTry = async (commentId: string) => {
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
    return t.heard(commentId, 40_000);
  };

  /** A run that the server started on the agent's other task takes this one too. She writes, and the run asks. She is heard when it is over. */
  async function heldByARealRun(ask: (runId: string) => Parameters<typeof isRefused>[0] extends () => infer Answer ? Answer : never, before = true) {
    if (before) await workedOn();
    const other = await t.realRunOn(t.y, 8_000);
    try {
      expect((await request(t.as(other.id)).post(`/api/issues/${t.x}/checkout`).send({ agentId: t.worker, expectedStatuses: ["in_progress"] })).status).toBe(200);
      const hers = await t.personWrites();
      expect((await t.carrying(hers)).map(wake => wake.status)).toEqual(["deferred_issue_execution"]);
      await isRefused(() => ask(other.id));
      await other.over();
      // On a task that no run has worked on yet, nothing takes her message up at that run's end. The server's regular look at open tasks does, minutes later.
      if (!before) {
        await t.db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 10 * 60_000) }).where(eq(agentWakeupRequests.id, (await t.carrying(hers))[0]!.id));
        await set({ createdAt: new Date(Date.now() - 10 * 60_000) });
        expect(await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.x })).toMatchObject({ outcome: "repaired" });
      }
      expect(await t.listens(hers, 60_000)).toBe(true);
    } finally { await other.close(); }
  }

  describe("is refused, and she is heard afterwards:", () => {
    it.each(["done", "cancelled"] as const)("%s, and her run waits for a free place", async status => {
      const hers = await t.personWrites();
      await isRefused(() => byY({ status }));
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);

    it.each([["priority", "done"], ["priority", "cancelled"], ["document", "done"]] as const)("the same run has changed a %s there before she wrote, and then sets %s", async (what, status) => {
      await workedOn();
      if (what === "priority") await goesThrough(await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ priority: "high" }), "in_progress");
      else expect((await t.writeDocument(t.as(t.yRun), "Text of the run on the other task")).status).toBe(201);
      const hers = await t.personWrites();
      // Where the change has made this run the task's holder, another rule refuses it: a native run closes no task that it holds.
      await isRefused(() => byY({ status }), EITHER);
      expect((await t.task()).priority).toBe(what === "priority" ? "high" : "medium");
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);

    it("done, and her message arrives just before the change is saved", async () => {
      let hers = "";
      const { outcome, changed } = await checkedWith(t.db, t.x, t.worker, t.yRun, { nth: 1, when: "before", change: async () => { hers = await t.personWrites(); } },
        service => service.update(t.x, { status: "done", actorAgentId: t.worker, actorRunId: t.yRun }));
      expect(changed).toBe(true);
      expect(outcome).toMatchObject({ status: 409, details: { code: "person_message_waits" } });
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);

    describe("her run has failed and waits for its next try,", () => {
      for (const booked of [true, false]) {
        it.each([["the agent's run on another task", "todo", "done"], ["a lead", "in_progress", "cancelled"], ["a lead", "in_progress", "done"]] as const)(
          `which is ${booked ? "booked" : "not booked yet"}: %s, X %s, sets %s`, async (who, x, status) => {
            const server = who === "a lead" ? await lead() : t.as(t.yRun), hers = await t.personWrites(), carrier = await carrierOf(hers);
            await falls(carrier.id);
            if (booked) await booksNextTry(carrier.id);
            await set({ status: x });
            await isRefused(() => change(server, { status }));
            if (!booked) await booksNextTry(carrier.id);
            expect(await heardAtTheNextTry(hers)).toBe(true);
          }, 90_000);
      }
      it.each(["todo", "blocked", "in_review"] as const)("and it waited for that already when she wrote: X %s", async x => {
        const own = await t.run(t.x, { status: "scheduled_retry", scheduledRetryAt: new Date(), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" });
        await set({ status: x, executionRunId: own });
        const hers = await t.personWrites();
        expect((await carrierOf(hers)).id, "her message has joined that run").toBe(own);
        await isRefused(() => byY({ status: "done" }));
        expect(await heardAtTheNextTry(hers)).toBe(true);
      }, 90_000);
      it("and before that a recovery has to be decided", async () => {
        const hers = await t.personWrites(), carrier = await carrierOf(hers);
        await setRun(carrier.id, { status: "failed", startedAt: new Date(), finishedAt: new Date(), errorCode: "adapter_failed", error: "Gone in the middle" });
        await t.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, carrier.wakeupRequestId!));
        const close = await t.opens();
        try { await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId }); } finally { await close(); }
        expect((await asItIs()).recoveries).toEqual([expect.stringMatching(/ active$/)]);
        await isRefused(() => byY({ status: "done" }));
        await goesThrough(await change(t.asPerson(), { status: "done" }));
      }, 60_000);
    });

    // Not only a close ends a start. Which of these does, depends on what waits: an answer, a yes and a next try each begin by rules of their own.
    describe("the task is put aside, blocked or set back.", () => {
      const blocker = async () => ({ blockedByIssueIds: [(await t.db.insert(issues).values({ companyId: t.companyId, title: "Task Z", status: "todo", assigneeAgentId: t.colleague, responsibleUserId: t.person }).returning())[0]!.id] });
      const changes = { backlog: async () => ({ status: "backlog" }), "to do": async () => ({ status: "todo" }), blocked: async () => ({ status: "blocked", unblockDescriptor: { owner: { agentId: t.worker }, action: "Send the list." } }),
        "blocked by a task": async () => ({ status: "blocked", ...await blocker() }), "a new blocker": blocker };
      const sends = { "a message": () => t.personWrites(), "an answer": sheAnswers, "a yes": sheSaysYes };
      it.each((["a message", "an answer", "a yes"] as const).flatMap(what => (["backlog", "blocked", "blocked by a task", "a new blocker"] as const).map(change => [what, change] as const))
        .concat([["an answer", "to do"] as never]))("%s waits, and the change is: %s", async (what, change) => {
        await workedOn();
        const hers = await sends[what](), body = await changes[change]();
        await isRefused(() => request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send(body));
        expect(await t.heard(hers)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      }, 60_000);
      it.each([["a message", "to do"], ["a message", "in review"], ["an answer", "in review"]] as const)("%s waits, and the change is: %s. She is heard all the same, and it goes through", async (what, change) => {
        await workedOn();
        const hers = await sends[what]();
        await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.x, createdByAgentId: t.worker, kind: "request_confirmation", status: "pending", title: "Is it right?",
          continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Is it right?" } });
        const status = change === "to do" ? "todo" : "in_review";
        await goesThrough(await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ status }), status);
        expect(await t.heard(hers)).toBe(true);
      }, 60_000);
    });

    it.each(["done", "cancelled"] as const)("she has pressed Retry, and its start waits: %s", async status => {
      const failed = await t.run(t.x, { status: "failed", startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 30_000), errorCode: "adapter_failed", error: "Gone in the middle" });
      const pressed = await request(t.asPerson()).post(`/api/issues/${t.x}/retry`).send({ observedRunId: failed, idempotencyKey: randomUUID() });
      expect(pressed.status, JSON.stringify(pressed.body)).toBeLessThan(300);
      const [begins] = (await t.runsOf(t.x)).filter(run => run.status === "queued");
      await isRefused(() => byY({ status }));
      await t.yIsOver();
      const close = await t.opens();
      try {
        await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.runsOf(t.x)).find(run => run.id === begins!.id)!.status; }, { timeout: 25_000, interval: 100 }).toBe("succeeded");
      } finally { await close(); }
    }, 60_000);

    it("she has put a question mark on a remark in one of the task's documents", async () => {
      const document = await t.writeDocument(t.asPerson(), "Travel costs for March and April.");
      const thread = await request(t.asPerson()).post(`/api/issues/${t.x}/documents/notes/annotations`).send({ baseRevisionId: document.body.latestRevisionId, baseRevisionNumber: 1, body: "April is an estimate.",
        selector: { quote: { exact: "April", prefix: "March and ", suffix: "." }, position: { normalizedStart: 27, normalizedEnd: 32, markdownStart: 27, markdownEnd: 32 } } });
      expect(thread.status, JSON.stringify(thread.body)).toBe(201);
      await t.dropFollowUps();
      const remark = thread.body.comments[0].id as string;
      expect((await request(t.asPerson()).put(`/api/issues/${t.x}/documents/notes/annotations/${thread.body.id}/comments/${remark}/reactions/question`).send({})).status).toBe(200);
      await expect.poll(async () => (await t.carrying(remark)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
      await isRefused(() => byY({ status: "done" }));
      expect(await t.heard(remark)).toBe(true);
    }, 60_000);

    describe("her message has joined a wait that another agent's words had opened:", () => {
      const joined = async () => {
        await t.agentWrites();
        const hers = await t.personWrites();
        expect((await t.wakesOf()).map(wake => `${wake.status} ${wake.requestedByActorType}`).sort()).toEqual(["coalesced user", "deferred_issue_execution agent"]);
        return hers;
      };
      it.each([["cancels it", { status: "cancelled" }, false], ["hands it over and cancels it", { status: "cancelled" }, true], ["hands it over and sets it to done", { status: "done" }, true]] as const)(
        "the agent's run on another task %s", async (_what, body, handOver) => {
          const own = await t.run(t.x);
          await set({ status: "in_review", executionRunId: own });
          const hers = await joined();
          await isRefused(() => byY({ ...body, ...(handOver ? { assigneeAgentId: t.colleague } : {}) }));
          await t.end(own);
          expect(await t.heard(hers)).toBe(true);
        }, 60_000);
      it("a lead cancels it", async () => {
        const server = await lead(), own = await t.run(t.x);
        await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
        const hers = await joined();
        await isRefused(() => change(server, { status: "cancelled" }));
        await t.end(own);
        expect(await t.heard(hers)).toBe(true);
      }, 60_000);
    });

    it("the task's run is at work, but its turn with her message hasn't begun. Once it has, a lead can cancel the task", async () => {
      const server = await lead(), hers = await t.personWrites(), carrier = await carrierOf(hers);
      await setRun(carrier.id, { status: "running", startedAt: new Date() });
      await t.db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, carrier.wakeupRequestId!));
      await t.enter(t.x, { checkoutRunId: carrier.id, executionRunId: carrier.id });
      await isRefused(() => change(server, { status: "cancelled" }));
      await appendHeartbeatRunEvent(t.db, { companyId: t.companyId, runId: carrier.id, agentId: t.worker, eventType: "turn.accepted", stream: "system", level: "info", payload: {} });
      await goesThrough(await change(server, { status: "cancelled" }), "cancelled");
    }, 60_000);

    it("she has answered a question card, and her answer waits", async () => {
      const hers = await sheAnswers();
      await isRefused(() => byY({ status: "done" }));
      expect(await t.heard(hers)).toBe(true);
      await t.dropFollowUps();
      await goesThrough(await change(t.as(await t.run(t.y)), { status: "done" }));
    }, 60_000);

    // The mail service, its queue and the wake are real. Only the mail provider is played.
    it("she has answered by e-mail, and her reply waits. An automatic reply keeps no task open", async () => {
      const folder = mkdtempSync(join(tmpdir(), "waiting-mail-")), address = `${t.companyId}@agentmail.to`, mail = new Map<string, unknown>();
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(folder, "master.key"));
      const provider = (async (url: unknown) => {
        const path = decodeURIComponent(new URL(String(url)).pathname), one = mail.get(path.split("/messages/")[1] ?? "");
        const body = path === "/v0/auth/me" ? { scope_type: "inbox", organization_id: "organization", inbox_id: address } : path === `/v0/inboxes/${address}` ? { inbox_id: address }
          : path.endsWith("/webhooks") ? { webhook_id: "webhook", secret: `whsec_${Buffer.from("test-webhook-secret").toString("base64")}` }
          : path.includes("/threads/") ? { messages: [...mail.values()] } : path.endsWith("/messages") ? { messages: [] } : one;
        return new Response(JSON.stringify(body ?? {}), { status: body ? 200 : 404, headers: { "content-type": "application/json" } });
      }) as typeof fetch;
      const channel = emailChannelService(t.db, { heartbeat: t.heartbeat, fetch: provider, publicBaseUrl: "https://paperclip.example.test" });
      try {
        const { id: endpointId } = await channel.setup(t.companyId, { assignedAgentId: t.worker, apiKey: "test-key", inboxId: address, receiveMode: "webhook", idempotencyKey: randomUUID() },
          { userId: t.person, requester: null });
        await t.db.insert(chatConversations).values({ companyId: t.companyId, endpointId, issueId: t.x, externalConversationId: address, externalThreadId: "thread", externalLabel: "Travel costs" });
        const arrives = async (id: string, headers: Record<string, string>) => {
          const message = agentmailMessageSchema.parse({ inbox_id: address, message_id: id, thread_id: "thread", from: "person@example.test", to: [address], subject: "Travel costs",
            text: "Please wait, April is missing.", timestamp: new Date(Date.now() + 1_000).toISOString(), labels: ["received"], headers });
          mail.set(id, message);
          await channel.admit(await channel.getEndpoint(endpointId), { event_type: "message.received", message });
          await channel.tick();
          const [link] = await t.db.select().from(chatMessageLinks).where(eq(chatMessageLinks.providerMessageId, id));
          return link!.commentId!;
        };
        await arrives(`automatic-${t.companyId}`, { "Auto-Submitted": "auto-replied" });
        await goesThrough(await byY({ status: "done" }));
        await set({ status: "in_progress", completedAt: null });
        const hers = await arrives(`hers-${t.companyId}`, {});
        expect((await t.carrying(hers)).map(wake => wake.reason)).toEqual(["email_received"]);
        await isRefused(() => byY({ status: "done" }));
        expect(await t.heard(hers)).toBe(true);
      } finally {
        await channel.shutdown();
        vi.unstubAllEnvs();
        rmSync(folder, { recursive: true, force: true });
      }
    }, 60_000);

    // Holding a task is not working on it. Her message waits behind the run that holds it, and comes when that run is over.
    it.each([["sets it to done", { status: "done" }, false], ["hands it over and cancels it", { status: "cancelled" }, true]] as const)(
      "the run holds this task, works on another one, and %s", (_what, body, handOver) =>
        heldByARealRun(other => change(t.as(other), { ...body, ...(handOver ? { assigneeAgentId: t.colleague } : {}) })), 120_000);
    it("the same on a task that no run has worked on yet", () => heldByARealRun(other => change(t.as(other), { status: "done" }), false), 120_000);
    // A run without a task of its own may not close one either, also if it holds it.
    it("the run has no task of its own and has checked this one out", async () => {
      await t.end(t.yRun);
      await t.db.update(issues).set({ status: "done", checkoutRunId: null, executionRunId: null }).where(eq(issues.id, t.y));
      await t.db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", "setTimeout(() => {}, 6000)"], cwd: process.cwd() } }).where(eq(agents.id, t.worker));
      const close = await t.opens();
      try {
        const { id } = (await t.heartbeat.wakeup(t.worker, { source: "on_demand", triggerDetail: "manual", reason: "manual" }))!;
        const now = async () => (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!.status;
        await expect.poll(now, { timeout: 20_000, interval: 50 }).toBe("running");
        expect((await request(t.as(id)).post(`/api/issues/${t.x}/checkout`).send({ agentId: t.worker, expectedStatuses: ["in_progress"] })).status).toBe(200);
        const hers = await t.personWrites();
        const answer = await isRefused(() => change(t.as(id), { status: "done" }));
        expect(answer.body.error, "it has no task of its own to go on with").not.toMatch(/your own task/i);
        await expect.poll(now, { timeout: 30_000, interval: 100 }).toBe("succeeded");
        expect(await t.listens(hers, 60_000)).toBe(true);
      } finally { await t.heartbeat.drainActiveRunExecutions(); await close(); }
    }, 120_000);
  });

  const short = (actor: object, way: "cancel" | "claim" | "claim/complete" | "reopen" | "assign" | "handoff" | "ask" | "confirm" | "dependencies", body: object) => {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = { companyId: t.companyId, ...actor } as Express.Request["actor"]; next(); });
    server.use("/api", headlessQueuesEventsRoutes(t.db, { heartbeat: t.heartbeat, deploymentMode: "authenticated" }));
    server.use(errorHandler);
    return request(server).post(way === "claim" ? `/api/companies/${t.companyId}/tasks/claim` : `/api/issues/${t.x}/${way}`).send(body);
  };
  const theRun = (runId: string, agentId = t.worker) => ({ type: "agent", source: "agent_jwt", agentId, runId });
  const herself = () => ({ type: "board", source: "session", userId: t.person, companyIds: [t.companyId], isInstanceAdmin: false,
    memberships: [{ companyId: t.companyId, membershipRole: "admin", status: "active" }] });

  // Her words wait behind the task's own run and open its next one. That happens on a task that is done as well: the server opens it again. On a cancelled one
  // nothing starts. So the run is told, and it can't get stuck: it ends its turn as usual.
  describe("and the task's own run", () => {
    const ways = { "sets the task to cancelled": (own: string) => change(t.as(own), { status: "cancelled" }), "cancels it by the short way": (own: string) => short(theRun(own), "cancel", { force: true, reason: "Not needed." }) };
    it.each((["a message", "an answer"] as const).flatMap(what => (Object.keys(ways) as (keyof typeof ways)[]).map(way => [way, what] as const)))("%s while %s waits: it is refused, and she is heard next", async (way, what) => {
      const own = await t.realRunOn(t.x, 3_000);
      try {
        const hers = await (what === "a message" ? t.personWrites() : sheAnswers());
        const answer = await isRefused(() => ways[way](own.id));
        expect(answer.body.error, "it is told what to do").toMatch(/end your turn as usual/);
        await own.over();
        expect(await t.listens(hers, 30_000)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      } finally { await own.close(); }
    }, 60_000);
    // The queue has entered the run in its task, and no checkout has followed: a task in review gets none when its run starts. Her message arrives after the
    // request has checked the task out and before the change is saved. The refusal takes back no more than that request took: the run still works on the task.
    it("has begun on the task in review, takes it up again and cancels it, and she writes in that moment: the task stays the run's", async () => {
      await set({ status: "in_review" });
      const own = await t.realRunOn(t.x, 8_000);
      try {
        expect((await request(t.as(own.id)).patch(`/api/issues/${t.x}`).send({ status: "in_progress" })).status).toBe(200);
        expect(await t.entered()).toEqual({ checkoutRunId: null, executionRunId: own.id });
        let hers = "";
        const through = onceSaved(result => Object.hasOwn(Object(result), "checkoutRunId"), async () => { hers = await t.personWrites(); });
        const answer = await request(t.as(own.id, t.worker, through)).patch(`/api/issues/${t.x}`).send({ status: "cancelled" });
        expect(hers, "she has written after the request had taken the task").not.toBe("");
        expect({ status: answer.status, code: answer.body.details?.code }, JSON.stringify(answer.body).slice(0, 300)).toEqual({ status: 409, code: "person_message_waits" });
        expect(await t.entered(), "the task is its run's, as before the request").toEqual({ checkoutRunId: null, executionRunId: own.id });
        await own.over();
        expect(await t.listens(hers, 30_000)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      } finally { await own.close(); }
    }, 60_000);
    // A new blocker lets the start for an answer fail, for good. A message's start goes on.
    it.each(["an answer", "a message"] as const)("adds a blocker while %s waits: an answer refuses it, and she is heard next", async what => {
      const own = await t.realRunOn(t.x, 3_000);
      try {
        const hers = await (what === "a message" ? t.personWrites() : sheAnswers());
        const [blocker] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Task Z", status: "todo", assigneeAgentId: t.colleague, responsibleUserId: t.person }).returning();
        const adds = () => request(t.as(own.id)).patch(`/api/issues/${t.x}`).send({ blockedByIssueIds: [blocker!.id] });
        if (what === "an answer") await isRefused(adds); else expect((await adds()).status).toBe(200);
        await own.over();
        expect(await t.listens(hers, 30_000)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      } finally { await own.close(); }
    }, 60_000);
    it("hands the task on as something to do while an answer waits: that goes through", async () => {
      const own = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
      await sheAnswers();
      expect((await request(t.as(own)).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague, status: "todo" })).status).toBe(200);
      expect(await t.task()).toMatchObject({ assigneeAgentId: t.colleague, status: "todo" });
    }, 60_000);
    it.each(["a message", "an answer"] as const)("sets the task to done while %s waits: that goes through, and she is heard next", async what => {
      const own = await t.realRunOn(t.x, 3_000);
      try {
        const hers = await (what === "a message" ? t.personWrites() : sheAnswers());
        await goesThrough(await change(t.as(own.id), { status: "done" }));
        await own.over();
        expect(await t.listens(hers, 30_000)).toBe(true);
      } finally { await own.close(); }
    }, 60_000);
  });

  // Her words are saved, and in the same moment, before her start is asked for, the run on the other task closes this one.
  it.each((["a message", "an answer", "a yes"] as const).flatMap(what => (["done", "cancelled"] as const).map(status => [what, status] as const)))(
    "%s has been saved, and no start names it yet: %s is refused, and she is heard afterwards", async (what, status) => {
      const [card] = what === "a message" ? [] : await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.x, createdByAgentId: t.worker, status: "pending", title: "Which month?", continuationPolicy: "wake_assignee",
        ...(what === "a yes" ? { kind: "request_confirmation", payload: { version: 1, prompt: "Send it?" } } : { kind: "ask_user_questions", payload: { version: 1, questions: [{ id: "month", prompt: "Which month?",
          options: [{ id: "march", label: "March" }, { id: "april", label: "April" }], selectionMode: "single", required: true }] } }) } as never).returning();
      const saved = async () => card ? (await t.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id)))[0]!.status !== "pending"
        : (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.x))).length > 0;
      let closed: { status: number; body: { details?: { code?: string } } } | undefined;
      const save = t.db.transaction.bind(t.db), through = Object.assign(Object.create(t.db) as typeof t.db, { transaction: async (...args: Parameters<typeof save>) => {
        const result = await save(...args);
        if (!closed && await saved()) { closed = { status: 0, body: {} }; expect(await t.wakesOf(), "nothing names it yet").toEqual([]); closed = await byY({ status }); }
        return result;
      } });
      const server = request(t.asPerson(t.person, through));
      const sent = !card ? await server.post(`/api/issues/${t.x}/comments`).send({ body: "Please wait, April is missing." }) : what === "a yes" ? await server.post(`/api/issues/${t.x}/interactions/${card.id}/accept`).send({})
        : await server.post(`/api/issues/${t.x}/interactions/${card.id}/respond`).send({ answers: [{ questionId: "month", optionIds: ["april"] }] });
      expect(sent.status, JSON.stringify(sent.body)).toBeLessThan(300);
      expect({ status: closed?.status, code: closed?.body.details?.code }).toEqual({ status: 409, code: "person_message_waits" });
      const hers = (card?.id ?? sent.body.id) as string;
      await expect.poll(async () => (await t.carrying(hers)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);

  // Nobody waits yet, so the close goes through. Her request has read the task as open before that, and saves her message after it. If the clean-up behind the
  // finished task has closed its workspace by then, the run that starts opens it again, as after another task's comment.
  it.each(["", ", and the clean-up has closed its workspace"])("a run sets the task to done just before her message is saved%s: the task is opened again, and she is heard", async cleanedUp => {
    const scope = { companyId: t.companyId, projectId: randomUUID() }, workspace = randomUUID(), cwd = cleanedUp ? mkdtempSync(join(tmpdir(), "close-and-waiting-workspace-")) : "";
    if (cleanedUp) {
      const [primary] = await t.db.insert(projects).values({ id: scope.projectId, companyId: t.companyId, name: "Travel costs", status: "in_progress" }).returning()
        .then(() => t.db.insert(projectWorkspaces).values({ ...scope, name: "Primary", sourceType: "local_path", cwd, isPrimary: true }).returning());
      await t.db.insert(executionWorkspaces).values({ id: workspace, ...scope, projectWorkspaceId: primary!.id, sourceIssueId: t.x, mode: "isolated_workspace", strategyType: "project_primary",
        name: "task-x", status: "active", providerType: "local_fs", cwd });
      await set({ projectId: scope.projectId, projectWorkspaceId: primary!.id, executionWorkspaceId: workspace, executionWorkspacePreference: "reuse_existing" });
    }
    const files = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace))).map(({ status, closedAt }) => [status, closedAt !== null]);
    let closed: { status: number } | undefined;
    const save = t.db.transaction.bind(t.db), through = Object.assign(Object.create(t.db) as typeof t.db, { transaction: async (...args: Parameters<typeof save>) => {
      if (!closed) {
        closed = { status: 0 };
        closed = await byY({ status: "done" });
        if (cleanedUp) await t.db.update(executionWorkspaces).set({ status: "archived", closedAt: new Date(), cleanupReason: "issue_terminal", cleanupEligibleAt: new Date() }).where(eq(executionWorkspaces.id, workspace));
      }
      return save(...args);
    } });
    try {
      const said = await request(t.asPerson(t.person, through as typeof t.db)).post(`/api/issues/${t.x}/comments`).send({ body: "Please wait, April is missing." });
      expect([said.status, closed?.status], JSON.stringify(said.body)).toEqual([201, 200]);
      await expect.poll(async () => (await t.carrying(said.body.id)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
      expect(await files()).toEqual(cleanedUp ? [["archived", true]] : []);
      await isRefused(() => byY({ status: "done" }));
      expect(await t.heard(said.body.id)).toBe(true);
      expect(await files()).toEqual(cleanedUp ? [["active", false]] : []);
    } finally { if (cwd) rmSync(cwd, { recursive: true, force: true }); }
  }, 60_000);

  // The same moment, a little later: her message is saved on the open task, and then a person closes it. That is the last word.
  it.each(["done", "cancelled"] as const)("a person sets the task to %s right after another person's message is saved: it stays closed", async status => {
    const second = `person-${randomUUID()}`;
    await t.db.insert(authUsers).values({ id: second, name: "Second", email: `${second}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: second, status: "active", membershipRole: "admin" });
    let closed = 0;
    const through = onceSaved(result => Object.hasOwn(Object(result), "authorUserId"), async () => {
      closed = (await request(t.asPerson(second)).patch(`/api/issues/${t.x}`).send({ status })).status;
    });
    const said = await request(t.asPerson(t.person, through)).post(`/api/issues/${t.x}/comments`).send({ body: "Please wait, April is missing." });
    expect([said.status, closed], JSON.stringify(said.body)).toEqual([201, 200]);
    await new Promise(resolve => setTimeout(resolve, 1_000));
    expect((await t.task()).status).toBe(status);
    expect((await t.runsOf(t.x)).filter(run => ["queued", "running"].includes(run.status)), "nothing starts on the closed task").toEqual([]);
  }, 60_000);
  it("a run closes the task just before her message is saved, and a person opens and closes it right after: it stays closed", async () => {
    let first = 0;
    const last: number[] = [], save = t.db.transaction.bind(t.db), through = Object.assign(Object.create(t.db) as typeof t.db, { transaction: async (...args: Parameters<typeof save>) => {
      if (!first) { first = 1; first = (await byY({ status: "done" })).status; }
      const result: unknown = await save(...args);
      if (!last.length && Object.hasOwn(Object(result), "authorUserId")) for (const status of ["todo", "done"]) last.push((await request(t.asPerson()).patch(`/api/issues/${t.x}`).send({ status })).status);
      return result;
    } });
    const said = await request(t.asPerson(t.person, through as typeof t.db)).post(`/api/issues/${t.x}/comments`).send({ body: "Please wait, April is missing." });
    expect([said.status, first, ...last], JSON.stringify(said.body)).toEqual([201, 200, 200, 200]);
    await new Promise(resolve => setTimeout(resolve, 1_000));
    expect((await t.task()).status).toBe("done");
  }, 60_000);

  // The request takes the free task for its run first. Refused after that, it gives the task back, and what was put off behind that run starts by itself. On a
  // task that no run has worked on yet, nothing else would start it. The run on the other task is a real one.
  it.each((["a message", "an answer", "a yes"] as const).flatMap(what => (["sets it to done", "gives it back"] as const).map(way => [what, way] as const)))(
    "%s arrives after the run has taken the task and before it %s: that is refused, the task is free again, and she is heard", async (what, way) => {
      const other = await t.realRunOn(t.y, 5_000);
      try {
        let hers = "", put: unknown;
        const save = t.db.transaction.bind(t.db), through = Object.assign(Object.create(t.db) as typeof t.db, { transaction: async (...args: Parameters<typeof save>) => {
          const result: unknown = await save(...args);
          if (!hers && Object.hasOwn(Object(result), "checkoutRunId")) {
            hers = "-";
            hers = await (what === "a message" ? t.personWrites() : what === "a yes" ? sheSaysYes() : sheAnswers());
            put = [await t.entered(), (await t.wakesOf()).map(wake => wake.status)];
          }
          return result;
        } });
        const server = request(t.as(other.id, t.worker, through as typeof t.db));
        const answer = await (way === "gives it back" ? server.post(`/api/issues/${t.x}/release`).send({}) : server.patch(`/api/issues/${t.x}`).send({ status: "done" }));
        expect(put, "the request had taken the task, and hers was put off behind it").toEqual([{ checkoutRunId: other.id, executionRunId: other.id }, ["deferred_issue_execution"]]);
        expect({ status: answer.status, code: answer.body.details?.code }, JSON.stringify(answer.body)).toEqual({ status: 409, code: "person_message_waits" });
        expect(await t.entered()).toEqual({ checkoutRunId: null, executionRunId: null });
        await other.over();
        expect(await t.listens(hers, 25_000)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      } finally { await other.close(); }
    }, 60_000);

  // A change of the priority and a close by one turn, in the two orders in which the first of them can fall short.
  it("the run's change of the priority isn't saved, an answer comes, and the run then sets the task to done", async () => {
    await workedOn();
    await t.db.execute(sql.raw(`create function refuse_priority() returns trigger language plpgsql as $$ begin
      if new.priority is distinct from old.priority then raise exception 'refused for the test'; end if; return new; end $$`));
    await t.db.execute(sql.raw("create trigger refuse_priority before update on issues for each row execute function refuse_priority()"));
    try {
      expect((await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ priority: "high" })).status).toBe(500);
    } finally { await t.db.execute(sql.raw("drop trigger refuse_priority on issues; drop function refuse_priority()")); }
    const hers = await sheAnswers();
    await isRefused(() => byY({ status: "done" }), EITHER);
    expect(await t.heard(hers)).toBe(true);
  }, 60_000);
  it("the run sends the priority and the close in the same moment, while an answer waits", async () => {
    await workedOn();
    const hers = await sheAnswers();
    const [, closed] = await Promise.all([request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ priority: "high" }), byY({ status: "done" })]);
    expect({ status: closed.status, code: closed.body.details?.code }).toEqual({ status: 409, code: EITHER });
    expect((await t.task()).status).toBe("in_progress");
    expect(await t.heard(hers)).toBe(true);
  }, 60_000);

  it.each(["done", "cancelled"] as const)("a message waits on a task that stands in line for the next free agent of its channel: %s is refused, and the task is still taken up", async status => {
    const [line] = await t.db.insert(channels).values({ companyId: t.companyId, path: `line-${randomUUID()}`, createdByUserId: "local-board",
      queueConfig: { managedPool: { agentId: t.worker, maxConcurrency: 1 } } }).returning();
    await set({ channelId: line!.id, assigneeAgentId: null, status: "todo" });
    await t.db.update(issues).set({ channelId: line!.id }).where(eq(issues.id, t.y));
    expect((await request(t.asPerson()).post(`/api/issues/${t.x}/comments`).send({ body: "Please wait, April is missing." })).status).toBe(201);
    const next = () => dispatchManagedChannelPool(t.db, t.companyId, line!.id, { heartbeat: t.heartbeat });
    expect((await next()).dispatchedIssueIds, "its agent has no free place yet").toEqual([]);
    await isRefused(() => byY({ status }));
    await t.yIsOver();
    expect((await next()).dispatchedIssueIds).toEqual([t.x]);
    expect(await t.task()).toMatchObject({ status: "todo", assigneeAgentId: t.worker });
    await expect.poll(async () => (await t.wakesOf()).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
  }, 60_000);

  // Nothing starts for her message there, and no wake names it. A worker that asks for the next ready task gets this one, and reads what stands on it.
  it.each(["done", "cancelled"] as const)("a message waits on a task without an agent and without a channel: %s is refused, and the next worker gets the task", async status => {
    await set({ assigneeAgentId: null, status: "todo" });
    expect((await request(t.asPerson()).post(`/api/issues/${t.x}/comments`).send({ body: "Please wait, April is missing." })).status).toBe(201);
    await isRefused(() => byY({ status }));
    expect(await t.wakesOf()).toEqual([]);
    const claimed = await short(theRun(t.yRun), "claim", { ready: true });
    expect(claimed.status, JSON.stringify(claimed.body).slice(0, 300)).toBe(200);
    expect(JSON.stringify(claimed.body)).toContain(t.x);
  }, 60_000);

  it("an agent that has no run is asked as well", async () => {
    await set({ status: "in_review" });
    const hers = await t.personWrites(), server = t.as(null as never);
    await isRefused(() => change(server, { status: "done" }));
    await isRefused(() => short(theRun(null as never), "cancel", { force: true, reason: "Not needed." }));
    expect(await t.heard(hers)).toBe(true);
  }, 60_000);

  describe("by the short ways, /cancel and /claim/complete,", () => {
    const cancels = (actor: object, body: { force?: boolean; claimToken?: string } = {}) => short(actor, "cancel", { reason: "Not needed any more.", ...body });
    const run = theRun, person = herself;

    it.each([false, true])("is refused, and she is heard afterwards (with force: %s)", async force => {
      const hers = await t.personWrites();
      await isRefused(() => cancels(run(t.yRun), { force }));
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    it("is refused with force for a run that holds the task and works on another one, and she is heard once that run is over",
      () => heldByARealRun(other => cancels(run(other), { force: true })), 120_000);
    it("a task that nobody has claimed can't be completed either, and she is heard afterwards", async () => {
      const hers = await t.personWrites();
      await isRefused(() => short(run(t.yRun), "claim/complete", { message: "Finished." }));
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    it("go through when nobody waits", async () => {
      await goesThrough(await cancels(run(t.yRun)), "cancelled");
      await set({ status: "in_progress", cancelledAt: null });
      await goesThrough(await short(run(t.yRun), "claim/complete", { message: "Finished." }));
    });
    it.each(["claim/complete", "cancel"] as const)("go through for the worker who has claimed the task: %s", async way => {
      await set({ status: "todo" });
      const claimed = await short(run(t.yRun), "claim", { issueId: t.x });
      expect(claimed.status, JSON.stringify(claimed.body)).toBe(200);
      await t.personWrites();
      const claimToken = claimed.body.claimToken ?? claimed.body.claim?.token;
      expect(claimToken, JSON.stringify(claimed.body).slice(0, 400)).toEqual(expect.any(String));
      await goesThrough(await short(run(t.yRun), way, { claimToken }), way === "cancel" ? "cancelled" : "done");
    }, 60_000);
    it("goes through for a person, while a message waits", async () => {
      await t.personWrites();
      await goesThrough(await cancels(person()), "cancelled");
    }, 60_000);
  });

  // A new subtask can be a blocker of the task above it from the start.
  describe("by a new subtask that blocks the task", () => {
    const adds = (server: Parameters<typeof request>[0]) => request(server).post(`/api/issues/${t.x}/children`).send({ title: "Get the list", status: "todo", assigneeAgentId: t.colleague, blockParentUntilDone: true });
    const subtasks = async () => (await t.db.select({ id: issues.id }).from(issues).where(eq(issues.parentId, t.x))).length;
    it.each(["a message", "an answer"] as const)("is refused while %s waits, no subtask is made, and she is heard afterwards", async what => {
      await workedOn();
      const hers = await (what === "a message" ? t.personWrites() : sheAnswers());
      await isRefused(() => adds(t.as(t.yRun)));
      expect(await subtasks()).toBe(0);
      expect(await t.heard(hers)).toBe(true);
      expect(await t.hearers(hers)).toEqual([t.worker]);
    }, 60_000);
    it("the same when her message arrives just before the subtask is saved", async () => {
      await workedOn();
      const adding = checkedWith(t.db, t.x, t.worker, t.yRun, { nth: 1, when: "before", change: () => t.personWrites() }, service => service.createChild(t.x, { title: "Get the list", status: "todo",
        blockParentUntilDone: true, actorAgentId: t.worker, createdByAgentId: t.worker, actorRunId: t.yRun } as Parameters<typeof service.createChild>[1]));
      expect((await adding).outcome).toMatchObject({ status: 409, details: { code: "person_message_waits" } });
      expect(await subtasks()).toBe(0);
    }, 60_000);
    it("goes through when nobody waits, for a person, and for the task's own run", async () => {
      await workedOn();
      expect((await adds(t.as(t.yRun))).status).toBe(201);
      t = await waitingMessages(database);
      await workedOn();
      await t.personWrites();
      expect((await adds(t.asPerson())).status).toBe(201);
      expect(await subtasks()).toBe(1);
      t = await waitingMessages(database);
      const own = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
      await t.personWrites();
      expect((await adds(t.as(own))).status).toBe(201);
    }, 60_000);
  });

  // Reopening isn't for closed tasks alone: it sets an open one back too.
  describe("by the short way /reopen", () => {
    const reopens = (actor: object, status: "todo" | "backlog") => short(actor, "reopen", { status });
    it.each([["an answer", "todo"], ["an answer", "backlog"], ["a message", "backlog"]] as const)("is refused while %s waits (%s), and she is heard afterwards", async (what, status) => {
      await workedOn();
      const hers = await (what === "a message" ? t.personWrites() : sheAnswers());
      await isRefused(() => reopens(theRun(t.yRun), status));
      expect(await t.heard(hers)).toBe(true);
      expect(await t.hearers(hers)).toEqual([t.worker]);
    }, 60_000);
    it("goes through to todo while a message waits, and she is heard all the same", async () => {
      await workedOn();
      const hers = await t.personWrites();
      await goesThrough(await reopens(theRun(t.yRun), "todo"), "todo");
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    it.each(["todo", "backlog"] as const)("goes through when nobody waits, and for a person while an answer waits (%s)", async status => {
      await workedOn();
      await goesThrough(await reopens(theRun(t.yRun), status), status);
      t = await waitingMessages(database);
      await workedOn();
      await sheAnswers();
      await goesThrough(await reopens(herself(), status), status);
    }, 60_000);
  });

  // A deleted task would take her words with it. An agent can't delete a task with anything on it, whether or not somebody waits.
  describe("and to delete the task", () => {
    const deletes = (server: Parameters<typeof request>[0]) => request(server).delete(`/api/issues/${t.x}`);
    it.each(["a message", "an answer"] as const)("is refused while %s waits, and she is heard afterwards", async what => {
      const hers = await (what === "a message" ? t.personWrites() : sheAnswers());
      const answer = await deletes(t.as(t.yRun));
      expect([answer.status, answer.body.details?.code], JSON.stringify(answer.body)).toEqual([403, "task_record_kept"]);
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    it("goes through when nobody waits, and for a person while a message waits", async () => {
      await t.personWrites();
      expect((await deletes(t.asPerson())).status).toBe(200);
      expect(await t.task()).toBeUndefined();
      t = await waitingMessages(database);
      expect((await deletes(t.as(t.yRun))).status).toBe(200);
      expect(await t.task()).toBeUndefined();
    }, 60_000);
  });

  // The agent stays, but this way sets a status as well, to do if none is named. That throws an answer's start away.
  describe("by the short way /handoff, without another agent,", () => {
    it.each([["an answer", {}], ["an answer", { status: "backlog" }], ["a message", { status: "backlog" }]] as const)("is refused while %s waits (%j), and she is heard afterwards", async (what, body) => {
      await workedOn();
      const hers = await (what === "an answer" ? sheAnswers() : t.personWrites());
      await isRefused(() => short(theRun(t.yRun), "handoff", body));
      expect(await t.heard(hers)).toBe(true);
      expect(await t.hearers(hers)).toEqual([t.worker]);
    }, 60_000);
    it("goes through while a message waits and the task stays to do, and she is heard all the same", async () => {
      await workedOn();
      const hers = await t.personWrites(), answer = await short(theRun(t.yRun), "handoff", {});
      expect(answer.status, JSON.stringify(answer.body).slice(0, 300)).toBe(200);
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
  });

  // Three more short ways write the task themselves: a question to a person or to an agent blocks it, and a dependency is a new blocker.
  describe("by the short ways that block the task,", () => {
    const ways = { ask: async () => ({ question: "Which list?" }), confirm: async () => ({ prompt: "Shall I send it?" }), dependencies: async () => ({ add: [(await t.db.insert(issues).values({ companyId: t.companyId,
      title: "Task Z", status: "todo", assigneeAgentId: t.colleague, responsibleUserId: t.person }).returning())[0]!.id] }) };
    const names = Object.keys(ways) as (keyof typeof ways)[];
    it.each(names.flatMap(way => (["a message", "an answer"] as const).map(what => [way, what] as const)))("/%s is refused while %s waits, and she is heard afterwards", async (way, what) => {
      await workedOn();
      const hers = await (what === "a message" ? t.personWrites() : sheAnswers()), body = await ways[way]();
      await isRefused(() => short(theRun(t.yRun), way, body));
      expect(await t.heard(hers)).toBe(true);
      expect(await t.hearers(hers)).toEqual([t.worker]);
    }, 60_000);
    it.each(names)("/%s goes through when nobody waits, and for a person while a message waits", async way => {
      const first = await short(theRun(t.yRun), way, await ways[way]());
      expect(first.status, JSON.stringify(first.body).slice(0, 300)).toBe(200);
      await set({ status: "in_progress" });
      await t.personWrites();
      const second = await short(herself(), way, await ways[way]());
      expect(second.status, JSON.stringify(second.body).slice(0, 300)).toBe(200);
    }, 60_000);
  });

  // A task that goes to somebody else leaves the start behind that is to bring her words to the agent it had.
  describe("and to hand the task on", () => {
    const to = { "another agent": () => ({ assigneeAgentId: t.colleague }), "another agent, as something to do": () => ({ assigneeAgentId: t.colleague, status: "todo" }), "a person": () => ({ assigneeAgentId: null, assigneeUserId: t.person }), "nobody": () => ({ assigneeAgentId: null }) };
    it.each(Object.keys(to) as (keyof typeof to)[])("to %s is refused, and she is heard afterwards by the task's own agent", async whom => {
      const hers = await t.personWrites();
      await isRefused(() => request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send(to[whom]()));
      expect(await t.heard(hers)).toBe(true);
      expect(await t.hearers(hers), "once, by the agent that has the task").toEqual([t.worker]);
    }, 60_000);
    it("is refused also while the agent has no free place for her run", async () => {
      const close = await t.opens(2); // One for the run elsewhere, one for the run on task Y.
      try {
        const hers = await t.personWrites();
        await isRefused(() => request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send(to["another agent"]()));
        await t.end(t.yRun);
        await t.db.update(issues).set({ status: "done", completedAt: new Date(), checkoutRunId: null, executionRunId: null }).where(eq(issues.id, t.y));
        expect(await t.listens(hers, 25_000)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      } finally { await close(); }
    }, 60_000);
    it("is refused for a lead, and the task's own run isn't stopped", async () => {
      const server = await lead(), own = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
      const hers = await t.personWrites();
      await isRefused(() => request(server).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague }));
      await t.end(own);
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    // A paused agent reads nothing until somebody resumes it. The words travel with the task (hand-over.fork.ts), so whoever gets it can answer.
    it.each(["the task's page", "/assign", "/handoff"] as const)("goes through when its agent has been paused since, by %s, and the new agent hears her", async way => {
      const server = await lead(), hers = await t.personWrites();
      await t.db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""], cwd: tmpdir() } }).where(eq(agents.id, t.colleague));
      const [leadRun] = await t.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, t.colleague));
      await t.db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, t.worker));
      const answer = way === "the task's page" ? await request(server).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague })
        : await short(theRun(t.yRun), way === "/assign" ? "assign" : "handoff", way === "/assign" ? { assigneeAgentId: t.colleague } : { assignee: "Colleague" });
      expect(answer.status, JSON.stringify(answer.body).slice(0, 300)).toBe(200);
      expect((await t.task()).assigneeAgentId).toBe(t.colleague);
      // The colleague was the lead that handed it on. Its own turn is over now.
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, leadRun!.id));
      expect(await t.heard(hers, 60_000)).toBe(true);
      expect(await t.hearers(hers), "once, by the agent that has the task now").toEqual([t.colleague]);
    }, 90_000);
    it("a paused agent's task still can't be closed while her message waits", async () => {
      const server = await lead();
      await t.personWrites();
      await t.db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, t.worker));
      await isRefused(() => change(server, { status: "done" }));
      await isRefused(() => change(server, { status: "cancelled", assigneeAgentId: t.colleague }));
    }, 60_000);
    it.each(["nobody", "a person"] as const)("a paused agent's task can't go to %s while her message waits, and she is heard after the resume", async whom => {
      const server = await lead(), hers = await t.personWrites();
      await t.db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date(), adapterConfig: { command: process.execPath, args: ["-e", ""], cwd: tmpdir() } }).where(eq(agents.id, t.worker));
      await isRefused(() => request(server).patch(`/api/issues/${t.x}`).send(to[whom]()));
      await t.db.update(agents).set({ status: "idle", pauseReason: null, pausedAt: null }).where(eq(agents.id, t.worker));
      expect(await t.heard(hers)).toBe(true);
      expect(await t.hearers(hers)).toEqual([t.worker]);
    }, 60_000);
    it("the agents' own tool may take a task away from a paused agent", async () => {
      const hers = await t.personWrites();
      await t.db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, t.worker));
      const [task] = await t.db.select().from(issues).where(eq(issues.id, t.x));
      await expect(createReassignmentStop(t.db, { getRun: async () => null, cancelRunInternal: async () => null } as never)({ companyId: t.companyId, issueId: t.x, runId: null } as never)).resolves.toBeUndefined();
      expect((await t.db.select().from(issues).where(eq(issues.id, t.x)))[0]).toEqual(task);
      expect((await t.carrying(hers)).length).toBeGreaterThan(0);
    }, 60_000);
    it.each([["assign", {}], ["assign", { force: true }], ["handoff", {}]] as const)("by the short way /%s %j is refused, and she is heard afterwards", async (way, more) => {
      const server = theRun(t.yRun), hers = await t.personWrites();
      await lead();
      await isRefused(() => short(server, way, { ...(way === "assign" ? { assigneeAgentId: t.colleague } : { assignee: "Colleague" }), ...more }));
      expect(await t.heard(hers)).toBe(true);
      expect(await t.hearers(hers)).toEqual([t.worker]);
    }, 60_000);
    // This way sets the status too, also when the task keeps its agent.
    it.each([[{}, "backlog"], [{ force: true }, "in_progress"]] as const)(
      "an answer waits: the short way /assign %j is refused although the task keeps its agent (it is %s), and she is heard afterwards", async (more, status) => {
        await workedOn();
        await lead();
        const holder = "force" in more ? await t.run(null) : null;
        if (holder) await t.enter(t.x, { checkoutRunId: holder, executionRunId: holder });
        const hers = await sheAnswers();
        await set({ status });
        await isRefused(() => short(theRun(t.yRun), "assign", { assigneeAgentId: t.worker, ...more }));
        await set({ status: "in_progress" });
        if (holder) await t.end(holder);
        expect(await t.heard(hers)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      }, 60_000);
    it.each([["handoff", "nobody"], ["assign", "nobody"], ["handoff", "a message"], ["assign", "a message"]] as const)("the short way /%s goes through to do for the agent it has when %s waits", async (way, waits) => {
      await workedOn();
      await lead();
      const hers = waits === "a message" ? await t.personWrites() : null;
      if (way === "assign") await set({ status: "backlog" });
      await goesThrough(await short(theRun(t.yRun), way, way === "assign" ? { assigneeAgentId: t.worker } : {}), "todo");
      if (hers) expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    it("goes through when nobody waits, for a person, and for the task's own run", async () => {
      expect((await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague })).status).toBe(200);
      await set({ assigneeAgentId: t.worker, status: "in_progress", executionRunId: null, checkoutRunId: null });
      for (const way of ["assign", "handoff"] as const) {
        const answer = await short(theRun(t.yRun), way, way === "assign" ? { assigneeAgentId: t.colleague } : { assignee: "Colleague" });
        expect(answer.status, JSON.stringify(answer.body).slice(0, 300)).toBe(200);
        expect((await t.task()).assigneeAgentId).toBe(t.colleague);
        await set({ assigneeAgentId: t.worker, status: "in_progress", executionRunId: null, checkoutRunId: null });
      }
      await t.dropFollowUps();
      await t.personWrites();
      expect((await request(t.asPerson()).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague })).status).toBe(200);
      await set({ assigneeAgentId: t.worker, status: "in_progress" });
      await t.dropFollowUps();
      const own = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
      await t.personWrites();
      expect((await request(t.as(own)).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: null, assigneeUserId: t.person })).status).toBe(200);
    }, 60_000);

    // The agent's own tool stops the task's run first and saves then. It is asked before the one and at the other.
    describe("by the agent's tool reassign_task", () => {
      async function tool(afterStop?: () => Promise<unknown>) {
        const own = await t.run(t.x, { resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
        await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
        await t.db.update(agents).set({ role: "ceo" }).where(eq(agents.id, t.worker));
        const stop = createReassignmentStop(t.db, { getRun: t.heartbeat.getRun, cancelRunInternal: t.heartbeat.cancelRun });
        const authority = new PaperclipRunnerToolAuthority(t.db, { companyId: t.companyId, agentId: t.worker, issueId: t.y, runId: t.yRun, enqueueWakeup: t.heartbeat.wakeup,
          stopTaskForReassignment: async target => { await stop(target); await afterStop?.(); } });
        const hands = async () => authority.execute({ tool: "reassign_task", callId: randomUUID(), arguments: { taskId: t.x, assigneeActorId: t.colleague, expectedAssigneeActorId: t.worker,
          expectedStatusVersion: (await t.task()).statusVersion, reason: "It fits you better.", idempotencyKey: randomUUID() } })
          .then(() => ({ status: 200, body: {} }), (error: { status?: number; details?: { code?: string }; message?: string }) => ({ status: error.status ?? 0, body: { details: error.details, error: error.message } }));
        return { own, hands };
      }
      it("is refused, the task's own run isn't stopped, and she is heard afterwards", async () => {
        const { own, hands } = await tool(), hers = await t.personWrites();
        await isRefused(hands);
        await t.end(own);
        expect(await t.heard(hers)).toBe(true);
        expect(await t.hearers(hers)).toEqual([t.worker]);
      }, 60_000);
      it("is refused also when her message comes between the stop and the save", async () => {
        const { hands } = await tool(async () => { await t.personWrites(); });
        expect(await hands()).toMatchObject({ status: 409, body: { details: { code: "person_message_waits" } } });
        expect((await t.task()).assigneeAgentId).toBe(t.worker);
      }, 60_000);
      it("goes through when nobody waits", async () => {
        const { hands } = await tool();
        expect(await hands()).toEqual({ status: 200, body: {} });
        expect((await t.task()).assigneeAgentId).toBe(t.colleague);
      }, 60_000);
    });
  });

  // Given back, the task has no agent any more. The start that is to bring her words has nobody to bring them to.
  describe("and to give the task back", () => {
    const back = (server: Parameters<typeof request>[0]) => request(server).post(`/api/issues/${t.x}/release`).send({});
    it("is refused, and she is heard afterwards", async () => {
      const hers = await t.personWrites();
      await isRefused(() => back(t.as(t.yRun)));
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    it("is refused for a run that holds the task and works on another one, and she is heard once that run is over", () => heldByARealRun(other => back(t.as(other))), 120_000);
    it("goes through when nobody waits, for a person, for the task's own run, and on a closed task", async () => {
      await goesThrough(await back(t.as(t.yRun)), "todo");
      expect((await t.task()).assigneeAgentId).toBe(null);
      const again = () => set({ assigneeAgentId: t.worker, status: "in_progress", executionRunId: null, checkoutRunId: null });
      await again();
      await t.personWrites();
      await goesThrough(await back(t.asPerson()), "todo");
      await again();
      await t.dropFollowUps();
      const own = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
      await t.personWrites();
      await goesThrough(await back(t.as(own)), "todo");
      await again();
      await set({ status: "done", completedAt: new Date() });
      await goesThrough(await back(t.as(t.yRun)));
      expect((await t.task()).assigneeAgentId, "a closed task keeps its agent").toBe(t.worker);
    }, 60_000);
  });

  describe("by deciding the task's recovery", () => {
    const recovery = async () => (await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.x, kind: "stranded_assigned_issue", status: "active",
      ownerType: "agent", ownerAgentId: t.worker, previousOwnerAgentId: t.worker, returnOwnerAgentId: t.worker, cause: "stranded_assigned_issue",
      fingerprint: `recovery-${randomUUID()}`, evidence: {}, nextAction: "Look at the task, and close it or go on." }).returning())[0]!;
    const decides = (server: Parameters<typeof request>[0], actionId: string, sourceIssueStatus = "done") => request(server).post(`/api/issues/${t.x}/recovery-actions/resolve`)
      .send({ actionId, outcome: "restored", sourceIssueStatus, resolutionNote: "Finished." });

    it("is refused, the recovery stays open, and she is heard afterwards", async () => {
      const { id } = await recovery(), hers = await t.personWrites();
      await isRefused(() => decides(t.as(t.yRun), id));
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);
    it("goes through when nobody waits, and for a person also when a message waits", async () => {
      await goesThrough(await decides(t.as(t.yRun), (await recovery()).id));
      await set({ status: "in_progress", completedAt: null });
      const { id } = await recovery();
      await t.personWrites();
      await goesThrough(await decides(t.asPerson(), id));
    }, 60_000);
  });

  describe("goes through, as before,", () => {
    it("when nobody waits", async () => { await goesThrough(await byY({ status: "done" })); });
    it("when only another agent's message waits", async () => { await t.agentWrites(); await goesThrough(await byY({ status: "done" })); });
    it("for a person, while a message waits", async () => { await t.personWrites(); await goesThrough(await change(t.asPerson(), { status: "done" })); });
    it("for the task's own run, and she is heard after it", async () => {
      const own = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
      const hers = await t.personWrites();
      await goesThrough(await change(t.as(own), { status: "done" }));
      await t.end(own);
      expect(await t.heard(hers)).toBe(true);
    }, 60_000);

    describe("when nobody brings her message any more:", () => {
      it("a person has stopped the run that had it", async () => {
        const hers = await t.personWrites(), carrier = await carrierOf(hers);
        await t.heartbeat.cancelRun(carrier.id, "Stopped", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.person } });
        expect((await carrierOf(hers)).status).toBe("cancelled");
        await goesThrough(await byY({ status: "done" }));
      }, 60_000);
      it("its run failed, the task is blocked, and nothing goes on there", async () => {
        const hers = await t.personWrites(), carrier = await carrierOf(hers);
        await falls(carrier.id);
        await set({ status: "blocked", executionRunId: null });
        await goesThrough(await byY({ status: "done" }));
      }, 60_000);
      it("its run failed, and a later run has worked on the task since", async () => {
        const hers = await t.personWrites(), carrier = await carrierOf(hers);
        await falls(carrier.id);
        await t.enter(t.x, { checkoutRunId: null, executionRunId: null });
        await t.run(t.x, { status: "succeeded", finishedAt: new Date(), createdAt: new Date(Date.now() + 1_000) });
        await goesThrough(await byY({ status: "done" }));
      }, 60_000);
      it("its agent is gone for good", async () => {
        const server = await lead(), own = await t.run(t.x);
        await set({ status: "in_review", executionRunId: own });
        await t.personWrites();
        await t.end(own);
        await set({ executionRunId: null });
        await isRefused(() => change(server, { status: "cancelled" }));
        await t.db.update(agents).set({ status: "terminated" }).where(eq(agents.id, t.worker));
        await goesThrough(await change(server, { status: "cancelled" }), "cancelled");
      }, 60_000);
      it("the task has gone to another agent, and what waited for the first one is left over", async () => {
        const own = await t.run(t.x);
        await set({ status: "in_review", executionRunId: own });
        await t.agentWrites();
        await t.personWrites();
        await t.end(own);
        await set({ assigneeAgentId: t.colleague, executionRunId: null });
        expect((await t.wakesOf()).filter(wake => wake.status === "deferred_issue_execution").map(wake => wake.agentId)).toEqual([t.worker]);
        await goesThrough(await change(t.as(await t.run(null, { agentId: t.colleague }), t.colleague), { status: "done" }));
      }, 60_000);
    });
  });
});
