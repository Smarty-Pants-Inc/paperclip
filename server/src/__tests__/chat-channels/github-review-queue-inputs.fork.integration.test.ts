// Fork: pushes, comments and mentions that arrive while an automatic review still waits for its turn.
import { randomUUID } from "node:crypto";
import type { AddressInfo } from "node:net";
import express from "express";
import request from "supertest";
import { and, asc, eq, inArray, isNotNull, ne, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, chatGitHubReviews, companies, companyMemberships, createDb,
  heartbeatRuns, issueApprovals, issueRecoveryActions } from "@paperclipai/db";
import { expect, it, onTestFinished, vi } from "vitest";
import { chatWebhookBodyParser } from "../../middleware/chat-webhook-body.js";
import { errorHandler } from "../../middleware/index.js";
import { approvalRoutes } from "../../routes/approvals.js";
import { chatWebhookRoutes } from "../../routes/chat-channels.js";
import { issueRoutes } from "../../routes/issues.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { registerChatQueueWork } from "../../services/chat-delivery-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { boardActor, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// Each letter is one arrival: a push (B<A means B over A), an owner's or member's comment (P/Q),
// a PR mention (M), an approval (V), a child's completion (W), or another agent's comment (G).
// "run" frees the slot before the next arrival. "read" delivers the last push during the head lookup.
const cases: [string, string, ("stale" | "accepted" | "saved" | "restart" | "metadata")?][] = [
  ["A run V", "A"],
  ["A run W", "A"],
  ["A G P run B<A", "B"],
  ["A P G run B<A", "B", "metadata"],
  ["A V run B<A", "B"],
  ["A V B<A", "B"],
  ["A W P V B<A", "B"],
  ["A G V M B<A", "B"],
  ["A B<A P Q G V W M V", "B"],
  ["A P V B<A A<B", "A"],
  ["A B<A A<B run V V", "A"],
  ["A run B<A G W V P", "B"],
  ["A P B<A read A<B", "A"],
  ["A P B<A read C<B", "C"],
  ["A V B<A read A<B", "A", "accepted"],
  ["A G read B<A", "B", "saved"],
  ["A M B<A", "B", "restart"],
  ["A V B<A A<B", "B", "stale"],
  ["A B<A C<B run A<C", "A"],
];

describeEmbeddedPostgres("automatic reviews that wait for their turn", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  it.each(cases)("%s, live head %s", async (steps, live, mode) => {
    const db = h.db;
    const f = await reviews.publicationRetryFixture();
    const { companyId, assignedAgentId: agentId } = f, issueId = f.conversation.issueId!;
    vi.stubEnv("GITHUB_BOT_USER_ID", "800001");
    onTestFinished(() => { vi.unstubAllEnvs(); });
    // The fixture opened the pull request with a mention of its own. That turn is over.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
    const [seed] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
    await db.update(agentWakeupRequests).set({ status: "completed", runId: f.run.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, seed!.id));
    await Promise.all([...h.fixtureServices].map(service => service.shutdown()));
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    const commits: Record<string, string> = { A: "e".repeat(40), B: "d".repeat(40), C: "c".repeat(40), [live]: f.head };
    let whileAsked: (() => Promise<void>) | undefined;
    let inFlight: Promise<void> | undefined;
    f.setSupplementalProviderFetch(async (input, init) => {
      const reading = String(input).endsWith("/pulls/418");
      // Commit the arrival before the dispatcher can use this read.
      if (reading && whileAsked) {
        const arrive = whileAsked;
        whileAsked = undefined;
        inFlight = arrive();
      }
      if (reading) await inFlight;
      const response = await f.provider(input, init);
      if (reading && response && mode === "stale") {
        return Response.json({ ...await response.json() as object, head: { sha: commits.A } });
      }
      return response;
    });

    const names = new Map<string, string>();
    const turns: string[] = [];
    const heartbeat = heartbeatService(db);
    // In the ingress race, GitHub has our 202 before we read the event.
    const deferWebhookProcessing = mode === "accepted";
    const chat = chatChannelService(db, { heartbeat, fetch: f.providerFetch, publicBaseUrl: "https://paperclip.example.test", deferWebhookProcessing });
    const controllers = [heartbeat];
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); await chat.shutdown(); });
    let running = () => {}, goOn = () => {};
    const firstRuns = new Promise<void>(resolve => { running = resolve; });
    let hold: Promise<void> | undefined;
    const app = express();
    app.use("/api/chat-webhooks", chatWebhookBodyParser);
    app.use(chatWebhookRoutes(chat));
    app.use(express.json());
    // The reviewer. Its process calls in from inside its turn, does what the turn asks for, and ends.
    app.post("/reviewer/:runId", async (req, res) => {
      if (mode === "stale") f.setSupplementalProviderFetch(f.provider);
      const [run] = await h.readHeartbeatRunsById(req.params.runId);
      const context = run!.contextSnapshot ?? {};
      const given = [...(context.wakeCommentIds ?? []) as string[], context.approvalId, context.completedChildIssueId]
        .filter(Boolean).map(id => names.get(String(id)) ?? "unknown");
      running();
      await hold;
      if (!given.some(name => /^[ABC]/.test(name))) {
        if (given.length) turns.push(`${given.join(" ")}: read`);
        // Give the final non-review turn a disposition too. Otherwise recovery
        // correctly reports a process that left an open task without a next step.
        if (!(await receipts()).some(row => row.status === "deferred_issue_execution")) {
          await request(app).patch(`/api/issues/${issueId}`).set("x-reviewer", "yes").set("x-run", run!.id)
            .send({ status: "done" }).expect(200);
        }
      } else {
        const session = { companyId, agentId, issueId, runId: run!.id };
        if (mode === "metadata" && given.includes("A1")) {
          await expect(f.service.execute(session, "read_pull_request", { section: "metadata" }))
            .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded" } });
          turns.push(`${given.join(" ")}: stopped`);
          res.sendStatus(204);
          return;
        }
        const begun = await f.service.execute(session, "begin_review", { reviewedCommit: f.head }) as { status?: string };
        if (begun.status !== "superseded") {
          await f.service.execute(session, "submit_review", f.assessment);
          // The reviewer closes the task even when more input waits.
          await request(app).patch(`/api/issues/${issueId}`).set("x-reviewer", "yes").set("x-run", run!.id)
            .send({ status: "done" }).expect(200);
        }
        turns.push(`${given.join(" ")}: ${begun.status === "superseded" ? "stopped" : "reviewed"}`);
      }
      res.sendStatus(204);
    });
    const member = `member-${companyId}`;
    await db.insert(authUsers).values({ id: member, email: `${member}@example.test`, name: "Second member", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: member, status: "active", membershipRole: "operator" });
    app.use((req, _res, next) => {
      req.actor = req.get("x-reviewer")
        ? { type: "agent", source: "agent_key", companyId, agentId: req.get("x-peer") ?? agentId, runId: req.get("x-run") }
        : boardActor(companyId, req.get("x-member") ?? "owner-user");
      next();
    });
    app.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: chat }), approvalRoutes(db));
    app.use(errorHandler);
    const server = app.listen(0, "127.0.0.1");
    await new Promise(resolve => server.once("listening", resolve));
    onTestFinished(() => { server.closeAllConnections(); server.close(); });
    const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    vi.stubEnv("PAPERCLIP_API_URL", origin);
    await db.update(agents).set({ adapterType: "process", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      adapterConfig: { command: process.execPath, args: ["-e",
        `fetch("${origin}/reviewer/" + process.env.PAPERCLIP_RUN_ID, { method: "POST" }).then(r => process.exit(r.ok ? 0 : 1), () => process.exit(1))`] },
    }).where(eq(agents.id, agentId));
    // Another task of the same agent holds its only slot.
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();

    const receipts = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
      ne(agentWakeupRequests.id, seed!.id))).orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
    const named = async (name: string) => (await receipts()).find(row => names.get(row.id) === name)!;
    const commentOf = (row: typeof agentWakeupRequests.$inferSelect) => String(row.payload?.commentId ?? row.payload?.wakeCommentId);
    const deliver = async (event: string, payload: Record<string, unknown>) => {
      const signed = github.signedGitHubWebhookRequest({ event, delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: {
        installation: { id: 2468 }, sender: { id: 42, login: "octocat", type: "User" },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } }, ...payload } });
      const body = await signed.text();
      const send = () => request(app).post(`/api/chat-webhooks/${f.endpoint.publicId}/github`)
        .set(Object.fromEntries(signed.headers)).send(body);
      await send().expect(202);
    };
    const pull = (sha: string, body = "") => ({ number: 418, title: "Review", body, state: "open", draft: false, labels: [],
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha }, user: { id: 42, login: "octocat", type: "User" } });
    const freeSlot = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    };

    const counts: Record<string, number> = {}, approved: string[] = [];
    const arrive = async (step: string) => {
      if (step === "run") {
        hold = new Promise(resolve => { goOn = resolve; });
        await freeSlot();
        await firstRuns;
        // A review turn of the Runner is native, and a push is offered to it first. This one takes none.
        await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId })
          .where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running")));
        return;
      }
      const [kind, over] = step.split("<") as [string, string | undefined];
      const known = new Set((await receipts()).map(row => row.id));
      const typed = /^[PQVWG]$/.test(kind);
      let subject: string | undefined;
      if (kind === "G") {
        const [peer] = await db.insert(agents).values({ companyId, name: "Peer", role: "engineer", status: "idle",
          adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: {} }).returning();
        const [own] = await db.insert(heartbeatRuns).values({ companyId, agentId: peer!.id, status: "running", startedAt: new Date() }).returning();
        const posted = await request(app).post(`/api/issues/${issueId}/comments`).set("x-reviewer", "yes").set("x-peer", peer!.id)
          .set("x-run", own!.id).send({ body: "Check the release notes too." }).expect(201);
        subject = String(posted.body.id);
      } else if (kind === "P" || kind === "Q") await request(app).post(`/api/issues/${issueId}/comments`).set("x-member", kind === "Q" ? member : "owner-user")
        .send({ body: "Please also check the changelog." }).expect(201);
      else if (kind === "V") {
        const asked = await request(app).post(`/api/companies/${companyId}/approvals`).set("x-reviewer", "yes")
          .send({ type: "request_board_approval", payload: { title: "Run the slow tests?", summary: "They take an hour." }, issueIds: [issueId] }).expect(201);
        approved.push(subject = String(asked.body.id));
        await request(app).post(`/api/approvals/${subject}/approve`).send({}).expect(200);
      } else if (kind === "W") {
        const child = await request(app).post(`/api/companies/${companyId}/issues`).send({ title: "Collect the logs", parentId: issueId }).expect(201);
        subject = String(child.body.id);
        await request(app).patch(`/api/issues/${subject}`).send({ status: "done" }).expect(200);
      } else if (kind === "M") await deliver("issue_comment", { action: "created",
        issue: { ...pull(f.head), pull_request: { url: "https://api.github.com/repos/paperclipai/paperclip/pulls/418" } },
        comment: { id: 71, body: `@${f.endpoint.botUsername} what about the docs?`, user: { id: 42, login: "octocat", type: "User" },
          html_url: "https://github.com/paperclipai/paperclip/pull/418#issuecomment-71", author_association: "MEMBER",
          created_at: new Date().toISOString(), updated_at: new Date().toISOString() } });
      else await deliver("pull_request", { action: "synchronize", ...(over ? { before: commits[over] } : {}), pull_request: pull(commits[kind]!) });
      // A second comment behind a saved first one also writes the first one's own receipt.
      const added = async () => (await receipts()).filter(row => !known.has(row.id) && !names.has(commentOf(row)));
      const name = `${kind}${counts[kind] = (counts[kind] ?? 0) + 1}`;
      if (subject) {
        // A request with no comment can also be saved in the request of someone else.
        names.set(subject, name);
        await expect.poll(async () => (await receipts()).some(row => JSON.stringify(row.payload).includes(subject)), { timeout: 10_000 }).toBe(true);
        for (const row of await added()) names.set(row.id, name);
        return;
      }
      await expect.poll(added, { timeout: 10_000 }).toHaveLength(1);
      const [receipt] = await added();
      names.set(receipt!.id, name);
      names.set(commentOf(receipt!), name);
      if (!typed) await expect.poll(async () => (await h.readChatActionsById(receipt!.id))[0]?.status, { timeout: 10_000 }).toBe("processed");
    };
    const [before, during] = steps.split(" read ");
    for (const step of before!.split(" ")) await arrive(step);
    if (steps.includes("run")) {
      await db.update(heartbeatRuns).set({ runtimeMode: "legacy", nativeIssueId: null })
        .where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running")));
      goOn();
    } else {
      expect(await named(steps.slice(0, 1) + "1")).toMatchObject({ status: "queued", runId: expect.any(String) });
      if (mode === "accepted" || mode === "saved") {
        // The real dispatch worker must wake from the commit; do not manually request a second claim after the slot frees.
        const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
        onTestFinished(() => work.stop());
        await heartbeat.registerQueuedRunDispatchWork(work, () => true).ready;
        // The server's own worker also takes an admission up again that lost its turn to the claim.
        if (deferWebhookProcessing) await registerChatQueueWork(work, { queue: DELIVERY_QUEUES.chatInbound,
          run: () => chat.processQueuedDeliveries(), next: () => chat.nextInboundDeliveryAt() }, () => true).ready;
        const [table, column, held] = mode === "accepted"
          ? ["chat_actions", "status", "new.kind = 'github_webhook_ingress' and old.status = 'received' and new.status = 'processing'"]
          : ["chat_actions", "status", "new.kind = 'inbound_wakeup' and old.status = 'processing' and new.status = 'processed'"];
        const key = parseInt(companyId.slice(0, 7), 16);
        await db.execute(sql.raw(`create function hold_step_${key}() returns trigger language plpgsql as $$
          begin perform pg_advisory_xact_lock(${key}); return new; end; $$`));
        await db.execute(sql.raw(`create trigger hold_step_${key} before update of ${column} on ${table} for each row
          when (new.company_id = '${companyId}' and ${held}) execute function hold_step_${key}()`));
        const sourceId = (await named("A1")).runId!;
        let delivery: Promise<void> | undefined;
        await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(${key})`);
          delivery = arrive(during!);
          await expect.poll(async () => (await db.execute(sql`select 1 from pg_locks where locktype='advisory'
            and classid=0 and objid=${key} and not granted`)).length, { timeout: 10_000 }).toBe(1);
          await freeSlot();
          expect.soft((await h.readHeartbeatRunsById(sourceId))[0]?.status).toBe("queued");
        });
        await delivery;
      } else {
        if (during) whileAsked = () => arrive(during);
        if (mode === "restart") whileAsked = async () => { await chat.shutdown(); };
        await freeSlot();
        if (mode === "restart") {
          expect((await named("A1")).status).toBe("skipped");
          expect((await named("B1")).status).toBe("deferred_issue_execution");
          const database = createDb(h.connectionString);
          const worker = heartbeatService(database);
          const inbound = chatChannelService(database, { heartbeat: worker, fetch: f.providerFetch });
          onTestFinished(async () => { await worker.drainActiveRunExecutions(); await inbound.shutdown(); await database.$client.end(); });
          controllers.push(worker);
          await worker.resumeDeferredExecutionReceipts({ companyId, onError: error => { throw error; } });
        }
      }
    }

    // Every request, comment and mention has ended, and nothing runs or waits any more.
    await expect.poll(async () => {
      const open = (await receipts()).filter(row => names.has(row.id) && ["queued", "claimed", "deferred_issue_execution"].includes(row.status));
      const live = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), inArray(heartbeatRuns.status, ["queued", "running"])));
      return [...open.map(row => names.get(row.id)), ...live.map(row => row.status)];
    }, { timeout: 60_000 }).toEqual([]);

    // A completion can schedule a follow-up just after the last running row goes away.
    // Keep the reviewer endpoint open until that work has finished, too.
    for (const controller of controllers) await controller.drainActiveRunExecutions();
    const failed = await db.select({ id: heartbeatRuns.id, code: heartbeatRuns.errorCode }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "failed")));
    expect(failed).toEqual([]);
    if (!steps.includes("run") && mode !== "stale" && live !== "A") {
      const first = await named("A1");
      expect(await h.readHeartbeatRunsById(first.runId!)).toMatchObject([{
        status: "cancelled", startedAt: null, errorCode: "github_review_superseded",
      }]);
    }
    const completed = await db.select().from(chatGitHubReviews).where(and(eq(chatGitHubReviews.endpointId, f.endpoint.id), isNotNull(chatGitHubReviews.assessment)));
    expect(completed.map(row => [row.headSha, row.state]), turns.join(" | ")).toEqual([[f.head, "completed"]]);
    const delivered = turns.filter(turn => !turn.endsWith("stopped")).flatMap(turn => turn.split(":")[0]!.split(" "));
    const inputs = (arrivals: string[]) => arrivals.filter(name => /^[PQVMWG]/.test(name)).sort();
    const expectedInputs = Object.entries(counts).flatMap(([kind, count]) => Array.from({ length: count }, (_, i) => kind + (i + 1)));
    const results = (await receipts()).map(row => [names.get(row.id), row.status, row.error].filter(Boolean).join(":"));
    expect(inputs(delivered), [...turns, ...results].join(" | ")).toEqual(inputs(expectedInputs));
    expect(turns.filter(turn => turn.endsWith("reviewed"))).toHaveLength(1);
    if (mode !== "stale" && !steps.includes("run")) expect(turns.filter(turn => turn.endsWith("stopped"))).toEqual([]);
    expect((await db.select().from(issueApprovals).where(eq(issueApprovals.issueId, issueId))).map(row => row.approvalId).sort()).toEqual(approved.sort());
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, companyId))).toEqual([]);
  }, 120_000);
});
