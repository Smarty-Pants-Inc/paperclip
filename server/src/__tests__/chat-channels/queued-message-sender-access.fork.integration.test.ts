// test-budget:allow-standalone-db: the chat harness owns one database; each case is one company with real child processes.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatActions, chatEndpoints, chatExternalPrincipals, chatIdentityLinks, companies, companyMemberships,
  heartbeatRuns, issues } from "@paperclipai/db";
import { accessService } from "../../services/access.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { extractWakeCommentIds, heartbeatService } from "../../services/heartbeat.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";

// A chat message can wait before its run starts: for a server slot, or behind the task's running turn. The run's
// claim asks the chat again whether each message's sender may still start work, and drops only the messages whose
// sender may not. When none is left on a task in review, the run's setup asks the same question and fails it.
// Real PostgreSQL, chat service, heartbeat and child processes; the slot is held by a real turn.
describeEmbeddedPostgres("the sender of a queued chat message at the start of its run", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);
  const wait = { timeout: 60_000, interval: 50 };
  const DENIED = "agent_interaction_delivery_denied";

  /** Every turn records its run id. The first one then holds its slot until `release`. */
  function turns() {
    const dir = mkdtempSync(path.join(tmpdir(), "queued-sender-"));
    const [fifo, gate, ready, ran] = ["release", "gate", "ready", "ran"].map(name => path.join(dir, name));
    execFileSync("mkfifo", [fifo!]);
    writeFileSync(gate!, ""); writeFileSync(ran!, "");
    const script = `const fs=require("fs");fs.appendFileSync(${JSON.stringify(ran)},process.env.PAPERCLIP_RUN_ID+"\\n");`
      + `if(fs.existsSync(${JSON.stringify(gate)})){fs.unlinkSync(${JSON.stringify(gate)});fs.writeFileSync(${JSON.stringify(ready)},"");`
      + `fs.readFileSync(${JSON.stringify(fifo)});}`;
    return {
      adapter: { adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script] } },
      holding: () => vi.waitFor(() => expect(existsSync(ready!)).toBe(true), wait),
      release: () => writeFile(fifo!, "go"),
      executed: () => readFileSync(ran!, "utf8").split("\n").filter(Boolean),
    };
  }

  const runsOf = (issueId: string) => h.db.select().from(heartbeatRuns)
    .where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`).orderBy(asc(heartbeatRuns.createdAt));

  async function company(fixture: { companyId: string }, adapter: ReturnType<typeof turns>["adapter"]) {
    await h.db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, fixture.companyId));
    await h.db.update(agents).set({ ...adapter, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 5 } } })
      .where(eq(agents.companyId, fixture.companyId));
    const heartbeat = heartbeatService(h.db, { runtimeEnv: {} });
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); vi.unstubAllEnvs(); });
    return heartbeat;
  }

  /** One server slot, held by another agent's turn on an ordinary task. The file's cases share the slot, and a run
   * an earlier case left waiting starts first. So the scheduler makes its passes until no run of this case waits. */
  async function fullServer(companyId: string, agentId: string, heartbeat: ReturnType<typeof heartbeatService>, turn: ReturnType<typeof turns>) {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    const [task] = await h.db.insert(issues).values({ companyId, title: "Long task", status: "todo", assigneeAgentId: agentId }).returning();
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: task!.id },
      requestedByActorType: "system", requestedByActorId: null, contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeReason: "issue_assigned" } });
    await turn.holding();
    const waiting = () => h.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")));
    const schedule = async () => {
      for (let pass = 0; pass === 0 || (pass < 20 && (await waiting()).length > 0); pass++) {
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
      }
    };
    return async () => {
      await turn.release();
      await vi.waitFor(async () => expect((await runsOf(task!.id))[0]!.status).toBe("succeeded"), wait);
      await heartbeat.drainActiveRunExecutions();
      await schedule();
      await heartbeat.reconcileStrandedAssignedIssues();
      await schedule();
    };
  }

  async function member(companyId: string, userId: string) {
    const now = new Date();
    await h.db.insert(authUsers).values({ id: userId, name: userId, email: `${userId}@example.com`, createdAt: now, updatedAt: now }).onConflictDoNothing();
    await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "operator" });
    return now;
  }

  async function linkedSender(companyId: string, endpointId: string, externalId: string, userId: string) {
    const now = userId === "owner-user" ? new Date() : await member(companyId, userId);
    const [principal] = await h.db.insert(chatExternalPrincipals)
      .values({ companyId, provider: "slack", providerAccountId: "T-PAPERCLIP", externalId }).returning();
    await h.db.insert(chatIdentityLinks).values({ companyId, endpointId, principalId: principal!.id, paperclipUserId: userId, status: "linked", confirmedAt: now });
  }

  async function slackChat() {
    const turn = turns(), fixture = await h.seedCompany();
    const heartbeat = await company(fixture, turn.adapter);
    const slack = await h.configuredSlackEndpoint(fixture, { linkedBoardUser: true, allowUnlinkedPeople: false, wakeup: heartbeat.wakeup });
    await h.db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, slack.endpoint.id));
    const [link] = await h.db.select().from(chatIdentityLinks).where(eq(chatIdentityLinks.endpointId, slack.endpoint.id));
    const { thread } = makeThread({ channelId: "CWAIT", id: "slack:CWAIT:500.1", name: "notes" });
    const say = (id: string, text: string, userId = "UBOARD") => h.deliverMessage({ callbacks: slack.callbacks, endpointId: slack.endpoint.id,
      thread, trigger: "mention", message: makeMessage({ id, text: `@maya ${text}`, userId, mentioned: true }) });
    const issueId = async () => (await h.readChatConversationsByEndpointId(slack.endpoint.id))[0]!.issueId!;
    const removeLink = () => slack.service.revokeLink(slack.endpoint.id, link!.principalId);
    /** The same chat identity, confirmed again by another member of the company. */
    const linkAnotherAccount = async () => {
      const userId = `other-${randomUUID()}`;
      await member(fixture.companyId, userId);
      await removeLink();
      const { confirmationUrl } = await slack.service.createLinkIntent(slack.endpoint.id, link!.principalId, 600, null);
      await slack.service.confirmIdentityLink(new URL(confirmationUrl, "http://localhost").searchParams.get("token")!, userId, null);
    };
    return { ...fixture, turn, heartbeat, slack, say, issueId, removeLink, linkAnotherAccount };
  }

  /** A task in review: its queued chat run is not checked out, and its setup refuses instead of the claim. */
  const toReview = (issueId: string) => h.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));

  async function expectRefusedBySetup(runId: string, turn: ReturnType<typeof turns>) {
    const [run] = await h.readHeartbeatRunsById(runId);
    expect(run).toMatchObject({ status: "failed", errorCode: "setup_failed", resultJson: { reviewedChatBinding: { denialReason: "principal_denied" } } });
    expect(turn.executed()).not.toContain(runId);
  }

  it.each(["access kept", "link removed", "membership made read-only"])("a message waiting for a server slot: %s", async change => {
    const f = await slackChat();
    const freeSlot = await fullServer(f.companyId, f.replacementAgentId, f.heartbeat, f.turn);
    await f.say("500.1", "draft the notes");
    const issueId = await f.issueId();
    const [queued] = await runsOf(issueId);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });

    if (change === "link removed") await f.removeLink();
    if (change === "membership made read-only") {
      const [member] = await h.db.select().from(companyMemberships)
        .where(and(eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, "owner-user")));
      await accessService(h.db).updateMember(f.companyId, member!.id, { membershipRole: "viewer" });
    }
    await freeSlot();

    const runs = await runsOf(issueId);
    expect(runs).toHaveLength(1);
    const [receipt] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queued!.wakeupRequestId!));
    if (change === "access kept") {
      expect(runs[0]).toMatchObject({ id: queued!.id, status: "succeeded" });
      expect(f.turn.executed()).toContain(queued!.id);
    } else {
      expect(runs[0]).toMatchObject({ id: queued!.id, status: "cancelled", startedAt: null, errorCode: DENIED });
      expect(receipt).toMatchObject({ status: "skipped", error: DENIED });
      expect(f.turn.executed()).not.toContain(queued!.id);
    }
  }, 240_000);

  it.each(["access kept", "link removed", "linked to another account"])("a message on a task in review, waiting for a server slot: %s", async change => {
    const f = await slackChat();
    const freeSlot = await fullServer(f.companyId, f.replacementAgentId, f.heartbeat, f.turn);
    await f.say("500.1", "draft the notes");
    const issueId = await f.issueId();
    await toReview(issueId);
    const [queued] = await runsOf(issueId);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });
    if (change === "link removed") await f.removeLink();
    if (change === "linked to another account") await f.linkAnotherAccount();
    await freeSlot();

    if (change === "access kept") expect(f.turn.executed()).toContain(queued!.id);
    else await expectRefusedBySetup(queued!.id, f.turn);
  }, 240_000);

  it.each(["first", "last"])("two chat identities of one person on a task in review: the %s message's identity goes to another account", async moved => {
    const f = await slackChat();
    await linkedSender(f.companyId, f.slack.endpoint.id, "USECOND", "owner-user");
    const freeSlot = await fullServer(f.companyId, f.replacementAgentId, f.heartbeat, f.turn);
    const [first, last] = moved === "first" ? ["UBOARD", "USECOND"] : ["USECOND", "UBOARD"];
    await f.say("500.1", "draft the notes", first);
    await f.say("500.2", "use the March figures", last);
    const issueId = await f.issueId();
    const comments = await h.readIssueCommentsByIssueId(issueId);
    const kept = comments.find(comment => comment.body.includes(moved === "first" ? "March figures" : "draft the notes"))!;
    await toReview(issueId);
    const waiting = await runsOf(issueId);
    expect(waiting.map(run => run.status)).toEqual(["queued"]);
    expect(extractWakeCommentIds(waiting[0]!.contextSnapshot)).toHaveLength(2);
    await f.linkAnotherAccount();
    await freeSlot();

    const ran = (await runsOf(issueId)).filter(run => f.turn.executed().includes(run.id));
    expect(ran[0]!.id).toBe(waiting[0]!.id);
    expect(new Set(ran.flatMap(run => extractWakeCommentIds(run.contextSnapshot)))).toEqual(new Set([kept.id]));
  }, 240_000);

  // None of these ends the sender's access, so none may drop the message.
  it.each(["the connection is paused, then resumed", "another writer holds the connection", "another writer holds the sender's link"])(
    "keeps a message at its run's start while %s", async change => {
      const f = await slackChat();
      const freeSlot = await fullServer(f.companyId, f.replacementAgentId, f.heartbeat, f.turn);
      await f.say("500.1", "draft the notes");
      const issueId = await f.issueId();
      const [queued] = await runsOf(issueId);
      expect(queued).toMatchObject({ status: "queued", startedAt: null });
      if (change.startsWith("the connection")) {
        const connection = (status: "active" | "paused") => h.db.update(chatEndpoints).set({ status }).where(eq(chatEndpoints.id, f.slack.endpoint.id));
        await connection("paused");
        await freeSlot();
        await connection("active");
      } else {
        const held = Promise.withResolvers<void>(), done = Promise.withResolvers<void>();
        const writer = h.db.transaction(async tx => {
          if (change.endsWith("link")) await tx.select().from(chatIdentityLinks).where(eq(chatIdentityLinks.endpointId, f.slack.endpoint.id)).for("update");
          else await tx.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.slack.endpoint.id)).for("update");
          held.resolve();
          await done.promise;
        });
        await held.promise;
        const freed = freeSlot();
        // The claim either passes the held row or waits for it. Both show in the database.
        await vi.waitFor(async () => {
          const [run] = await h.readHeartbeatRunsById(queued!.id);
          const waiting = await h.db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`);
          expect(run!.startedAt !== null || waiting.length > 0).toBe(true);
        }, wait).finally(() => done.resolve());
        await Promise.all([writer, freed]);
      }
      await f.heartbeat.resumeQueuedRuns();
      await f.heartbeat.drainActiveRunExecutions();
      expect((await runsOf(issueId)).map(run => [run.id, run.status])).toEqual([[queued!.id, "succeeded"]]);
      expect(f.turn.executed().filter(id => id === queued!.id)).toHaveLength(1);
    }, 240_000);

  /** Someone else's write on the task. `during` starts when the run's claim waits for that write, and the write ends after it.
   * `waited` ends when that many statements have waited for the task for at least `seconds`, in line behind the write. */
  async function whileTheClaimWaits(issueId: string, freeSlot: () => Promise<void>,
    during: (waited: (statements: number, seconds: number) => Promise<void>) => Promise<void>) {
    const held = Promise.withResolvers<number>(), done = Promise.withResolvers<void>();
    const writer = h.db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      held.resolve(Number((await tx.execute(sql`select pg_backend_pid() as pid`))[0]!.pid));
      await done.promise;
    });
    const pid = await held.promise;
    const waited = (statements: number, seconds: number, statement = "%") => vi.waitFor(async () => expect((await h.db.execute(sql`
      with recursive line(pid) as (select ${pid}::int union select a.pid from pg_stat_activity a join line on line.pid = any(pg_blocking_pids(a.pid)))
      select 1 from line join pg_stat_activity a using (pid) where a.pid <> ${pid}::int
        and a.query like ${statement} and a.query_start <= clock_timestamp() - make_interval(secs => ${seconds})`)).length).toBeGreaterThanOrEqual(statements), wait);
    const freed = freeSlot();
    try {
      // By then the claim has asked about the sender. Other statements can stand in line before it.
      await waited(1, 0, 'select "status" from "issues"%for update');
      await during(waited);
    } finally { done.resolve(); }
    await Promise.all([writer, freed]);
  }

  it.each(["access kept", "link removed"])("a message whose run waits long for the task at its claim: %s", async change => {
    const f = await slackChat();
    const freeSlot = await fullServer(f.companyId, f.replacementAgentId, f.heartbeat, f.turn);
    await f.say("500.1", "draft the notes");
    const issueId = await f.issueId();
    const [queued] = await runsOf(issueId);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });
    await whileTheClaimWaits(issueId, freeSlot, async waited => {
      if (change === "link removed") await f.removeLink();
      await waited(1, 1.5);
    });

    const runs = await runsOf(issueId);
    expect(runs).toHaveLength(1);
    if (change === "access kept") {
      expect(runs[0]).toMatchObject({ id: queued!.id, status: "succeeded" });
      expect(f.turn.executed().filter(id => id === queued!.id)).toHaveLength(1);
    } else {
      expect(runs[0]).toMatchObject({ id: queued!.id, status: "cancelled", startedAt: null, errorCode: DENIED });
      expect(f.turn.executed()).not.toContain(queued!.id);
    }
  }, 240_000);

  // An incoming message locks its sender's identity, then the task. The claim of that sender's waiting run asks about
  // the same identity and locks the same task, so it must not hold the task while it asks, the second time neither.
  it.each(["short", "long"])("a second message that arrives while the first one's run is being claimed, after a %s wait: neither ends in a deadlock", async length => {
    const f = await slackChat();
    const freeSlot = await fullServer(f.companyId, f.replacementAgentId, f.heartbeat, f.turn);
    await f.say("500.1", "draft the notes");
    const issueId = await f.issueId();
    const [queued] = await runsOf(issueId);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });
    const deadlocks = async () => Number((await h.db.execute(sql`select deadlocks from pg_stat_database where datname = current_database()`))[0]!.deadlocks);
    const before = await deadlocks();

    // Someone else's write on the task puts the two in line: the claim first, then the message.
    let second: Promise<void> | undefined;
    await whileTheClaimWaits(issueId, freeSlot, async waited => {
      second = f.say("500.2", "use the March figures");
      await waited(2, length === "long" ? 1.5 : 0);
    });
    await second;
    await f.heartbeat.resumeQueuedRuns();
    await f.heartbeat.drainActiveRunExecutions();

    expect(await deadlocks()).toBe(before);
    const comments = await h.readIssueCommentsByIssueId(issueId);
    for (const text of ["draft the notes", "March figures"]) expect(comments.filter(comment => comment.body.includes(text))).toHaveLength(1);
    const ran = (await runsOf(issueId)).filter(run => f.turn.executed().includes(run.id));
    expect(ran[0]!.id).toBe(queued!.id);
    const read = ran.flatMap(run => extractWakeCommentIds(run.contextSnapshot));
    for (const comment of comments.filter(comment => comment.authorUserId)) expect(read).toContain(comment.id);
  }, 240_000);

  it("messages merged behind a running turn: only the message of the sender who kept access runs", async () => {
    const f = await slackChat();
    await linkedSender(f.companyId, f.slack.endpoint.id, "UOTHER", `other-${randomUUID()}`);
    await f.say("500.1", "draft the notes");
    await f.turn.holding();
    const issueId = await f.issueId();
    await f.say("500.2", "use the March figures");
    await f.say("500.3", "add a summary line", "UOTHER");
    const comments = await h.readIssueCommentsByIssueId(issueId);
    const kept = comments.find(comment => comment.body.includes("summary line"))!;

    await f.removeLink();
    await f.turn.release();
    await vi.waitFor(async () => expect((await runsOf(issueId))[0]!.status).toBe("succeeded"), wait);
    await f.heartbeat.drainActiveRunExecutions();
    await f.heartbeat.resumeQueuedRuns();
    await f.heartbeat.drainActiveRunExecutions();

    const later = (await runsOf(issueId)).slice(1).filter(run => f.turn.executed().includes(run.id));
    expect(later.flatMap(run => extractWakeCommentIds(run.contextSnapshot))).toEqual([kept.id]);
  }, 240_000);

  /** A review bot whose turns are real child processes, and its one open pull request on GitHub. */
  async function reviewBot() {
    const f = await reviews.reviewBotFixture(), turn = turns();
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    const heartbeat = await company(f, turn.adapter);
    f.wakeup.mockImplementation(heartbeat.wakeup);
    const pull = { number: 418, title: "Review", body: "", state: "open", draft: false, base: { sha: "a".repeat(40), ref: "master" },
      head: { sha: "e".repeat(40), ref: "change", repo: { full_name: "paperclipai/paperclip" } }, user: { id: 42, login: "octocat", type: "User" },
      labels: [], updated_at: new Date().toISOString() };
    const checkTitles: string[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const { pathname } = new URL(String(input));
      if (pathname.endsWith("/check-runs")) {
        if (init?.method !== "POST") return Response.json({ check_runs: [] });
        checkTitles.push(JSON.parse(String(init.body)).output.title);
        return Response.json({ id: checkTitles.length, html_url: "https://github.com/checks/1" });
      }
      if (pathname.endsWith("/pulls/418")) return Response.json(pull);
      if (pathname.endsWith("/paperclip/pulls")) return Response.json([pull]);
      if (pathname.endsWith("/paperclip/activity")) return Response.json([{ after: pull.head.sha, timestamp: pull.updated_at }]);
      return undefined;
    });
    const deliver = async (action: "reopened" | "synchronize") => {
      pull.updated_at = new Date().toISOString();
      const response = await f.service.handleWebhook(f.endpoint.publicId, "github", github.signedGitHubWebhookRequest({ event: "pull_request",
        delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: { action, installation: { id: 2468 },
          sender: { id: 42, login: "octocat" }, pull_request: pull,
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
      expect(response.status).toBe(202);
    };
    const wakes = () => h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.assignedAgentId))
      .orderBy(asc(agentWakeupRequests.requestedAt));
    /** The bot's latest review request once the heartbeat has taken it: with a run, or waiting behind the task's running turn. */
    const accepted = async (count: number) => {
      await vi.waitFor(async () => {
        const all = await wakes();
        expect(all).toHaveLength(count);
        expect((await h.readChatActionsById(all.at(-1)!.id))[0]!.status).toBe("processed");
      }, wait);
      return (await wakes()).at(-1)!;
    };
    /** The title of the pull request's check once its worker has run on the present state. */
    const checkTitle = async () => {
      await h.db.update(chatActions).set({ result: sql`${chatActions.result} - 'retryAt'` }).where(and(
        eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check"), eq(chatActions.status, "received")));
      await githubReviewCheckService(h.db, f.providerFetch).processPending();
      return checkTitles.at(-1);
    };
    return { f, turn, heartbeat, pull, deliver, wakes, accepted, checkTitle };
  }

  it.each([
    ["access kept", "todo"], ["saved labels no longer enough", "todo"], ["link removed", "todo"], ["person no longer selected", "todo"],
    ["access kept", "in review"], ["person no longer selected", "in review"],
  ])("a GitHub review request waiting for a server slot: %s, task %s", async (change, task) => {
    const { f, turn, heartbeat, deliver, accepted } = await reviewBot();
    const freeSlot = await fullServer(f.companyId, f.replacementAgentId, heartbeat, turn);
    await deliver("reopened");
    const [queued] = await h.readHeartbeatRunsById((await accepted(1)).runId!);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });

    if (task === "in review") await toReview((queued!.contextSnapshot as { issueId: string }).issueId);

    const { revision, configuration } = await f.management.configuration(f.endpoint.id, "owner-user");
    const save = (changed: Partial<typeof configuration>) =>
      f.management.saveConfiguration(f.endpoint.id, { expectedRevision: revision, configuration: { ...configuration, ...changed } }, "owner-user");
    if (change === "saved labels no longer enough") await save({ defaults: { ...configuration.defaults, requiredLabels: ["ready"] } });
    if (change === "person no longer selected") await save({ memberAccess: "selected", people: [] });
    if (change === "link removed") await f.service.revokeLink(f.endpoint.id, f.principal.id);
    await freeSlot();

    const [run] = await h.readHeartbeatRunsById(queued!.id);
    if (change === "access kept" || change === "saved labels no longer enough") expect(turn.executed()).toContain(queued!.id);
    else if (task === "in review") await expectRefusedBySetup(queued!.id, turn);
    else expect(run).toMatchObject({ status: "cancelled", startedAt: null, errorCode: DENIED });
  }, 240_000);

  /** Ends the pause and lets the review sweep and the scheduler work until nothing waits. Returns the task's new runs. */
  async function resumeReviews({ f, heartbeat, wakes }: Awaited<ReturnType<typeof reviewBot>>, issueId: string) {
    const before = new Set((await runsOf(issueId)).map(run => run.id)), requests = (await wakes()).length;
    await f.service.githubReviewPause.set({ companyId: f.companyId, endpointId: f.endpoint.id }, false, "owner-user");
    expect(await f.service.processGitHubReviewSweep(Date.now() + 15 * 60_000)).toEqual({ started: 1 });
    await vi.waitFor(async () => expect((await wakes()).slice(requests).map(wake => Boolean(wake.runId))).toEqual([true]), wait);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    // The next visits find the review started and ask for no second one.
    expect(await f.service.processGitHubReviewSweep(Date.now() + 16 * 60_000)).toEqual({ started: 0 });
    // The review's own runs. On a task in review the server adds one that asks for the next step, as after any review there.
    return (await runsOf(issueId)).filter(run => !before.has(run.id) && run.contextSnapshot?.wakeReason !== "issue_review_path_lost");
  }

  it.each(["todo", "in review"])("a GitHub review waiting for a server slot when its connection's reviews are paused, task %s: it runs after the pause, once", async task => {
    const bot = await reviewBot(), { f, turn, heartbeat, deliver, accepted, checkTitle } = bot;
    expect(await f.service.processGitHubReviewSweep()).toEqual({ started: 0 });
    const freeSlot = await fullServer(f.companyId, f.replacementAgentId, heartbeat, turn);
    await deliver("reopened");
    const [queued] = await h.readHeartbeatRunsById((await accepted(1)).runId!);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });
    const { issueId } = queued!.contextSnapshot as { issueId: string };
    if (task === "in review") await toReview(issueId);

    await f.service.githubReviewPause.set({ companyId: f.companyId, endpointId: f.endpoint.id }, true, "owner-user");
    await freeSlot();
    // The claim refuses it, on a task in review too: a run that failed in its setup would bring a recovery run with the same request.
    const runs = await runsOf(issueId);
    expect(runs.map(run => [run.id, run.status, run.startedAt, run.errorCode])).toEqual([[queued!.id, "cancelled", null, DENIED]]);
    // The run's own record names the pause, not the sender.
    expect(JSON.stringify(runs[0]!.resultJson)).toContain('"code":"github_reviews_paused"');
    expect(await f.service.processGitHubReviewSweep(Date.now() + 15 * 60_000)).toEqual({ started: 0 });
    expect(turn.executed()).not.toContain(queued!.id);
    expect(await f.service.githubReviewPause.read({ companyId: f.companyId, endpointId: f.endpoint.id })).toMatchObject({ paused: true, startAfterPause: 1 });
    await vi.waitFor(async () => expect(await checkTitle()).toBe("Not reviewed: reviews were paused"), wait);

    const [again, ...more] = await resumeReviews(bot, issueId);
    expect(again).toMatchObject({ status: "succeeded" });
    expect(turn.executed()).toContain(again!.id);
    expect(more).toHaveLength(0);
  }, 240_000);

  it.each(["ends", "is lost with its server"])("a push that waits behind the pull request's running review when the reviews are paused, and that one %s: the push is reviewed after the pause", async ending => {
    const bot = await reviewBot(), { f, turn, heartbeat, pull, deliver, accepted, checkTitle } = bot;
    expect(await f.service.processGitHubReviewSweep()).toEqual({ started: 0 });
    await deliver("reopened");
    await turn.holding();
    const [running] = await h.readHeartbeatRunsById((await accepted(1)).runId!);
    const { issueId } = running!.contextSnapshot as { issueId: string };
    pull.head.sha = "f".repeat(40);
    await deliver("synchronize");
    const waiting = await accepted(2);
    expect(waiting).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await vi.waitFor(async () => expect(await checkTitle()).toBe("Queued for agent"), wait);

    await f.service.githubReviewPause.set({ companyId: f.companyId, endpointId: f.endpoint.id }, true, "owner-user");
    if (ending === "ends") {
      await turn.release();
      await vi.waitFor(async () => expect((await runsOf(issueId))[0]!.status).toBe("succeeded"), wait);
      await heartbeat.drainActiveRunExecutions();
      await heartbeat.resumeQueuedRuns();
      expect((await h.readAgentWakeupRequestsById(waiting.id))[0]).toMatchObject({ status: "skipped", error: DENIED });
    } else {
      await h.db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_lost", finishedAt: new Date() }).where(eq(heartbeatRuns.id, running!.id));
      await h.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, running!.wakeupRequestId!));
      await h.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: waiting.id });
      // Ended, not put off: its next try could come a day after the pause.
      expect((await h.readAgentWakeupRequestsById(waiting.id))[0]).toMatchObject({ status: "skipped", runId: null, error: "authority_reviews_paused" });
      await turn.release();
    }
    await heartbeat.drainActiveRunExecutions();
    expect(turn.executed()).toEqual([running!.id]);
    await vi.waitFor(async () => expect(await checkTitle()).toBe("Not reviewed: reviews were paused"), wait);

    const [again, ...more] = await resumeReviews(bot, issueId);
    expect(again).toMatchObject({ status: "succeeded" });
    expect(more).toHaveLength(0);
  }, 240_000);
});
