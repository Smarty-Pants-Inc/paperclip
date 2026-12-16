import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import { and, eq, inArray } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, chatActions, companies, heartbeatRuns, issueRecoveryActions, issues }
  from "@paperclipai/db";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { setupRunnerPrpWebSocketServer, runnerPrpWebSocketInternals } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { queuedCommentIdsFromWakePayload } from "../issue-queued-comment-queue.js";
import { issueService } from "../issues.js";
import { githubChatReviewService, type StopSupersededGitHubReviewRun } from "../chat-github-reviews.js";
import { createToolGatewayService } from "../tool-gateway.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import type { StorageService } from "../../storage/types.js";
import { type TestDb, describeEmbeddedPostgres } from "../../__tests__/chat-channels/providers.js";
import { createChatChannelHarness } from "../../__tests__/chat-channels/harness.js";
import { createGitHubHarness } from "../../__tests__/chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "../../__tests__/chat-channels/github-review-harness.js";

const suite = existsSync(defaultCapabilityRunnerdBinary()) ? describeEmbeddedPostgres : describe.skip;

// A native GitHub review run is stopped because a newer head's review is
// saved, and that request was saved BEFORE the Stop and its hold. Nothing else is driven after the Stop: no dispatcher pass, no
// recovery sweep, no timer and no person. The review run, its Stop and the replacement run use the assembled
// native Runner (paperclip-runnerd and the PRP socket) and the real heartbeat,
// wake queue and inbound chat path. The provider is scripted and GitHub is
// faked at fetch. The review's tool call is made through the review service
// the tool gateway calls, wired as app.ts wires it (the hop from the Runner
// through the gateway's MCP transport is not driven here).
suite("GitHub review stopped for a newer head saved before the Stop (native Runner)", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);
  let heartbeat: ReturnType<typeof heartbeatService>;
  let server: Server;
  let root: string;
  const restore = new Map<string, string | undefined>();
  let restoreCodex: (() => void) | undefined;
  let command: string;
  let turns: string;
  // The same Stop app.ts wires for a superseded GitHub review (app.ts:1069-1072).
  const stopSuperseded: StopSupersededGitHubReviewRun = runId => heartbeat.cancelRun(runId,
    "A replacement GitHub review is queued for the current head",
    { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });

  beforeAll(async () => {
    db = h.db;
    root = await mkdtemp(join(tmpdir(), "github-review-native-stop-"));
    for (const key of ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_API_URL", "PAPERCLIP_HOME", "PAPERCLIP_INSTANCE_ID", "PAPERCLIP_RUNNER_STATE_DIR"])
      restore.set(key, process.env[key]);
    process.env.PAPERCLIP_AGENT_JWT_SECRET = "github-review-native-stop-secret";
    process.env.PAPERCLIP_HOME = join(root, "paperclip-home");
    process.env.PAPERCLIP_INSTANCE_ID = "github-review-native-stop";
    process.env.PAPERCLIP_RUNNER_STATE_DIR = join(root, "runner-state");
    await mkdir(process.env.PAPERCLIP_HOME, { recursive: true });
    heartbeat = heartbeatService(db, { runtimeEnv: {} });
    // The app's tool gateway, wired as app.ts wires it (stopSupersededGitHubReviewRun).
    registerAssignedMcpGateway(db, createToolGatewayService(db, { stopSupersededGitHubReviewRun: stopSuperseded }));
    const app = express(); app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    const storage = { provider: "local_disk", putFile: async () => { throw new Error("unused"); }, getObject: async () => { throw new Error("unused"); },
      headObject: async () => ({ exists: false }), deleteObject: async () => {} } satisfies StorageService;
    app.use("/api", issueRoutes(db, storage)); app.use(errorHandler);
    server = createServer(app);
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    process.env.PAPERCLIP_API_URL = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    setupRunnerPrpWebSocketServer(server);
    // The provider keeps each turn open until the Runner interrupts it, and
    // records every turn it starts.
    const provider = join(root, "scripted-codex.mjs"), bin = join(root, "bin");
    turns = join(root, "turns.jsonl");
    await mkdir(bin, { recursive: true });
    await writeFile(provider, `
import { createInterface } from 'node:readline';
import { randomUUID } from 'node:crypto';
import { appendFileSync } from 'node:fs';
const send=value=>process.stdout.write(JSON.stringify(value)+'\\n');
let thread='review-thread-'+randomUUID(), turn=null;
for await (const line of createInterface({input:process.stdin})) {
  const m=JSON.parse(line), p=m.params??{};
  if(m.id===undefined||!m.method) continue;
  if(m.method==='initialize') send({id:m.id,result:{user:{sessionId:'review-provider'}}});
  else if(['thread/start','thread/resume','thread/read'].includes(m.method)) {
    if(m.method!=='thread/start'&&typeof p.threadId==='string') thread=p.threadId;
    send({id:m.id,result:{model:'gpt-5.6-sol',thread:{id:thread,sessionId:thread,status:{type:turn?'active':'idle'},turns:turn?[{id:turn,status:'inProgress'}]:[]}}});
  } else if(m.method==='thread/turns/list') send({id:m.id,result:{data:turn?[{id:turn,status:'inProgress',items:[],itemsView:'notLoaded'}]:[],nextCursor:null}});
  else if(m.method==='turn/start') {
    turn='review-turn-'+randomUUID();
    appendFileSync(${JSON.stringify(turns)},JSON.stringify({event:'started',turn,pid:process.pid})+'\\n');
    send({id:m.id,result:{turn:{id:turn,status:'inProgress'}}});
    send({method:'turn/started',params:{threadId:thread,turn:{id:turn,status:'inProgress'}}});
  } else if(m.method==='turn/steer') {
    // The provider never acknowledges steering: the server's steering times out
    // with an uncertain outcome, and that message stays pending.
    appendFileSync(${JSON.stringify(turns)},JSON.stringify({event:'steer_unanswered',turn})+'\\n');
  } else if(m.method==='turn/interrupt') {
    const id=p.turnId??turn; turn=null;
    appendFileSync(${JSON.stringify(turns)},JSON.stringify({event:'interrupted',turn:id,pid:process.pid})+'\\n');
    send({id:m.id,result:{}});
    send({method:'turn/completed',params:{threadId:thread,turn:{id,status:'interrupted'}}});
  } else send({id:m.id,result:{}});
}
`, { mode: 0o600 });
    const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
    command = join(bin, "codex");
    await writeFile(command, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(provider)}\n`, { mode: 0o700 });
    await chmod(command, 0o700);
    const resolver = await vi.importActual<{ resolveCodexCommand: () => string }>("../../../../packages/paperclip-runner/src/drivers/codex/codex-command.js");
    const spy = vi.spyOn(resolver, "resolveCodexCommand").mockReturnValue(command); restoreCodex = () => spy.mockRestore();
  }, 60_000);

  // The chat harness closes the database in its own afterAll, so each case
  // stops its native runs before that.
  afterEach(async () => {
    // A successor these cases admit stays queued, and stopping it can promote
    // the next saved request; stop each before run starts are opened again.
    for (let pass = 0; pass < 5; pass++) {
      const live = await db.select().from(heartbeatRuns).where(inArray(heartbeatRuns.status, ["queued", "running"]));
      if (!live.length) break;
      for (const run of live) await heartbeat.cancelRun(run.id).catch(() => undefined);
      await heartbeat.drainActiveRunExecutions();
    }
    resetProcessRunAdmissionForTests();
  }, 120_000);

  afterAll(async () => {
    restoreCodex?.();
    if (server) { runnerPrpWebSocketInternals.resetForTests(); server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve())); }
    async function writable(directory: string) {
      await chmod(directory, 0o700).catch(() => undefined);
      for (const entry of await readdir(directory, { withFileTypes: true }).catch(() => [])) {
        const file = join(directory, entry.name);
        if (entry.isDirectory()) await writable(file);
      }
    }
    if (root) { await writable(root); await rm(root, { recursive: true, force: true }); }
    for (const [key, value] of restore) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
  }, 120_000);

  const readTurns = async () => (await readFile(turns, "utf8").catch(() => "")).split("\n").filter(Boolean)
    .map(line => JSON.parse(line) as { event: string; turn: string });
  async function waitFor<T>(read: () => Promise<T>, done: (value: T) => boolean, label: string, bound = 40_000): Promise<T> {
    const deadline = Date.now() + bound;
    for (;;) {
      const value = await read();
      if (done(value)) return value;
      if (Date.now() > deadline) throw new Error(`${label}: ${JSON.stringify(value)}`);
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  }

  /** An automatic review whose native run is running, and a newer head's wake deferred behind it. */
  async function runningReviewWithNewerHead() {
    const f = await rev.reviewBotFixture();
    const workspace = join(root, `workspace-${randomUUID()}`), home = join(root, `codex-home-${randomUUID()}`);
    await Promise.all([workspace, home].map(path => mkdir(path, { recursive: true })));
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.6-sol", cwd: workspace, lifecycleMode: "per_turn", codexPermissionMode: "never",
        timeoutSec: 120, env: { CODEX_HOME: home, OPENAI_API_KEY: "", CODEX_API_KEY: "" } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.assignedAgentId));
    f.wakeup.mockImplementation((agentId, options) => heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false }));
    const pull = { number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "e".repeat(40) }, user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? Response.json(pull) : undefined);
    const webhook = (action: string, sender = { id: 42, login: "octocat" }) => f.service.handleWebhook(f.endpoint.publicId, "github",
      gh.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: { action,
        installation: { id: 2468 }, sender, pull_request: { ...pull },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
    const startedTurns = async () => (await readTurns()).filter(turn => turn.event === "started").length;
    const before = await startedTurns();
    expect((await webhook("opened")).status).toBe(202);
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.assignedAgentId));
    await waitFor(runs, rows => rows.length === 1 && rows[0]!.status === "running", "review run did not start");
    await waitFor(startedTurns, count => count === before + 1, "provider did not start the review turn");
    const [run] = await runs();
    expect(run).toMatchObject({ runtimeMode: "native", status: "running" });
    const issueId = run!.nativeIssueId!;
    const deferred = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, f.assignedAgentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")));
    const admitted = async (id: string) => (await db.select({ status: chatActions.status, result: chatActions.result })
      .from(chatActions).where(eq(chatActions.id, id)))[0];
    // A first push is steered into the running review, but the provider never
    // acknowledges it, so that steering stays pending (uncertain outcome).
    pull.head = { sha: "1".repeat(40) };
    expect((await webhook("synchronize")).status).toBe(202);
    const [first] = await waitFor(deferred, rows => rows.length === 1, "first push's wake was not deferred");
    await waitFor(() => admitted(first!.id), row => row?.status === "processed", "first push's wake was not admitted", 40_000);
    // A second push then cannot be steered while that steering is pending.
    // Steering throws, and admission settles the second wake as already durable
    // and deferred, with no steering marker: the shape of the production wake.
    // This is a representative cause of a deferred, unsteered wake; the cause
    // in production is not yet named.
    pull.head = { sha: "f".repeat(40) };
    expect((await webhook("synchronize")).status).toBe(202);
    const [wake] = await waitFor(async () => (await deferred()).filter(row => row.id !== first!.id), rows => rows.length === 1,
      "second push's wake was not deferred");
    await waitFor(() => admitted(wake!.id), row => row?.status === "processed", "second push's wake was not admitted");
    expect(await admitted(wake!.id)).toMatchObject({ result: { code: "inbound_wakeup_already_durable",
      receiptStatus: "deferred_issue_execution", runId: null } });
    expect((await deferred()).find(row => row.id === wake!.id)?.payload).not.toHaveProperty("githubSteering");
    const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId, runId: run!.id };
    const incidents = () => db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    return { ...f, run: run!, issueId, first: first!, wake: wake!, session, runs, incidents, task, startedTurns, before };
  }

  /** Stops the review for the newer head, as its next GitHub tool call does, then waits only for the old run's own
   * executor to end (its hold is settled or left). Returns what was admitted. */
  async function stopForNewerHead(f: Awaited<ReturnType<typeof runningReviewWithNewerHead>>, beforeStop?: () => Promise<void>) {
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    await beforeStop?.();
    await expect(review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    expect((await f.runs()).find(run => run.id === f.run.id)).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
    // What is admitted stays queued (no successor provider turn), so it can be read.
    closeProcessRunAdmission();
    const holds = () => db.select({ status: issueRecoveryActions.status, cause: issueRecoveryActions.cause, evidence: issueRecoveryActions.evidence })
      .from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    // The Stop leaves the superseded run's hold; the old executor's cleanup ends it.
    expect((await holds()).some(row => row.cause === "native_continuation_requires_reconciliation" && row.evidence.runId === f.run.id)).toBe(true);
    await waitFor(async () => (await f.runs()).filter(run => run.id !== f.run.id).length, count => count > 0,
      "nothing was admitted when the superseded run's cleanup ended", 60_000);
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.assignedAgentId));
    const wake = (id: string) => wakes.find(row => row.id === id)!;
    const successors = (await f.runs()).filter(run => run.id !== f.run.id);
    return { successors, wake, holds };
  }

  it("admits the saved requests in their saved order when the superseded run's cleanup ends", async () => {
    const f = await runningReviewWithNewerHead();
    const { successors, wake, holds } = await stopForNewerHead(f);
    // Paperclip's own order: exactly one successor, for the oldest saved request
    // (the older push). The review service refuses an older head when that run
    // calls it, which costs one run.
    expect(successors.map(run => run.wakeupRequestId)).toEqual([f.first.id]);
    // The superseded run's hold is settled by it and the task is not blocked.
    expect((await holds()).filter(row => ["active", "escalated"].includes(row.status))).toEqual([]);
    expect((await f.task()).status).not.toBe("blocked");
    // The newest head's request is not dropped: it keeps its receipt.
    expect(wake(f.wake.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    // When the older head's run ends (here before it starts, without a person),
    // the newest head's request is not left silently deferred: it runs after it,
    // or is closed with a recorded reason.
    await heartbeat.cancelRun(successors[0]!.id);
    const newest = await waitFor(async () => (await db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, f.wake.id)))[0]!, row => row.status !== "deferred_issue_execution" || row.runId !== null,
      "the newest head's request stayed deferred after the older head's run ended");
    expect(newest.runId !== null || (["cancelled", "skipped", "failed"].includes(newest.status) && Boolean(newest.error))).toBe(true);
  }, 200_000);

  it("control: with only the newest head's request saved, it is admitted when the cleanup ends", async () => {
    const f = await runningReviewWithNewerHead();
    // The older push's request is already settled (set here directly) before the Stop.
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(), error: "test: settled before the Stop" })
      .where(eq(agentWakeupRequests.id, f.first.id));
    const { successors, holds } = await stopForNewerHead(f);
    expect(successors.map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
    expect((await holds()).filter(row => ["active", "escalated"].includes(row.status))).toEqual([]);
  }, 200_000);

  it("keeps a person's board comment saved behind the same hold, in saved order", async () => {
    const f = await runningReviewWithNewerHead();
    let note = "";
    const { successors, wake } = await stopForNewerHead(f, async () => {
      note = (await issueService(db).addComment(f.issueId, "Please also check the migration.", { userId: "owner-user" },
        { authorType: "user" })).id;
      await heartbeat.wakeup(f.assignedAgentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: "owner-user", allowRunCoalescing: false,
        payload: { issueId: f.issueId, commentId: note, mutation: "comment" },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: note, wakeCommentId: note,
          source: "issue.comment", wakeReason: "issue_commented" } });
    });
    const saved = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.assignedAgentId)))
      .filter(row => queuedCommentIdsFromWakePayload(row.payload).includes(note) || row.payload?.commentId === note);
    // One successor, for the oldest saved request (Paperclip's order); the newest
    // head's request and the person's comment are each either that successor's or
    // still saved.
    expect(successors).toHaveLength(1);
    expect(successors[0]!.wakeupRequestId).toBe(f.first.id);
    expect(wake(f.wake.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    const taken = successors[0]!.wakeupRequestId;
    expect(saved.some(row => row.id === taken || (row.status === "deferred_issue_execution" && !row.runId)
      || row.runId === successors[0]!.id)).toBe(true);
  }, 200_000);
});
