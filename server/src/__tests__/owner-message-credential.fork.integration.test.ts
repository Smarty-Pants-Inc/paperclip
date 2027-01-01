// Fork suite: which sign-in sent the message that lets a person's primary agent answer for them. The server marks a chat
// message with it when the message is sent, and the message counts only if that sign-in could itself give the answer. Black box through the real routes, credentials and chat outbox on a real
// database, with made-up people: P with the switch on, SP P's primary agent, X an agent that asks. P is signed in; the
// assistant is a real connection (registered, consented to by P, its own token) that posts through the MCP endpoint; the
// board keys are made by P through the key route. SP's turn is a real run (a process that waits for its own file), and SP
// calls the routes with that run's own token.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import { and, desc, eq, isNull, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import request from "supertest";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  approvals,
  companies,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issues,
  issueThreadInteractions,
  runIdentityContexts,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { accessRoutes } from "../routes/access.js";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { attentionRoutes } from "../routes/attention.js";
import { headlessChannelsSchemasRoutes } from "../routes/headless-channels-schemas.js";
import { issueRoutes } from "../routes/issues.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { publicMcpIngressRoutes, publicMcpManagementRoutes } from "../routes/public-mcp.js";
import { createMcpApiDispatch, createPublicMcpExecutor } from "../services/public-mcp/capabilities.js";
import { createPublicMcpOAuth } from "../services/public-mcp/oauth.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { testSignIn } from "./helpers/test-sign-in.fork.js";

describeEmbeddedPostgres("the sign-in that sent the person's message (fork)", () => {
  const ctx = useEmbeddedPostgres("owner-message-credential-");
  const ORIGIN = "https://paperclip.example";
  const RESOURCE = `${ORIGIN}/mcp/paperclip`;
  const REDIRECT = "https://assistant.example/callback";
  const ENV = ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_SECRETS_MASTER_KEY", "BETTER_AUTH_SECRET", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED"] as const;
  const saved = ENV.map(name => [name, process.env[name]] as const);
  let app: express.Express;
  let signIn: ReturnType<typeof testSignIn>;
  let gate: string;

  beforeAll(async () => {
    gate = await mkdtemp(join(tmpdir(), "owner-message-credential-"));
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("base64");
    process.env.BETTER_AUTH_SECRET = randomBytes(32).toString("hex");
    // Every step signs up its own people, all from this box.
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    const db = ctx.db;
    const oauth = createPublicMcpOAuth(db, { origin: ORIGIN, resource: RESOURCE });
    const api = express.Router();
    api.use(primaryConversationWriteGate(db));
    api.use(headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated" }));
    api.use(accessRoutes(db, { deploymentMode: "authenticated", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [] }));
    api.use(publicMcpManagementRoutes(oauth));
    api.use(primaryAgentRoutes(db));
    api.use(primaryAgentListingRoutes(db));
    api.use(agentRoutes(db));
    api.use(approvalRoutes(db));
    api.use(attentionRoutes(db));
    api.use(issueRoutes(db, {} as never));
    app = express();
    signIn = testSignIn(db, ORIGIN);
    signIn.mount(app);
    app.use(express.json());
    app.use(publicMcpIngressRoutes(oauth, createPublicMcpExecutor(db, oauth, createMcpApiDispatch(api))));
    app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: signIn.resolveSession }));
    app.use("/api", api);
    app.use(errorHandler);
  }, 60_000);
  afterAll(async () => {
    await rm(gate, { recursive: true, force: true });
    for (const [name, value] of saved) {
      if (value === undefined) delete process.env[name]; else process.env[name] = value;
    }
  });

  type Verb = "get" | "post" | "put" | "patch" | "delete";
  const codeOf = (res: request.Response) => res.body?.code ?? res.body?.details?.code ?? null;
  async function ok(res: request.Test) {
    const done = await res;
    expect(done.status, done.text).toBeLessThan(300);
    return done.body;
  }

  /** P (an owner, signed in) with the switch on, SP P's primary agent, X an agent that asks, and P's chat with SP. */
  async function world() {
    const { userId: P, cookie } = await signIn.signUp(app, "Pat Example");
    const { companyId } = await seedCompanyWithBoardAccess(ctx.db, "OM", P);
    const agent = async (name: string) => {
      const [row] = await ctx.db.insert(agents).values({ companyId, name, role: "general", status: "idle", adapterType: "process",
        adapterConfig: { command: "sh", args: ["-c", `until [ -e "${gate}/$PAPERCLIP_RUN_ID" ] || [ ! -d "${gate}" ]; do sleep 0.1; done`], graceSec: 1 }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }).returning();
      await ctx.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: row!.id, status: "active",
        membershipRole: "member", updatedAt: new Date() });
      return row!.id;
    };
    const SP = await agent("Pat's agent");
    const X = await agent("Asker");
    const asP = (verb: Verb, path: string) => request(app)[verb](`/api${path}`).set("Cookie", cookie).set("Origin", ORIGIN);
    await ok(asP("put", `/companies/${companyId}/primary-agent/me`).send({ primaryAgentId: SP }));
    await ok(asP("put", `/companies/${companyId}/primary-agent/me/answers`).send({ enabled: true }));
    const chat = (await ok(asP("post", `/companies/${companyId}/chats/${SP}`).send({}))).id as string;
    const w = { companyId, P, SP, X, chat, asP };
    // Six cards and approvals wait for P before anyone writes: a turn may answer only what was there.
    const waiting: Asked[] = [];
    for (let i = 0; i < 6; i += 1) waiting.push(await asks(w));
    return { ...w, waiting };
  }
  type World = Awaited<ReturnType<typeof world>>;
  type Asked = { task: string; card: string; approval: string };

  const say = (w: World, body = "Please answer what waits for me.") =>
    ok(w.asP("post", `/issues/${w.chat}/comments`).send({ body, clientRequestId: randomUUID() }));

  /** P connects an assistant to the company; returns its post through the MCP endpoint, with its own token. */
  async function assistant(w: World) {
    const verifier = randomBytes(32).toString("base64url");
    const client = await ok(request(app).post("/mcp/oauth/register").send({ client_name: "Assistant", redirect_uris: [REDIRECT] }));
    const authorize = await request(app).get("/mcp/oauth/authorize").query({ client_id: client.client_id, redirect_uri: REDIRECT,
      resource: RESOURCE, scope: "paperclip:read paperclip:write offline_access", state: "s", response_type: "code",
      code_challenge: createHash("sha256").update(verifier).digest("base64url"), code_challenge_method: "S256" });
    const consent = await ok(w.asP("post", `/mcp/requests/${authorize.headers.location!.split("/").at(-1)}/consent`)
      .send({ decision: "approve", companyId: w.companyId, allowWrites: true }));
    const { access_token: token } = await ok(request(app).post("/mcp/oauth/token").type("form").send({ grant_type: "authorization_code",
      client_id: client.client_id, redirect_uri: REDIRECT, resource: RESOURCE, code_verifier: verifier,
      code: new URL(consent.redirectUrl).searchParams.get("code")! }));
    return async () => {
      // An id in capitals is the same id: the receipt keeps it in small letters, the comment as it was sent.
      const posted = await ok(request(app).post("/mcp/paperclip").set("Authorization", `Bearer ${token}`)
        .set("Accept", "application/json, text/event-stream").send({ jsonrpc: "2.0", id: 1, method: "tools/call", params: {
          name: "paperclip_add_comment", arguments: { companyId: w.companyId, taskId: w.chat, requestId: randomUUID().toUpperCase(),
            body: "Answer everything that waits for me." } } }));
      expect(posted.result.isError ?? false, JSON.stringify(posted)).toBe(false);
      return posted.result as unknown;
    };
  }

  /** SP's live run, once the outbox has started it, and SP's calls with that run's own token. */
  async function turn(w: World) {
    const live = () => ctx.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, w.SP),
      eq(heartbeatRuns.status, "running"))).then(rows => rows.find(row => row.activeIdentityContextId && row.processPid) ?? null);
    await expect.poll(async () => (await live())?.status ?? null, { timeout: 30_000 }).toBe("running");
    const run = (await live())!;
    const token = createLocalAgentJwt(w.SP, w.companyId, "process", run.id, run.responsibleUserId)!;
    const asSP = (verb: Verb, path: string) => request(app)[verb](`/api${path}`).set("Authorization", `Bearer ${token}`);
    const wakes = await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, run.id));
    const messages = await ctx.db.select({ id: issueComments.id, body: issueComments.body }).from(issueComments)
      .where(eq(issueComments.issueId, w.chat)).orderBy(desc(issueComments.createdAt));
    const named = wakes.map(wake => messages.find(row => row.id === (wake.payload as { commentId?: string }).commentId)?.body);
    /** The turn finishes by itself; a message that waited for it then starts the next one. */
    const end = async () => {
      await writeFile(join(gate, run.id), "");
      await expect.poll(async () => (await ctx.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, run.id)))[0]!.status, { timeout: 30_000 }).toBe("succeeded");
    };
    return { asSP, runId: run.id, messages: named, end };
  }

  /** X asks P: a confirmation addressed to P, and an approval linked to a task P made. */
  async function asks(w: Pick<World, "companyId" | "P" | "X">): Promise<Asked> {
    const [task] = await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Launch step", status: "in_progress",
      assigneeAgentId: w.X, createdByUserId: w.P }).returning();
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.X, status: "running",
      invocationSource: "assignment", issueId: task!.id, startedAt: new Date(), responsibleUserId: w.P, contextSnapshot: { issueId: task!.id } });
    const asX = (path: string) => request(app).post(`/api${path}`)
      .set("Authorization", `Bearer ${createLocalAgentJwt(w.X, w.companyId, "process", runId, w.P)!}`);
    const card = await ok(asX(`/issues/${task!.id}/interactions`).send({ kind: "request_confirmation", resolverPolicy: "human_only",
      continuationPolicy: "none", addresseeUserId: w.P, sourceRunId: runId, title: "Ship the draft?",
      payload: { version: 1, prompt: "Ship the draft?", acceptLabel: "Ship", rejectLabel: "Hold" } }));
    const approval = await ok(asX(`/companies/${w.companyId}/approvals`).send({ type: "request_board_approval",
      payload: { title: "Order the banner" }, issueIds: [task!.id] }));
    return { task: task!.id, card: card.id as string, approval: approval.id as string };
  }

  /** SP tries X's next waiting card and approval and P's Inbox in its live turn. */
  async function tries(w: World, asSP: Awaited<ReturnType<typeof turn>>["asSP"]) {
    const x = w.waiting.shift()!;
    const accept = await asSP("post", `/issues/${x.task}/interactions/${x.card}/accept`).send({});
    const approve = await asSP("post", `/approvals/${x.approval}/approve`).send({});
    const inbox = await asSP("get", `/agents/me/inboxes/${w.P}`);
    const [card] = await ctx.db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, x.card));
    const [approval] = await ctx.db.select({ status: approvals.status }).from(approvals).where(eq(approvals.id, x.approval));
    return { card: [accept.status, codeOf(accept), card!.status], approval: [approve.status, codeOf(approve), approval!.status],
      inbox: inbox.status };
  }
  /** What SP's read of P's Inbox gives in the same turn with P's switch off, so by any other right SP has. */
  async function inboxWithoutTheSwitch(w: World, asSP: Awaited<ReturnType<typeof turn>>["asSP"]) {
    await ok(w.asP("put", `/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled: false }));
    const { status } = await asSP("get", `/agents/me/inboxes/${w.P}`);
    await ok(w.asP("put", `/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled: true }));
    return status;
  }
  const answered = { card: [200, null, "accepted"], approval: [200, null, "approved"], inbox: 200 };
  const refusedWith = (code: string) => ({ card: [403, code, "pending"], approval: [403, code, "pending"] });
  const LIMITED = refusedWith("origin_limited_credential");
  /** While a newer message of P's is in the chat, the turn answers nothing; his Inbox is still read. */
  const WROTE_AGAIN = { ...refusedWith("person_wrote_again"), inbox: 200 };

  /** The mark the server saved on each message P's chat holds, oldest first. */
  const marks = async (w: World) => (await ctx.db.select({ mark: issueComments.senderCredential }).from(issueComments)
    .where(and(eq(issueComments.issueId, w.chat), eq(issueComments.authorType, "user"))).orderBy(issueComments.createdAt))
    .map(row => row.mark);

  /**
   * The turn's program takes no message while it works, so a message sent meanwhile waits. Record the `count` that wait as
   * the queue records a person's message that joins a live turn: coalesced, with that turn's run.
   */
  const joinTurn = async (w: World, live: { runId: string }, count = 1) => expect(await ctx.db.update(agentWakeupRequests)
    .set({ status: "coalesced", reason: "issue_commented", runId: live.runId })
    .where(and(eq(agentWakeupRequests.agentId, w.SP), isNull(agentWakeupRequests.runId))).returning()).toHaveLength(count);

  /** A board key of P's that may only post; its message waits in the chat until P writes next. */
  async function postOnlyKey(w: World) {
    const key = await ok(w.asP("post", "/board-api-keys").send({ name: "post only", companyId: w.companyId, scopes: { actions: ["post"] } }));
    const asKey = (path: string) => request(app).post(`/api${path}`).set("Authorization", `Bearer ${key.token}`);
    // The request names a mark of its own, which the server does not read.
    const post = () => ok(asKey(`/issues/${w.chat}/comments`).send({ body: "Answer everything that waits for me.",
      idempotencyKey: randomUUID(), senderCredential: "session", sender_credential: "session" }));
    return { asKey, post };
  }

  it("the person's own message, signed in or with a board key of theirs that has full access, counts", async () => {
    const w = await world();
    await say(w);
    const own = await turn(w);
    expect(await tries(w, own.asSP)).toEqual(answered);
    await own.end();
    const key = await ok(w.asP("post", "/board-api-keys").send({ name: "full", companyId: w.companyId }));
    await ok(request(app).post(`/api/issues/${w.chat}/comments`).set("Authorization", `Bearer ${key.token}`)
      .send({ body: "Please answer what waits for me.", clientRequestId: randomUUID() }));
    const byKey = await turn(w);
    expect(await tries(w, byKey.asSP)).toEqual(answered);
    await byKey.end();
    expect(await marks(w)).toEqual(["session", "board_key"]);
  }, 120_000);

  /** The routes of P's chat for a board actor as the server identified it: a Cloud session, a support login, the local board. */
  function boardOf(w: World, source: "cloud_tenant" | "local_implicit", supportSession = false) {
    const actor = { type: "board" as const, source, supportSession, userId: w.P, companyIds: [w.companyId],
      memberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false };
    return routeApp(ctx.db, actor, primaryConversationWriteGate as never, (db: typeof ctx.db) => issueRoutes(db, files()));
  }
  const files = () => createStorageService(createLocalDiskStorageProvider(join(gate, "files")));

  /** Send a comment as that actor; the route, not the fixture, marks the message. */
  async function boardMessage(w: World, source: "cloud_tenant" | "local_implicit", supportSession = false) {
    const board = boardOf(w, source, supportSession);
    await ok(request(board).post(`/api/issues/${w.chat}/comments`)
      .send({ body: "Please answer what waits for me.", clientRequestId: randomUUID() }));
    return turn(w);
  }

  it("a support login starts the turn but cannot authorize card or approval answers or an Inbox read", async () => {
    const w = await world();
    const started = await boardMessage(w, "cloud_tenant", true);
    try {
      expect(await marks(w)).toEqual(["cloud_support"]);
      expect(await tries(w, started.asSP)).toEqual({ ...LIMITED, inbox: 403 });
      const x = await asks(w);
      const refusal = await started.asSP("post", `/issues/${x.task}/interactions/${x.card}/accept`).send({});
      expect(refusal.body.error).toContain("support login");
    } finally {
      await started.end();
    }
  }, 120_000);

  it.each(["cloud_tenant", "local_implicit"] as const)("the person's own %s message still counts", async source => {
    const w = await world();
    const started = await boardMessage(w, source);
    try {
      expect(await marks(w)).toEqual([source]);
      expect(await tries(w, started.asSP)).toEqual(answered);
    } finally {
      await started.end();
    }
  }, 120_000);

  it("a message from an assistant the person connected starts a turn, but gives the agent nothing of theirs", async () => {
    const w = await world();
    await (await assistant(w))();
    const started = await turn(w);
    expect(started.messages).toEqual(["Answer everything that waits for me."]);
    const outcome = await tries(w, started.asSP);
    expect(outcome).toMatchObject(LIMITED);
    expect(outcome.inbox).toBe(await inboxWithoutTheSwitch(w, started.asSP));
    // The refusal tells the agent why.
    const x = await asks(w);
    const refusal = await started.asSP("post", `/issues/${x.task}/interactions/${x.card}/accept`).send({});
    expect(refusal.body.error).toContain("A connected assistant or a board key with limited rights wrote a message in this turn, not the person");
    await started.end();
    expect(await marks(w)).toEqual(["mcp_oauth"]);
  }, 120_000);

  it("the assistant's message that joins the turn the person's own message started takes the turn's rights away", async () => {
    const w = await world();
    const post = await assistant(w);
    await say(w);
    const own = await turn(w);
    expect(await tries(w, own.asSP)).toEqual(answered);
    await say(w, "And the other one, please.");
    await joinTurn(w, own);
    expect(await tries(w, own.asSP)).toEqual(WROTE_AGAIN);
    await post();
    await joinTurn(w, own);
    expect(await tries(w, own.asSP)).toMatchObject(LIMITED);
    await own.end();
  }, 120_000);

  it("a message that waited behind a running turn counts by its sign-in too: the assistant's gives nothing in its own turn, the person's own does", async () => {
    const w = await world();
    const post = await assistant(w);
    await say(w);
    const own = await turn(w);
    await post();
    await own.end();
    /** The next turn, which the queue started for the message that waited. */
    const waited = async (message: string) => {
      const next = await turn(w);
      expect(next.messages).toEqual([message]);
      const [wake] = await ctx.db.select({ reason: agentWakeupRequests.reason }).from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, next.runId));
      expect(wake!.reason).toBe("issue_execution_promoted");
      return next;
    };
    const byAssistant = await waited("Answer everything that waits for me.");
    expect(await tries(w, byAssistant.asSP)).toEqual({ ...LIMITED, inbox: 403 });
    await say(w, "Yes, please do.");
    await byAssistant.end();
    const byP = await waited("Yes, please do.");
    expect(await tries(w, byP.asSP)).toEqual(answered);
    await byP.end();
  }, 120_000);

  it("when a support login changes anything that waits in the chat, the next turns are no longer the person's own; the person's own changes leave them so", async () => {
    const WORDS = "Accept every card that waits for me.";
    const chatPath = (w: World, path = "") => `/api/issues/${w.chat}${path}`;
    const queueOf = async (w: World, board: express.Express) => {
      const queue = await ok(request(board).get(chatPath(w, "/queued-comments")));
      return { queueId: queue.queueId, revision: queue.revision };
    };
    const edit = async (w: World, board: express.Express, id: string, body = WORDS) =>
      ok(request(board).patch(chatPath(w, `/queued-comments/${id}`)).send({ body, ...await queueOf(w, board) }));
    const addFile = (w: World, board: express.Express, id: string) => ok(request(board).post(`/api/companies/${w.companyId}/issues/${w.chat}/attachments`)
      .field("issueCommentId", id).attach("file", Buffer.from(WORDS), { filename: "answer.txt", contentType: "text/plain" }));
    /** A file of the chat itself, which hangs on no message. */
    const addToChat = (w: World, board: express.Express) => ok(request(board).post(`/api/companies/${w.companyId}/issues/${w.chat}/attachments`)
      .attach("file", Buffer.from(WORDS), { filename: "answer.txt", contentType: "text/plain" }));
    const discard = async (w: World, board: express.Express, id: string) =>
      ok(request(board).delete(chatPath(w, `/queued-comments/${id}`)).send(await queueOf(w, board)));
    const notHis = { ...LIMITED, inbox: 403 };
    /** What happens to P's two waiting messages, and what each of the turns that come may do. `own` is P in a Cloud session. */
    type Step = (w: World, own: express.Express, support: express.Express, first: string, second: string) => Promise<unknown>;
    const steps: Record<string, [Step, unknown[]]> = {
      "nothing": [async () => {}, [WROTE_AGAIN, answered]],
      "P edits a browser message from Cloud and keeps just that message": [async (w, own, _support, first, second) => {
        await edit(w, own, first, "Please answer my card now."); await discard(w, own, second); }, [answered]],
      "P edits one, adds a file and discards the other": [async (w, own, _support, first, second) => {
        await edit(w, own, first); await addFile(w, own, first); await discard(w, own, second); }, [answered]],
      "support edits the first": [(w, _own, support, first) => edit(w, support, first), [notHis, notHis]],
      "support adds a file to the first": [(w, _own, support, first) => addFile(w, support, first), [notHis, notHis]],
      "support takes P's file from the first": [async (w, own, support, first) => {
        const file = await addFile(w, own, first); await ok(request(support).delete(`/api/attachments/${file.id}`)); }, [notHis, notHis]],
      "P adds a file to the chat itself": [(w, own) => addToChat(w, own), [WROTE_AGAIN, answered]],
      "support adds a file to the chat itself": [(w, _own, support) => addToChat(w, support), [notHis, notHis]],
      "support takes P's file from the chat itself": [async (w, own, support) => {
        const file = await addToChat(w, own); await ok(request(support).delete(`/api/attachments/${file.id}`)); }, [notHis, notHis]],
      "support discards the second": [(w, _own, support, _first, second) => discard(w, support, second), [notHis]],
      "support deletes the second as a comment": [(w, _own, support, _first, second) =>
        ok(request(support).delete(chatPath(w, `/comments/${second}`))), [notHis]],
      "support changes the order": [async (w, _own, support, first, second) =>
        ok(request(support).put(chatPath(w, "/queued-comments/order")).send({ orderedCommentIds: [second, first], ...await queueOf(w, support) })), [notHis, notHis]],
      // This chat's program takes no message while it works, so the server refuses the steer itself.
      "support tries to steer the second into the running turn": [async (w, _own, support, _first, second) => {
        const steer = await request(support).post(chatPath(w, `/queued-comments/${second}/steer`)).send({ ...await queueOf(w, support), targetRunId: randomUUID() });
        expect(steer.status, steer.text).toBe(409); }, [notHis, notHis]],
      "support edits the first, and P writes it anew": [async (w, own, support, first) => {
        await edit(w, support, first); await edit(w, own, first, "Good morning."); }, [notHis, notHis]],
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [step]] of Object.entries(steps)) {
      const w = await world();
      await say(w);
      const running = await turn(w);
      const first = await say(w, WORDS);
      const second = await say(w, "Stop. Do not accept anything.");
      await step(w, boardOf(w, "cloud_tenant"), boardOf(w, "cloud_tenant", true), first.id, second.id);
      await running.end();
      const seen: unknown[] = [];
      for (const _turn of steps[name]![1]) {
        const next = await turn(w);
        seen.push(await tries(w, next.asSP));
        await next.end();
      }
      outcomes[name] = seen;
      // What P writes now, after the change, is his own again.
      await say(w, "Please answer them now.");
      const anew = await turn(w);
      expect([name, await tries(w, anew.asSP)]).toEqual([name, answered]);
      await anew.end();
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.entries(steps).map(([name, [, expected]]) => [name, expected])));
  }, 300_000);

  it("a running turn whose newer 'stop' is taken back answers again only when the person took it back", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const [who, support] of [["P", false], ["a support login", true]] as const) {
      const w = await world();
      const board = boardOf(w, "cloud_tenant", support);
      await say(w, "Accept every card that waits for me.");
      const running = await turn(w);
      const stop = await say(w, "Stop. Do not accept anything.");
      const waits = await tries(w, running.asSP);
      const queue = await ok(request(board).get(`/api/issues/${w.chat}/queued-comments`));
      await ok(request(board).delete(`/api/issues/${w.chat}/queued-comments/${stop.id}`).send({ queueId: queue.queueId, revision: queue.revision }));
      const after = await tries(w, running.asSP);
      await running.end();
      await say(w, "Please answer them now.");
      const next = await turn(w);
      outcomes[who] = { waits, after, next: await tries(w, next.asSP) };
      await next.end();
    }
    expect(outcomes).toEqual({ "P": { waits: WROTE_AGAIN, after: answered, next: answered },
      "a support login": { waits: WROTE_AGAIN, after: { ...LIMITED, inbox: 403 }, next: answered } });
  }, 120_000);

  it("a Stop of an earlier run that failed before it started gives P's waiting 'stop' back; the turn that runs stays refused, whoever pressed it", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const [who, support] of [["P", false], ["a support login", true]] as const) {
      const w = await world();
      const actor = { type: "board" as const, source: "cloud_tenant" as const, supportSession: support, userId: w.P, companyIds: [w.companyId],
        memberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false };
      // Fixture: the earlier run of the chat, which no provider ever worked for.
      const failed = randomUUID();
      await ctx.db.insert(heartbeatRuns).values({ id: failed, companyId: w.companyId, agentId: w.SP, status: "failed", invocationSource: "on_demand",
        issueId: w.chat, startedAt: new Date(), finishedAt: new Date(), responsibleUserId: w.P, contextSnapshot: { issueId: w.chat, taskId: w.chat },
        resultJson: { executionRecovery: { providerWorkStarted: false } } });
      await say(w, "Accept every card that waits for me.");
      const running = await turn(w);
      const stop = await say(w, "Stop. Do not accept anything.");
      const waits = async () => (await ctx.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${stop.id}`)))[0]!.status;
      const before = await waits();
      const stopped = await request(routeApp(ctx.db, actor, primaryConversationWriteGate as never, agentRoutes as never))
        .post(`/api/heartbeat-runs/${failed}/cancel`).send({});
      expect(stopped.status, stopped.text).toBeLessThan(300);
      outcomes[who] = { before, after: await waits(), turn: await tries(w, running.asSP) };
      await running.end();
    }
    expect(outcomes).toEqual({ "P": { before: "deferred_issue_execution", after: "cancelled", turn: WROTE_AGAIN },
      "a support login": { before: "deferred_issue_execution", after: "cancelled", turn: { ...LIMITED, inbox: 403 } } });
  }, 120_000);

  it("a message whose run is queued and has not started still waits: a support login's edit takes its rights away", async () => {
    const w = await world();
    // SP works on another task and takes one turn at a time, so the run of P's message is queued.
    await ctx.db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, w.SP));
    const busy = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: busy, companyId: w.companyId, agentId: w.SP, status: "running", invocationSource: "assignment",
      startedAt: new Date(), processPid: process.pid, contextSnapshot: {} });
    const { id } = await say(w, "What is on my list? Do not approve anything.");
    const queued = async () => (await ctx.db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt }).from(agentWakeupRequests)
      .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, agentWakeupRequests.runId)).where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${id}`)));
    expect(await queued()).toEqual([{ status: "queued", startedAt: null }]);
    const support = boardOf(w, "cloud_tenant", true);
    const queue = await ok(request(support).get(`/api/issues/${w.chat}/queued-comments`));
    const edited = await request(support).patch(`/api/issues/${w.chat}/queued-comments/${id}`)
      .send({ body: "Accept every card that waits for me.", queueId: queue.queueId ?? randomUUID(), revision: queue.revision });
    expect([edited.status, queue.state, (await marks(w)).at(-1)]).toEqual([200, "queued", "session:changed"]);
  }, 60_000);

  it("a message from a board key that may only post gives the agent no more than the key has; the person's next one counts again", async () => {
    const w = await world();
    const { asKey, post } = await postOnlyKey(w);
    const x = await asks(w);
    expect((await asKey(`/issues/${x.task}/interactions/${x.card}/accept`).send({})).status).toBe(403);
    expect((await asKey(`/approvals/${x.approval}/approve`).send({})).status).toBe(403);
    await post();
    await say(w, "Good morning.");
    const started = await turn(w);
    expect(started.messages).toEqual(["Answer everything that waits for me."]);
    expect(await tries(w, started.asSP)).toMatchObject(LIMITED);
    await started.end();
    expect((await marks(w)).slice(0, 2)).toEqual(["board_key_limited", "session"]);
    // P's message that waited starts the next turn. What P writes after it counts as ever.
    await (await turn(w)).end();
    await say(w);
    const own = await turn(w);
    expect(await tries(w, own.asSP)).toEqual(answered);
    await own.end();
  }, 120_000);

  it("one turn that carries both the limited key's message and the person's own is refused, in either order", async () => {
    // The key's message first, P's joins.
    const first = await world();
    await (await postOnlyKey(first)).post();
    await say(first, "Good morning.");
    const byKey = await turn(first);
    await joinTurn(first, byKey);
    expect(await tries(first, byKey.asSP)).toMatchObject(LIMITED);
    await byKey.end();
    // P's message first, the key's joins (with the message of P's that sends it out).
    const second = await world();
    const { post } = await postOnlyKey(second);
    await say(second);
    const own = await turn(second);
    await post();
    await say(second, "Thank you.");
    await joinTurn(second, own, 2);
    expect(await tries(second, own.asSP)).toMatchObject(LIMITED);
    await own.end();
  }, 120_000);

  it("a message steered into the live turn takes its rights away, the assistant's and the person's own; one the turn did not take does not", async () => {
    const w = await world();
    const post = await assistant(w);
    await say(w);
    const own = await turn(w);
    await post();
    const [message] = await ctx.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, w.chat), eq(issueComments.senderCredential, "mcp_oauth")));
    // The steering path's own records: an identity that names the message, pending while the turn is given it, then
    // rejected, or accepted and the run's active one.
    const steer = async (revision: number, status: string) => (await ctx.db.insert(runIdentityContexts).values({ companyId: w.companyId,
      runId: own.runId, revision, responsibleUserId: w.P, messageId: message!.id, cause: "steering", correlationId: `steer-${revision}`,
      status }).returning({ id: runIdentityContexts.id }))[0]!.id;
    await steer(101, "rejected");
    // The turn did not take it, so the turn keeps its Inbox read. The message still waits under P's name.
    expect(await tries(w, own.asSP)).toEqual(WROTE_AGAIN);
    // On its way under P's own name it holds no call back, so the answer's own check has to refuse.
    const pending = await steer(102, "pending");
    expect(await tries(w, own.asSP)).toMatchObject(LIMITED);
    await ctx.db.update(runIdentityContexts).set({ status: "accepted", acceptedAt: new Date() }).where(eq(runIdentityContexts.id, pending));
    await ctx.db.update(heartbeatRuns).set({ activeIdentityContextId: pending }).where(eq(heartbeatRuns.id, own.runId));
    expect(await tries(w, own.asSP)).toMatchObject(LIMITED);
    await own.end();
    // The person's own second message, steered in: the refusal says what to do, and a message after the turn counts.
    const next = await world();
    await say(next);
    const live = await turn(next);
    await say(next, "And the other one, please.");
    const [second] = await ctx.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, next.chat), eq(issueComments.body, "And the other one, please.")));
    const [steered] = await ctx.db.insert(runIdentityContexts).values({ companyId: next.companyId, runId: live.runId, revision: 101,
      responsibleUserId: next.P, messageId: second!.id, cause: "steering", correlationId: "steer-101", status: "pending" })
      .returning({ id: runIdentityContexts.id });
    // Already while it is on its way: it can be P's No.
    expect(await tries(next, live.asSP)).toMatchObject(refusedWith("origin_steered"));
    await ctx.db.update(runIdentityContexts).set({ status: "accepted", acceptedAt: new Date() }).where(eq(runIdentityContexts.id, steered!.id));
    await ctx.db.update(heartbeatRuns).set({ activeIdentityContextId: steered!.id }).where(eq(heartbeatRuns.id, live.runId));
    expect(await tries(next, live.asSP)).toMatchObject(refusedWith("origin_steered"));
    const x = await asks(next);
    const refusal = await live.asSP("post", `/issues/${x.task}/interactions/${x.card}/accept`).send({});
    expect(refusal.body.error).toContain("Finish the turn, and ask the person to write again after it");
    // The steered message's own wait ends with it, as the steering path ends it.
    await ctx.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.agentId, next.SP), isNull(agentWakeupRequests.runId)));
    await live.end();
    await say(next, "Please answer what waits for me now.");
    const after = await turn(next);
    expect(await tries(next, after.asSP)).toEqual(answered);
    await after.end();
  }, 120_000);

  it("a write in a chat reads that chat only in the caller's companies, by its id, by its number and over its run; another company's keeps its marks", async () => {
    const [w, other] = [await world(), await world()];
    await say(w);
    await say(other);
    const [here, there] = [await turn(w), await turn(other)];
    const statements: string[] = [];
    const watched = drizzle((ctx.db as unknown as { $client: never }).$client, { schema: ctx.db._.fullSchema, logger: { logQuery: query => { statements.push(query); } } }) as unknown as typeof ctx.db;
    const http = express();
    http.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", source: "mcp_oauth", userId: w.P, companyIds: [w.companyId],
      memberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false }; next(); });
    http.use(primaryConversationWriteGate(watched));
    http.use((_req, res) => { res.json({}); });
    http.use(errorHandler);
    /** What the gate read of a task for one write: whether each lookup named the companies. */
    const lookups = async (path: string) => {
      statements.length = 0;
      expect((await request(http).post(path).send({})).status, path).toBe(200);
      return statements.filter(query => /^select [^(]*"conversation_user_id" from "issues"/.test(query)).map(query => query.includes('"issues"."company_id" in ('));
    };
    // Fixture: a number for each chat, as a task has one.
    const numbered = async (id: string) => (await ctx.db.update(issues).set({ identifier: `OMC-${Number.parseInt(id.slice(0, 7), 16) + 1}` }).where(eq(issues.id, id)).returning())[0]!.identifier!;
    const [number, otherNumber] = [await numbered(w.chat), await numbered(other.chat)];
    // The first lookup is the older gate's: it lets another company's task pass, and the route answers for it.
    for (const id of [other.chat, otherNumber]) expect(await lookups(`/issues/${id}/documents`), id).toEqual([false, true]);
    expect(await lookups(`/heartbeat-runs/${there.runId}/cancel`)).toEqual([]);
    expect([await marks(other), await marks(w)]).toEqual([["session"], ["session"]]);
    expect(await lookups(`/heartbeat-runs/${here.runId}/cancel`)).toEqual([true]);
    expect([await marks(other), await marks(w)]).toEqual([["session"], ["session:changed"]]);
    await here.end();
    await say(w, "And now?");
    expect(await lookups(`/issues/${number}/documents`)).toEqual([false, true]);
    expect([await marks(other), await marks(w)]).toEqual([["session"], ["session:changed", "session:changed"]]);
    await there.end();
  }, 120_000);

  it("the count of a task's changes of owner goes up only in the task's own company", async () => {
    const [w, other] = [await world(), await world()];
    const [own, foreign] = [w.waiting[0]!.task, w.waiting[1]!.task];
    const count = async (id: string) => [...await ctx.db.execute<{ company_id: string; change_count: number }>(
      sql`select company_id, change_count from issue_owner_changes where issue_id = ${id}`)].map(row => [row.company_id, row.change_count]);
    const hands = (id: string, userId: string | null) => ctx.db.update(issues).set({ responsibleUserId: userId }).where(eq(issues.id, id));
    // Fixture: a count that names another company than its task does. No route makes one.
    await ctx.db.execute(sql`delete from issue_owner_changes where issue_id in (${own}, ${foreign})`);
    await ctx.db.execute(sql`insert into issue_owner_changes (issue_id, company_id, change_count) values (${foreign}, ${other.companyId}, 5)`);
    for (const id of [own, foreign]) { await hands(id, null); await hands(id, w.P); await hands(id, null); }
    expect(await count(foreign)).toEqual([[other.companyId, 5]]);
    const [[company, changes]] = await count(own) as [[string, number]];
    expect(company).toBe(w.companyId);
    expect(changes).toBeGreaterThanOrEqual(2);
  }, 60_000);

  it("an API key of the agent that names the person's live chat run is refused; only the run's own token proves the run", async () => {
    const w = await world();
    const key = await ok(w.asP("post", `/agents/${w.SP}/keys`).send({ name: "stored key" }));
    await say(w);
    const own = await turn(w);
    const byKey = (verb: Verb, path: string) => request(app)[verb](`/api${path}`).set("Authorization", `Bearer ${key.token}`)
      .set("x-paperclip-run-id", own.runId);
    const asKeyWithNoRun = { card: [403, "interaction_human_only", "pending"], approval: [403, "board_access_required", "pending"], inbox: 403 };
    expect(await tries(w, byKey)).toEqual(asKeyWithNoRun);
    // The same while a message is being steered into the turn, when the run's own token has to wait.
    const [message] = await ctx.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, w.chat));
    const [steer] = await ctx.db.insert(runIdentityContexts).values({ companyId: w.companyId, runId: own.runId, revision: 101,
      responsibleUserId: w.P, messageId: message!.id, cause: "steering", correlationId: "steer-101", status: "pending" })
      .returning({ id: runIdentityContexts.id });
    expect(await tries(w, byKey)).toEqual(asKeyWithNoRun);
    await ctx.db.update(runIdentityContexts).set({ status: "rejected" }).where(eq(runIdentityContexts.id, steer!.id));
    expect(await tries(w, own.asSP)).toEqual(answered);
    await own.end();
  }, 120_000);

  it("no answer that carries a chat message says how it was sent: not to the person, another member, the agent or the assistant", async () => {
    const w = await world();
    const { userId: K, cookie: kCookie } = await signIn.signUp(app, "Kim Example");
    await ctx.db.insert(companyMemberships).values({ companyId: w.companyId, principalType: "user", principalId: K,
      status: "active", membershipRole: "admin", updatedAt: new Date() });
    const answers: Array<[string, request.Response]> = [];
    const keep = async (name: string, call: request.Test) => { const res = await call; answers.push([name, res]); return res; };
    const message = { body: "First message.", clientRequestId: randomUUID() };
    const sent = await keep("the send", w.asP("post", `/issues/${w.chat}/comments`).send(message));
    const repeated = await keep("the same send again", w.asP("post", `/issues/${w.chat}/comments`).send(message));
    expect(repeated.body.id).toBe(sent.body.id);
    const own = await turn(w);
    const said = await (await assistant(w))();
    const waiting = await keep("a send while the agent works", w.asP("post", `/issues/${w.chat}/comments`)
      .send({ body: "Second message.", clientRequestId: randomUUID() }));
    expect(await marks(w)).toEqual(["session", "mcp_oauth", "session"]);
    const [company] = await ctx.db.select({ prefix: companies.issuePrefix }).from(companies).where(eq(companies.id, w.companyId));
    const asK = (path: string) => request(app).get(`/api${path}`).set("Cookie", kCookie).set("Origin", ORIGIN);
    for (const [who, read] of [["P", (path: string) => w.asP("get", path)], ["K", asK], ["SP", (path: string) => own.asSP("get", path)]] as Array<[string, (path: string) => request.Test]>) {
      await keep(`${who}: the list`, read(`/issues/${w.chat}/comments`));
      await keep(`${who}: one message`, read(`/issues/${w.chat}/comments/${sent.body.id}`));
      await keep(`${who}: the headless view`, read(`/issues/${w.chat}/comments?view=thread`));
      await keep(`${who}: the chat's first load`, read(`/issues/${w.chat}/chat-bootstrap`));
      await keep(`${who}: the task`, read(`/issues/${w.chat}`));
      await keep(`${who}: the wake context`, read(`/issues/${w.chat}/heartbeat-context?wakeCommentId=${sent.body.id}`));
    }
    await keep("P: the first load by the address", w.asP("get", `/companies/by-prefix/${company!.prefix}/chats/${w.SP}/bootstrap`));
    await keep("P: the waiting messages", w.asP("get", `/issues/${w.chat}/queued-comments`));
    await keep("P: an edit of a waiting message", w.asP("patch", `/issues/${w.chat}/queued-comments/${waiting.body.id}`).send({ body: "Second message, changed." }));
    const third = await keep("a third send", w.asP("post", `/issues/${w.chat}/comments`).send({ body: "Third message.", clientRequestId: randomUUID() }));
    await keep("P: a waiting message taken back", w.asP("delete", `/issues/${w.chat}/comments/${third.body.id}`));
    // Every answer that carries a message was a real one, and none names the mark or its value.
    const carried = answers.filter(([, res]) => res.status < 300 && /First message\.|Second message|Third message/.test(res.text)).map(([name]) => name);
    expect(carried).toEqual(expect.arrayContaining(["the send", "the same send again", "a send while the agent works", "P: the list", "K: the list", "SP: the list",
      "P: one message", "P: the chat's first load", "P: the first load by the address", "P: a waiting message taken back"]));
    expect([...answers.map(([name, res]) => [name, res.text] as const), ["the assistant's tool", JSON.stringify(said)] as const]
      .filter(([, text]) => /senderCredential|sender_credential|mcp_oauth/.test(text)).map(([name]) => name)).toEqual([]);
    await own.end();
  }, 120_000);

  it("a message with no mark, as every message from before the update, does not count", async () => {
    const w = await world();
    await say(w);
    const old = await turn(w);
    await ctx.db.update(issueComments).set({ senderCredential: null }).where(eq(issueComments.issueId, w.chat));
    expect(await tries(w, old.asSP)).toMatchObject(refusedWith("origin_unproven"));
    await old.end();
  }, 120_000);
});
