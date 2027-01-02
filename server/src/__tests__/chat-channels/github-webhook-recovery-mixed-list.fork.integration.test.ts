import { beforeAll, expect, it, onTestFinished, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { generateKeyPairSync, randomInt, randomUUID } from "node:crypto";
import { agents, chatActions, chatDeliveries, chatEndpoints, chatExternalPrincipals, chatSdkState } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { chatCredentialMutationLease } from "../../services/chat-credential-mutation-lease.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createChatSdkRuntime } from "../../services/chat-sdk-runtime.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";

// GitHub lists the recent deliveries of every kind of event an app receives. The scan looks for missed comments only, so
// whatever else stands in the list must not keep it from them. Real server service, real scan, real PostgreSQL; GitHub is
// faked only at its HTTP boundary.
describeEmbeddedPostgres("chat channels: github webhook recovery from a list of mixed events", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const { recordGitHubWebhookVerification, signedGitHubWebhookRequest } = createGitHubHarness(h);
  const at = (secondsAgo: number, rest: string) => new Date(Date.now() - secondsAgo * 1000).toISOString().replace(/\.\d{3}Z$/, rest);

  // A linked GitHub user and a real process agent. The same service handles setup,
  // the scan, signed webhooks and retries. Only GitHub's HTTP responses are supplied.
  async function commentFlow(secondsAgo = 30, event: "issue_comment" | "pull_request_review_comment" = "issue_comment") {
    const { companyId, assignedAgentId } = await h.seedCompany();
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: "/bin/true" } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, assignedAgentId)));
    const owner = { id: 1357, login: "paperclipai", type: "Organization" };
    const repository = { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner, private: false };
    const permissions = { contents: "read", checks: "write", issues: "write", metadata: "read", pull_requests: "write" };
    const app = {
      id: randomInt(1, 1_000_000_000), slug: `reader-${companyId.slice(0, 8)}`, name: "Reader", owner, permissions,
      events: ["pull_request", "issues", "github_app_authorization", "installation", "installation_repositories",
        "issue_comment", "pull_request_review_comment", "pull_request_review"],
    };
    const bot = { id: 800001, login: `${app.slug}[bot]`, type: "Bot" };
    const user = { id: 42, login: "octocat", type: "User" };
    const guid = randomUUID(), deliveryId = "9007199254740993", body = `@${app.slug} recover the original request ${randomUUID()}`;
    const second = at(secondsAgo, ""), floor = at(60, ".250Z");
    const original = {
      id: deliveryId, guid, event, action: "created", delivered_at: `${second}.876Z`, status_code: 502, redelivery: false,
      installation_id: 2468, repository_id: repository.id, throttled_at: null,
    };
    const issue = event === "issue_comment";
    const target = { id: 9190, number: 91, body: "" };
    const comment = {
      id: 9191, body, user, created_at: second + "Z", updated_at: second + "Z",
      [issue ? "issue_url" : "pull_request_url"]: `https://api.github.com/repos/${repository.full_name}/${issue ? "issues" : "pulls"}/91`,
    };
    const payload = {
      action: "created", comment, repository, sender: user, installation: { id: 2468 },
      ...(issue ? { issue: target } : { pull_request: target }),
    };
    const current = { ...comment };
    const details = new Map([[deliveryId, original]]);
    let page: Record<string, unknown>[] = [original];
    let failure: number | "interrupted" | "malformed" | undefined;
    let tokenFailure: number | undefined;
    const requests: string[] = [], posts: string[] = [];
    const github: typeof fetch = async (input, init) => {
      const { origin, pathname } = new URL(input instanceof Request ? input.url : input);
      if (origin !== "https://api.github.com") throw new Error("Unexpected provider");
      requests.push(pathname);
      // GitHub sends numeric IDs, even when they exceed Number.MAX_SAFE_INTEGER.
      const json = (data: unknown, status = 200) => new Response(
        JSON.stringify(data).replaceAll(`"${deliveryId}"`, deliveryId),
        { status, headers: { "content-type": "application/json" } },
      );
      if (pathname === "/app") return json(app);
      if (pathname === "/app/installations") return json([{ id: 2468, account: owner, permissions, suspended_at: null }]);
      if (pathname === "/app/installations/2468") return json({ permissions, suspended_at: null });
      if (pathname === "/app/installations/2468/access_tokens") {
        return tokenFailure ? new Response(null, { status: tokenFailure }) : json({ token: randomUUID() }, 201);
      }
      if (pathname === "/installation/repositories") return json({ repositories: [repository] });
      if (pathname === "/installation/token") return new Response(null, { status: 204 });
      if (pathname.startsWith("/users/")) return json(bot);
      if (pathname.endsWith("/reactions")) return init?.method === "POST" ? json({ id: 1, user: bot, content: "eyes" }, 201) : json([]);
      if (pathname === `/repos/${repository.full_name}/${issue ? "issues" : "pulls"}/comments/9191`) {
        if (failure === "malformed") return new Response("{");
        if (failure === "interrupted") {
          return new Response(new ReadableStream({
            start(controller) { controller.enqueue(new TextEncoder().encode("{")); },
            pull(controller) { controller.error(new Error("connection closed")); },
          }));
        }
        return failure ? new Response(null, { status: failure }) : json(current);
      }
      if (pathname === "/app/hook/config") return json({ url, content_type: "json", insecure_ssl: "0" });
      if (pathname === "/app/hook/deliveries") return json(page);
      if (pathname.endsWith("/attempts")) {
        posts.push(pathname);
        return new Response(null, { status: 202 });
      }
      const detail = details.get(pathname.split("/").pop()!);
      if (detail) return json({ ...detail, url, request: { payload } });
      throw new Error(`Unexpected GitHub request: ${pathname}`);
    };
    // The SDK also uses the global transport for reactions.
    vi.stubGlobal("fetch", github);
    onTestFinished(() => { vi.unstubAllGlobals(); });
    const heartbeat = heartbeatService(db);
    const service = chatChannelService(db, {
      fetch: github, publicBaseUrl: "https://paperclip.example", runtime: createChatSdkRuntime(),
      heartbeat, deferWebhookProcessing: true,
    });
    h.fixtureServices.add(service);
    const endpoint = await service.create(companyId, { provider: "github", assignedAgentId }, "owner-user");
    const url = `https://paperclip.example/api/chat-webhooks/${endpoint.publicId}/github`;
    const { webhookSecret } = await service.generateSetupSecret(endpoint.id, "owner-user");
    await recordGitHubWebhookVerification(service, endpoint.publicId, webhookSecret);
    const privateKey = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" }).toString();
    await service.configure(endpoint.id, { action: "configure", credentials: { appId: String(app.id), privateKey } }, "owner-user");
    const [resource] = await service.listResources(endpoint.id);
    await service.replaceResources(endpoint.id, [{ id: resource!.id, enabled: true }]);
    await db.insert(chatExternalPrincipals).values({ companyId, provider: "github", providerAccountId: owner.login, externalId: "42" });
    await h.linkLifecycleFixtureActor({ companyId, endpointId: endpoint.id, externalId: "42" });
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, endpoint.id));
    await service.processFailedGitHubWebhookDeliveries(5, endpoint.id);
    const checkpoint = () => db.select().from(chatSdkState).where(and(
      eq(chatSdkState.endpointId, endpoint.id), eq(chatSdkState.stateKey, "paperclip:github-webhook-recovery:v1"),
    )).then(rows => rows[0]!);
    const send = (delivery: string, data: unknown) => service.handleWebhook(endpoint.publicId, "github",
      signedGitHubWebhookRequest({ delivery, event, payload: data, webhookSecret, url }));
    const stored = () => h.readChatDeliveriesByEndpointId(endpoint.id);
    return {
      companyId, service, endpoint, original, guid, body, deliveryId, payload, requests, posts, send, stored, second,
      asked: [`/app/hook/deliveries/${deliveryId}/attempts`],
      setDeliveries(rows: Record<string, unknown>[]) { page = rows; },
      setDetail(row: typeof original) { details.set(row.id, row); },
      setCanonicalComment(fields: Partial<typeof comment>) { Object.assign(current, fields); },
      failCommentRead(status?: typeof failure) { failure = status; },
      failTokenRead(status?: number) { tokenFailure = status; },
      ingress: (id: string = guid) => db.select().from(chatActions).where(and(
        eq(chatActions.endpointId, endpoint.id), eq(chatActions.providerActionId, `github_webhook_ingress:${id}`),
      )).then(rows => rows[0]),
      async processMessages(orphanAttempt?: number) {
        for (const row of await stored()) {
          if (row.state !== "received" && row.state !== "retry") continue;
          if (orphanAttempt !== undefined && row.attempts >= orphanAttempt) continue;
          await db.update(chatDeliveries).set({ nextAttemptAt: new Date(0) })
            .where(and(eq(chatDeliveries.id, row.id), eq(chatDeliveries.state, row.state), eq(chatDeliveries.attempts, row.attempts)));
          await service.processPendingDeliveries(1, row.id);
        }
        // A scheduled drain may own the lease. The ingress receipt alone
        // proves neither the comment nor the corresponding heartbeat wake.
        await vi.waitFor(async () => {
          const rows = await stored();
          if (orphanAttempt !== undefined) {
            expect(rows).toMatchObject([{ attempts: orphanAttempt, state: orphanAttempt <= 12 ? "retry" : "filtered" }]);
            return;
          }
          const messages = rows.filter(row => row.eventKind !== "message_updated");
          expect(messages).toMatchObject([{ state: "processed" }]);
          const wakes = await db.select({ status: chatActions.status, deliveryId: chatActions.deliveryId })
            .from(chatActions).where(and(eq(chatActions.endpointId, endpoint.id), eq(chatActions.kind, "inbound_wakeup")));
          expect(wakes).toEqual([{ status: "processed", deliveryId: messages[0]!.id }]);
        }, { timeout: 20_000 });
        await heartbeat.drainActiveRunExecutions();
        return (await h.readIssueCommentsByCompanyId(companyId)).map(row => row.body);
      },
      async check() {
        const { id, value } = await checkpoint();
        await db.update(chatSdkState).set({ value: { ...(value as object), floor, nextScanAt: new Date(0).toISOString() } })
          .where(eq(chatSdkState.id, id));
        await service.processFailedGitHubWebhookDeliveries(5, endpoint.id);
        return (await checkpoint()).value;
      },
      async arrivesTwice() {
        for (let time = 0; time < 2; time += 1) {
          const response = await send(guid, payload);
          expect(response.status).toBeLessThan(300);
        }
      },
    };
  }

  type Context = Awaited<ReturnType<typeof commentFlow>>;
  const listReads = (context: Context) => context.requests.filter(path => path === "/app/hook/deliveries").length;
  const receipts = (context: Context) => db.select({ id: chatActions.providerActionId }).from(chatActions)
    .where(and(eq(chatActions.endpointId, context.endpoint.id), eq(chatActions.kind, "github_webhook_recovery")));

  it("asks once for the missed comment, and for nothing else in the list", async () => {
    const context = await commentFlow();
    try {
      const row = (id: number, secondsAgo: number, fields: Record<string, unknown>) => ({
        ...context.original, id, guid: randomUUID(), delivered_at: new Date(Date.now() - secondsAgo * 1000).toISOString(), ...fields,
      });
      const arrivedLater = randomUUID();
      context.setDeliveries([
        row(91005, 14, { event: "projects_v2_item", action: "edited", repository_id: null }),
        // The second comment: its first try failed, its second got through.
        row(91004, 16, { guid: arrivedLater, redelivery: true, status_code: 200 }),
        row(91003, 18, { event: "repository_dispatch", action: "Deploy-42.production" }),
        row(0, 20, { event: "check_run", action: "completed", installation_id: 0 }),
        context.original,
        row(91001, 40, { guid: arrivedLater }),
      ]);

      expect(await context.check()).toMatchObject({ outcome: "scanned", requested: 1 });
      expect(context.posts).toEqual([`/app/hook/deliveries/${context.deliveryId}/attempts`]);
      expect(await receipts(context)).toEqual([{ id: `github_webhook_recovery:${context.guid}` }]);

      expect(await context.check()).toMatchObject({ outcome: "scanned", requested: 0 });
      expect(listReads(context)).toBe(2);
      expect(context.posts).toHaveLength(1);
    } finally {
      await context.service.shutdown();
    }
  });

  // Each row is one missed comment: how the single delivery writes the time that the list gives with nine places, when the
  // comment was written, and whether the server asks GitHub for it.
  it.each([
    ["the same places", ".876543219Z", 30, 1],
    ["fewer places", ".876Z", 30, 1],
    ["no places", "Z", 30, 1],
    ["another time", ".877Z", 30, 0],
    ["the same places, for a comment from the second in which the window starts", ".876543219Z", 60, 0],
  ])("reads a list with nanoseconds and a single delivery with %s, and always takes a later delivery", async (_form, places, secondsAgo, requested) => {
    const context = await commentFlow(secondsAgo);
    const { second, asked, check, arrivesTwice, stored } = context;
    const other = (id: number, delivered_at: string) => ({
      ...context.original, id, guid: randomUUID(), event: "check_run", action: "completed", delivered_at,
    });
    context.setDeliveries([
      other(91003, at(20, ".456900001Z")),
      other(91002, at(20, ".45610001Z")),
      { ...context.original, delivered_at: `${second}.876543219Z` },
    ]);
    // What GitHub answers for the delivery alone.
    Object.assign(context.original, { delivered_at: `${second}${places}` });

    expect(await check()).toMatchObject({ outcome: "scanned", requested });
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    expect(context.posts).toEqual(requested ? asked : []);

    await arrivesTwice();
    await vi.waitFor(async () => expect(await context.ingress()).toMatchObject({ status: "processed" }), { timeout: 20_000 });
    expect(await stored()).toMatchObject([{ providerEventId: "github:paperclipai/paperclip:issue:91:9191" }]);
  });

  it("looks once at comments that a time keeps out, and then reaches the older one behind them", async () => {
    const context = await commentFlow(30);
    const { second, asked, check } = context;
    const keptOut = Array.from({ length: 5 }, (_, index) => ({ ...context.original, id: String(10_000 + index), guid: randomUUID(), delivered_at: at(20, ".123456789Z") }));
    for (const row of keptOut) context.setDetail({ ...row, delivered_at: at(20, ".124Z") });
    context.setDeliveries([...keptOut, { ...context.original, delivered_at: `${second}.876543219Z` }]);
    Object.assign(context.original, { delivered_at: `${second}.876543219Z` });

    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 1 });
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    expect(context.posts).toEqual(asked);
    expect(context.requests.filter((entry) => /^\/app\/hook\/deliveries\/\d+$/.test(entry))).toHaveLength(6);
  });

  it.each([
    ["before the check", ".876543219Z"],
    ["after the check", ".876Z"],
    ["after the check", ".876543219Z"],
  ])("delivers an edit notice once if the comment changed %s (delivery precision %s)", async (when, fraction) => {
    const flow = await commentFlow(60);
    const { second, check, arrivesTwice, stored } = flow;
    Object.assign(flow.original, { delivered_at: second + fraction });
    const edit = () => flow.setCanonicalComment({ body: "Replacement by an unknown editor", updated_at: at(20, "Z") });
    if (when === "before the check") edit();
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0, leftOut: [flow.guid] });
    if (when === "after the check") edit();
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    expect(flow.posts).toEqual([]);

    await arrivesTwice();
    await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({ status: "processed" }));
    const rows = await stored();
    expect(rows).toHaveLength(1);
    expect(JSON.stringify(rows)).not.toContain(flow.body);
    expect(JSON.stringify(rows)).not.toContain("Replacement by an unknown editor");
    expect(await flow.processMessages()).toEqual([expect.stringContaining("edited on GitHub")]);
    expect(await h.readHeartbeatRunsByCompanyId(flow.companyId)).toHaveLength(1);
  });

  it.each(["issue_comment", "pull_request_review_comment"] as const)(
    "checks a late %s even without a scan, including an edit in the same second", async event => {
      const flow = await commentFlow(30, event);
      flow.setCanonicalComment({ body: "Replaced" });
      await flow.arrivesTwice();
      await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({ status: "processed" }));
      const comments = await flow.processMessages();
      expect(comments).toEqual([expect.stringContaining("edited on GitHub")]);
      expect(comments[0]).toContain(event === "issue_comment" ? "/issues/91#issuecomment-9191" : "/pull/91#discussion_r9191");
      expect(await h.readHeartbeatRunsByCompanyId(flow.companyId)).toHaveLength(1);
    },
  );

  it.each([["issue_comment", 404], ["pull_request_review_comment", 410]] as const)(
    "does not deliver a deleted %s (%i)", async (event, status) => {
      const flow = await commentFlow(30, event);
      flow.failCommentRead(status);
      await flow.arrivesTwice();
      await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({
        status: "cancelled", payload: { redacted: true },
      }));
      expect(await flow.stored()).toEqual([]);
    },
  );

  async function prepareEdit(flow: Context, order: "expired" | "pending" | "later") {
    const { payload, send, stored, setCanonicalComment, processMessages } = flow;
    const edit = { body: flow.body.split(" ")[0] + " replacement", updated_at: at(90, "Z") };
    const signedEdit = async () => {
      const id = randomUUID();
      const result = await send(id, {
        ...payload, action: "edited", changes: { body: { from: flow.body } }, comment: { ...payload.comment, ...edit },
      });
      expect(result.status).toBeLessThan(300);
      await vi.waitFor(async () => expect(await flow.ingress(id)).toMatchObject({ status: "processed" }));
    };
    setCanonicalComment(edit);
    if (order !== "later") {
      await signedEdit();
      // Advance the persisted deadlines, not the attempt count. No original exists yet.
      const attempts = order === "expired" ? 13 : 1;
      for (let i = 1; i <= attempts; i++) expect(await processMessages(i)).toEqual([]);
      expect(await stored()).toMatchObject([{
        eventKind: "message_updated", state: order === "expired" ? "filtered" : "retry",
      }]);
    }
    return signedEdit;
  }

  it.each(["expired", "pending", "later"] as const)("wakes once with an edit notice when the edit delivery is %s", async order => {
    const flow = await commentFlow(120);
    const { stored, processMessages } = flow;
    const signedEdit = await prepareEdit(flow, order);
    await flow.arrivesTwice();
    await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({ status: "processed" }));
    await processMessages();
    if (order === "later") await signedEdit();
    const comments = await processMessages();
    await vi.waitFor(async () => {
      const updates = (await stored()).filter(row => row.eventKind === "message_updated");
      expect(updates).toMatchObject([{ state: order === "expired" ? "filtered" : "processed" }]);
    }, { timeout: 20_000 });
    expect(comments.filter(text => text.includes("edited on GitHub"))).toHaveLength(1);
    expect(comments.join("\n")).not.toContain(flow.body);
    expect(await h.readHeartbeatRunsByCompanyId(flow.companyId)).toHaveLength(1);
  });

  it("does not mistake a token endpoint 404 for a deleted comment", async () => {
    const flow = await commentFlow();
    flow.failTokenRead(404);
    await flow.arrivesTwice();
    await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({
      status: "failed", result: { retryable: true },
    }));
    expect(await flow.stored()).toEqual([]);
  });

  it("does not redirect an edited request for a different recipient", async () => {
    const flow = await commentFlow();
    flow.payload.comment.body = "@another-bot please help";
    await flow.arrivesTwice();
    await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({ status: "cancelled" }));
    expect(await flow.stored()).toEqual([]);
  });

  // Let the real worker claim the same inbox row again; advance only its due time.
  async function retryIngress(flow: Context, attempts: number) {
    const action = (await flow.ingress())!;
    expect(action.result).toMatchObject({ attempts, retryable: true, retryAt: expect.any(String) });
    await db.update(chatActions).set({ result: { ...action.result, retryAt: new Date(0).toISOString() } })
      .where(eq(chatActions.id, action.id));
    await flow.service.processPendingGitHubWebhookIngress(1, action.id);
  }

  it.each(["another 503", "interrupted body", "busy preflight", "interrupted automatic callback"])(
    "preserves a late creation through four failed reads and then %s", async ending => {
      const edited = ending === "busy preflight" || ending === "interrupted body";
      const flow = await commentFlow(edited ? 120 : 30);
      if (edited) await prepareEdit(flow, "expired");
      if (ending === "interrupted automatic callback") {
        expect(await flow.check()).toMatchObject({ requested: 1 });
        expect(flow.posts).toEqual(flow.asked);
      }
      const messages = async () => (await flow.stored()).filter(row => row.eventKind !== "message_updated");
      flow.failCommentRead(503);
      await flow.arrivesTwice();
      await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({
        status: "failed", result: { retryable: true },
      }));
      for (let i = 1; i < 4; i++) await retryIngress(flow, i);
      expect(await messages()).toEqual([]);

      if (ending === "busy preflight") {
        // Hold the actual credential lease through replay. GitHub has recovered,
        // but this first attempt to admit the comment returns 503.
        flow.failCommentRead();
        const [endpoint] = await h.readChatEndpointsById(flow.endpoint.id);
        await chatCredentialMutationLease(db)(endpoint!, async () => retryIngress(flow, 4));
        expect((await flow.ingress())?.result?.httpStatus).toBe(503);
      } else {
        if (ending.startsWith("interrupted")) flow.failCommentRead("interrupted");
        await retryIngress(flow, 4);
      }
      expect(await messages()).toEqual([]);
      const fifth = (await flow.ingress())!;
      expect(fifth.result).toMatchObject({ attempts: 5, retryable: true, retryAt: expect.any(String) });
      expect(fifth.payload.body).toBeTypeOf("string");
      flow.failCommentRead();
      await retryIngress(flow, 5);
      expect(await flow.ingress()).toMatchObject({ status: "processed", result: { attempts: 6 }, payload: { redacted: true } });
      const comments = await flow.processMessages();
      expect(comments).toEqual([edited ? expect.stringContaining("edited on GitHub") : flow.body]);
      expect(await h.readHeartbeatRunsByCompanyId(flow.companyId)).toHaveLength(1);
    },
  );

  it("does not give a complete but malformed body unlimited transport retries", async () => {
    const flow = await commentFlow();
    flow.failCommentRead("malformed");
    await flow.arrivesTwice();
    await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({ status: "failed" }));
    for (let i = 1; i < 5; i++) await retryIngress(flow, i);
    expect(await flow.ingress()).toMatchObject({
      status: "failed", result: { attempts: 5, retryable: false }, payload: { redacted: true },
    });
    expect(await flow.stored()).toEqual([]);
  });

  it("does not look up an on-time comment", async () => {
    const flow = await commentFlow(0);
    const now = at(0, "Z");
    Object.assign(flow.payload.comment, { created_at: now, updated_at: now });
    await flow.arrivesTwice();
    await vi.waitFor(async () => expect(await flow.ingress()).toMatchObject({ status: "processed" }));
    expect(flow.requests.filter(r => r.endsWith("/comments/9191"))).toEqual([]);
    expect(await flow.processMessages()).toEqual([flow.body]);
  });

  it.each([0, "private-value"])("still refuses a list whose comment has the installation id %j, and says where, not what", async (installationId) => {
    const context = await commentFlow();
    const warn = vi.spyOn(logger, "warn");
    try {
      context.setDeliveries([
        { ...context.original, id: 91002, guid: randomUUID(), delivered_at: new Date(Date.now() - 20_000).toISOString(), installation_id: installationId },
        context.original,
      ]);

      expect(await context.check()).toMatchObject({ outcome: "scan_failed", requested: 0 });
      expect(listReads(context)).toBe(1);
      expect(context.posts).toEqual([]);
      expect(await receipts(context)).toEqual([]);
      expect(warn.mock.calls.filter(([, message]) => message === "GitHub webhook recovery deferred")).toEqual([[{
        endpointId: context.endpoint.id,
        error: "GitHub webhook recovery could not be confirmed (github_webhook_recovery_invalid_response; call deliveries; field installation_id).",
      }, "GitHub webhook recovery deferred"]]);
    } finally {
      warn.mockRestore();
      await context.service.shutdown();
    }
  });
});
