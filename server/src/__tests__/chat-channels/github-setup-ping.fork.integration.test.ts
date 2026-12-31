import { createHmac, generateKeyPairSync, randomInt, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { setInterval } from "node:timers/promises";
import { chatEndpoints } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, onTestFinished } from "vitest";
import { chatWebhookBodyParser } from "../../middleware/chat-webhook-body.js";
import { chatWebhookRoutes } from "../../routes/chat-channels.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { incomingWakeWorkQuery } from "../../services/idle-incoming-wake.js";
import { createChatChannelHarness } from "./harness.js";
import { boardActor, describeEmbeddedPostgres, routesApp } from "./providers.js";

type Scenario = "late ping" | "failed list" | "refused redelivery" | "existing App";

describeEmbeddedPostgres("GitHub App setup ping", () => {
  const h = createChatChannelHarness();

  async function register(scenario: Scenario) {
    const { companyId, assignedAgentId } = await h.seedCompany();
    const id = randomInt(1, 1_000_000_000);
    const owner = { id: 123, login: "example", type: "User" };
    const app = {
      id, owner, slug: `review-${id}`, name: "Review",
      permissions: { issues: "write", metadata: "read", pull_requests: "write" },
      events: ["issue_comment", "pull_request_review_comment"],
    };
    const secret = randomUUID();
    const guid = randomUUID();
    const privateKey = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs1", format: "pem" });
    const delivery = {
      id: 42, guid, event: "ping", action: null, installation_id: null, repository_id: null,
      delivered_at: new Date().toISOString(), duration: 0.1, redelivery: false,
      status: "Invalid HTTP Response: 401", status_code: 401,
    };
    let visible = scenario !== "existing App";
    function listPing(status: 200 | 401) {
      visible = true;
      delivery.status_code = status;
      delivery.status = status === 200 ? "OK" : "Invalid HTTP Response: 401";
    }
    const calls: string[] = [];
    const attempts: number[] = [];
    let installed = false;
    let listedAt = 0;
    let accepted = false;
    let holdList: ((release: () => void) => void) | undefined;
    const holdNextList = () => new Promise<() => void>((resolve) => { holdList = resolve; });
    const github = createServer((req, res) => {
      const call = `${req.method} ${req.url}`;
      calls.push(call);
      function reply(status: number, body: unknown) {
        res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
      }
      switch (call) {
        case "POST /app-manifests/registration/conversions":
          return reply(201, {
            ...app, webhook_secret: secret, client_id: randomUUID(), client_secret: randomUUID(),
            pem: privateKey,
          });
        case "GET /app":
          return reply(200, app);
        case "GET /app/installations?per_page=100":
          return reply(200, installed ? [{ id: 7, account: owner, permissions: app.permissions, suspended_at: null }] : []);
        case "POST /app/installations/7/access_tokens":
          return reply(201, { token: randomUUID() });
        case "GET /installation/repositories?per_page=100&page=1":
          return reply(200, { repositories: [{ id: 17, owner, full_name: "example/project" }] });
        case "GET /app/hook/deliveries?per_page=100":
          if (holdList) {
            holdList(() => reply(200, [delivery]));
            holdList = undefined;
            return;
          }
          if (!listedAt) {
            listedAt = Date.now();
            if (scenario === "failed list") return reply(503, {});
          }
          return reply(200, !visible || (scenario === "late ping" && Date.now() - listedAt < 3_000) ? [] : [delivery]);
        case "POST /app/hook/deliveries/42/attempts":
          attempts.push(Date.now());
          if (scenario === "refused redelivery" && attempts.length === 1) return reply(422, {});
          accepted = true;
          return reply(202, {});
        default:
          return reply(404, {});
      }
    });
    github.listen(0, "127.0.0.1");
    await once(github, "listening");
    onTestFinished(() => github[Symbol.asyncDispose]());
    const address = github.address();
    if (!address || typeof address === "string") throw new Error("No provider port");
    const { port } = address;
    function openTab() {
      const service = chatChannelService(h.db, {
        heartbeat: heartbeatService(h.db),
        publicBaseUrl: "https://paperclip.example",
        fetch: (input, init) => {
          const url = new URL(input instanceof Request ? input.url : input);
          if (url.origin !== "https://api.github.com") throw new Error("Unexpected provider");
          return fetch(`http://127.0.0.1:${port}${url.pathname}${url.search}`, init);
        },
      });
      h.fixtureServices.add(service);
      return { service, api: request(routesApp(h.db, companyId, service)) };
    }
    const { service, api } = openTab();
    const endpoint = await service.create(companyId, { provider: "github", assignedAgentId }, "owner-user");
    const path = `/api/chat-endpoints/${endpoint.id}`;
    const save = () => api.post(`${path}/github/app`)
      .send({ appId: String(id), privateKey, webhookSecret: secret }).expect(200);
    let webhook = `/api/chat-webhooks/${endpoint.publicId}/github`;
    const ingress = express().use("/api/chat-webhooks", chatWebhookBodyParser).use(chatWebhookRoutes(service));
    const payload = JSON.stringify({ zen: "Keep it logically awesome." });
    function ping(signed: boolean) {
      const post = request(ingress).post(webhook).type("json").set("x-github-event", "ping").set("x-github-delivery", guid);
      if (signed) post.set("x-hub-signature-256", "sha256=" + createHmac("sha256", secret).update(payload).digest("hex"));
      return post.send(payload);
    }
    if (scenario !== "existing App") {
      const { body: { registration } } = await api.post(`${path}/github/registration`)
        .send({ name: "Review", ownerType: "personal" }).expect(200);
      const state = new URL(registration.registrationUrl).searchParams.get("state")!;
      webhook = new URL(registration.manifest.hook_attributes.url).pathname;
      await ping(true).expect(401);
      const redirect = await service.githubWizard.directCallback(state, "registration", boardActor(companyId));
      expect(redirect).toContain(`/apps/${app.slug}/installations/new`);
      expect(listedAt).toBeGreaterThan(0);
      expect(accepted).toBe(false);
      await ping(false).expect(401);
    }
    installed = true;
    const advance = (tab = api, status = 200) => tab.post(`${path}/github/setup`).expect(status);
    const read = async () => (await api.get(path).expect(200)).body.setup.webhookVerifiedAt;
    expect(await read()).toBeFalsy();
    const remove = () => api.post(`${path}/setup`).send({ action: "remove" }).expect(200);
    const blocksIdle = async () => (await h.db.execute<{ blocked: boolean }>(sql`
      SELECT EXISTS (${incomingWakeWorkQuery("chat_endpoints")}
        AND endpoint.company_id = ${companyId}::uuid AND endpoint.id = ${endpoint.id}::uuid) AS blocked
    `))[0].blocked;
    return { endpoint, calls, attempts, ping, read, advance, openTab, remove, blocksIdle, holdNextList,
      save, listPing, accepted: () => accepted };
  }

  it.each(["late ping", "failed list", "refused redelivery"] as const)(
    "verifies only the signed replay after a %s, even with two tabs",
    async (scenario) => {
      const flow = await register(scenario);
      const second = flow.openTab();
      // Let the first tab import repositories before racing independent wizard instances.
      expect((await flow.advance()).body.state).toBe("verify");
      let polls = 0;
      for await (const _ of setInterval(5_000)) {
        const tabs = await Promise.all([flow.advance(), flow.advance(second.api)]);
        for (const tab of tabs) expect(tab.body.state).toBe("verify");
        if (flow.accepted() || ++polls === 4) break;
      }
      expect(await flow.read()).toBeFalsy(); // A 202 is not proof of delivery.
      if (flow.accepted()) await flow.ping(true).expect(200);
      expect(await flow.read()).toEqual(expect.any(String));
      expect(flow.attempts).toHaveLength(scenario === "refused redelivery" ? 2 : 1);
      if (flow.attempts.length === 2) expect(flow.attempts[1]! - flow.attempts[0]!).toBeGreaterThanOrEqual(9_500);
    },
    60_000,
  );

  it("replays the only 200 ping when connecting an existing App", async () => {
    const flow = await register("existing App");
    flow.listPing(200); // The previous endpoint accepted it; this one has not.
    await flow.save();
    expect(flow.attempts).toHaveLength(1);
    expect(await flow.read()).toBeFalsy();
    await flow.ping(false).expect(401);
    await flow.ping(true).expect(200);
    expect(await flow.read()).toEqual(expect.any(String));
  });

  it("reserves a 200 ping for an existing App save even during a poll cooldown", async () => {
    const flow = await register("existing App");
    await flow.save(); // Empty history at registration.
    flow.listPing(200);
    const lists = () => flow.calls.filter(call => call === "GET /app/hook/deliveries?per_page=100").length;
    expect(lists()).toBe(1);
    for await (const _ of setInterval(5_000)) {
      expect((await flow.advance()).body.state).toBe("verify");
      if (lists() > 1) break;
    }
    expect(flow.attempts).toHaveLength(0);
    await flow.save();
    expect(flow.attempts).toHaveLength(1);
    await flow.ping(true).expect(200);
    expect(await flow.read()).toEqual(expect.any(String));
  }, 60_000);

  it("lets an existing App save supersede an open list without two tabs replaying twice", async () => {
    const flow = await register("existing App");
    await flow.save();
    expect((await flow.advance()).body.state).toBe("verify");
    flow.listPing(401);
    const second = flow.openTab();
    const listing = flow.holdNextList();
    for await (const _ of setInterval(5_000)) {
      const poll = flow.advance().then(res => res.body.state as string);
      const first = await Promise.race([listing, poll]);
      if (typeof first === "string") {
        expect(first).toBe("verify");
        continue;
      }
      let sentBeforeRelease;
      try {
        expect((await flow.advance(second.api)).body.state).toBe("verify");
        await flow.save();
        sentBeforeRelease = flow.attempts.length;
      } finally {
        first();
      }
      expect(await poll).toBe("verify");
      expect(sentBeforeRelease).toBe(1);
      await flow.save(); // A sent request, unlike a list, still owns the cooldown.
      expect(flow.attempts).toHaveLength(1);
      break;
    }
  }, 60_000);

  it("keeps the existing App replay when setup advances during the delivery list", async () => {
    const flow = await register("existing App");
    flow.listPing(401);
    const listing = flow.holdNextList();
    const save = flow.save().then(res => res.status);
    const release = await listing;
    try {
      await h.db.update(chatEndpoints).set({ status: "verifying" }).where(and(
        eq(chatEndpoints.companyId, flow.endpoint.companyId), eq(chatEndpoints.id, flow.endpoint.id),
      ));
    } finally {
      release();
    }
    expect(await save).toBe(200);
    expect(flow.attempts).toHaveLength(1);
  });

  it("does not contact GitHub for Cloud, active, paused, archived or verified setups", async () => {
    const flow = await register("late ping");
    expect((await flow.advance()).body.state).toBe("verify");
    const { id, companyId } = flow.endpoint;
    const scope = and(eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.id, id));
    const [saved] = await h.readChatEndpointsById(id);
    const setup = saved.setup;
    const update = (status: typeof saved.status, cloud = false) =>
      h.db.update(chatEndpoints).set({
        status,
        setup: cloud ? { ...setup, github: { ...setup.github!, cloudRegistrationId: randomUUID() } } : setup,
      }).where(scope);
    flow.calls.length = 0;
    await update("verifying", true);
    expect((await flow.advance()).body.state).toBe("verify");
    await update("active");
    await flow.advance();
    await update("paused");
    expect((await flow.advance()).body.state).toBe("recovery");
    await update("archived");
    await flow.advance(undefined, 404);
    await update("verifying");
    await flow.ping(true).expect(200);
    await h.db.update(chatEndpoints).set({ setup: sql`jsonb_set(${chatEndpoints.setup}, '{step}', '"test"')` })
      .where(scope);
    expect((await flow.advance()).body.state).toBe("identity");
    expect(flow.calls).toEqual([]);
  });

  it("allows idle after removing a verified App", async () => {
    const flow = await register("late ping");
    expect((await flow.advance()).body.state).toBe("verify");
    await flow.ping(true).expect(200);
    expect(await flow.read()).toEqual(expect.any(String));
    // Give the SDK the bot ID so initialization needs no external discovery.
    const previous = process.env.GITHUB_BOT_USER_ID;
    process.env.GITHUB_BOT_USER_ID = "12345";
    try {
      expect((await flow.advance()).body.state).toBe("identity");
    } finally {
      if (previous === undefined) delete process.env.GITHUB_BOT_USER_ID;
      else process.env.GITHUB_BOT_USER_ID = previous;
    }
    await flow.remove();
    expect(await flow.blocksIdle()).toBe(false);
  });

  it("allows idle after removing an unverified App while the delivery list is open", async () => {
    const flow = await register("late ping");
    expect((await flow.advance()).body.state).toBe("verify");
    const listing = flow.holdNextList();
    const { api } = flow.openTab();
    for await (const _ of setInterval(5_000)) {
      const advance = api.post(`/api/chat-endpoints/${flow.endpoint.id}/github/setup`).then(res => res.status);
      const first = await Promise.race([listing, advance]);
      if (typeof first === "number") {
        expect(first).toBe(200); // Still in the registration cooldown.
        continue;
      }
      let blocked;
      try {
        await flow.remove();
        blocked = await flow.blocksIdle();
      } finally {
        first();
      }
      expect(await advance).toBe(404);
      expect(flow.attempts).toEqual([]);
      expect(blocked).toBe(false);
      expect(await flow.blocksIdle()).toBe(false);
      break;
    }
  }, 60_000);
});
