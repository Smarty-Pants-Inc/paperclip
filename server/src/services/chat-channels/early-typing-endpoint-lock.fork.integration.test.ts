// test-budget:allow-standalone-db: fork-only caught RED for the early Photon typing guard holding the endpoint row across wake receipt authorization.
import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  chatActions,
  chatDeliveries,
  chatEndpoints,
  companies,
  companyMemberships,
  createDb,
  principalPermissionGrants,
  type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { chatChannelService, type ChatChannelService } from "../chat-channels.js";
import { ChatSdkRuntime } from "../chat-sdk-runtime.js";
import { PhotonChatAdapter } from "../photon/adapter.js";
import { PhotonCloudClient } from "../photon/cloud.js";
import { photonEvent as livePhotonEvent, photonFixture, stream } from "../../__tests__/photon/fixture.js";
import { TypedEventStream, type LiveEvent } from "@photon-ai/advanced-imessage";

const photonEvent = (...args: Parameters<typeof livePhotonEvent>) =>
  livePhotonEvent(...args) as Extract<LiveEvent, { message: unknown }>;

describe("Photon early typing guard and wake receipt authorization", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const services: ChatChannelService[] = [];
  const companyIds: string[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-r4-c1-");
    db = createDb(database.connectionString);
  }, 90_000);

  afterEach(async () => {
    try {
      const results = await Promise.allSettled(services.splice(0).map((service) => service.shutdown()));
      for (const id of companyIds.splice(0))
        await db.update(chatEndpoints).set({ status: "archived" }).where(eq(chatEndpoints.companyId, id));
      const rejection = results.find((result): result is PromiseRejectedResult => result.status === "rejected");
      if (rejection) throw rejection.reason;
    } finally {
      vi.restoreAllMocks();
    }
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  // overlap: the typing guard's transaction stays open until the wake's
  // receipt authorization has finished (succeeded or failed). Without it, the
  // guard finishes before the authorization starts (the control).
  async function setup(overlap: boolean) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const userId = randomUUID();
    companyIds.push(companyId);
    await db.insert(companies).values({
      id: companyId,
      name: "R4 C1 Photon",
      issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Photon Agent",
      role: "engineer",
      status: "idle",
      adapterType: "paperclip_runner",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(authUsers).values({
      id: userId,
      name: "Operator",
      email: `${userId}@example.com`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "operator",
    });
    await db.insert(principalPermissionGrants).values({
      companyId,
      principalType: "user",
      principalId: userId,
      permissionKey: "tools:manage_connections",
      grantedByUserId: userId,
    });
    const f = photonFixture();
    const allocation = await f.cloud.allocation("project", "secret");
    vi.spyOn(PhotonCloudClient.prototype, "allocation").mockResolvedValue(allocation);
    const idleStream = () => {
      let close!: () => void;
      const done = new Promise<void>((resolve) => { close = resolve; });
      return new TypedEventStream(
        (async function* () { await done; })(),
        async () => close(),
      );
    };
    for (const resource of [f.client.messages, f.client.chats, f.client.groups, f.client.polls])
      resource.subscribeEvents.mockImplementation(() => idleStream());
    vi.spyOn(PhotonChatAdapter.prototype, "initialize").mockImplementation(
      async function (this: PhotonChatAdapter) {
        await this.client.close();
        Object.defineProperty(this, "client", { value: f.client });
        await this.authentication.token();
      },
    );
    vi.spyOn(PhotonChatAdapter.prototype, "recoveryStream").mockImplementation(
      () => stream([{ type: "catchup.complete", headSequence: 0 }]) as never,
    );
    const chats = new Map([[f.chat.guid, f.chat]]);
    f.client.chats.get.mockImplementation(async (guid?: string) => {
      const chat = chats.get(guid ?? "");
      if (!chat) throw new Error("Missing chat");
      return chat;
    });
    const inboundMessages = new Map<string, unknown>();
    f.client.messages.get.mockImplementation(
      async (id) => (inboundMessages.get(id) ?? [...f.receipts.values()].find((message) => message.guid === id)) as never,
    );
    let runtime = new ChatSdkRuntime();
    let replacement = vi.spyOn(runtime, "replaceEndpoint");
    const authorizationErrors: unknown[] = [];
    const firstGuard = (() => {
      let releaseStart!: () => void;
      const mayStart = new Promise<void>((resolve) => { releaseStart = resolve; });
      let releaseLocked!: () => void;
      const locked = new Promise<void>((resolve) => { releaseLocked = resolve; });
      let releaseDone!: () => void;
      const done = new Promise<void>((resolve) => { releaseDone = resolve; });
      let releaseAuthorized!: () => void;
      const authorized = new Promise<void>((resolve) => { releaseAuthorized = resolve; });
      return { mayStart, releaseStart, locked, releaseLocked, done, releaseDone, authorized, releaseAuthorized };
    })();
    const wakeup = vi.fn(async (assignedAgentId: string, opts: { durableChatRequest?: { id: string; companyId: string; idempotencyKey: string; requestedAt: Date; authorize: (tx: Db) => Promise<void> }; source?: string; triggerDetail?: string; reason?: string; payload?: Record<string, unknown>; requestedByActorType?: string; requestedByActorId?: string; contextSnapshot?: Record<string, unknown> }) => {
      const request = opts.durableChatRequest;
      if (!request) throw new Error("missing durable request");
      try {
        await db.transaction(async (tx) => {
          // The real heartbeat transaction does work before authorizing the
          // durable receipt. Start the lagging typing guard inside that window
          // so the overlap is deterministic rather than a timing accident.
          firstGuard.releaseStart();
          if (overlap) await firstGuard.locked;
          else await firstGuard.done;
          try {
            await request.authorize(tx as unknown as Db);
          } finally {
            // Success or 55P03 alike: only now may the typing guard commit.
            firstGuard.releaseAuthorized();
          }
          await tx.insert(agentWakeupRequests).values({
            id: request.id,
            companyId: request.companyId,
            agentId: assignedAgentId,
            source: opts.source!,
            triggerDetail: opts.triggerDetail,
            reason: opts.reason,
            payload: opts.payload,
            requestedByActorType: opts.requestedByActorType,
            requestedByActorId: opts.requestedByActorId,
            idempotencyKey: request.idempotencyKey,
            requestedAt: request.requestedAt,
            status: "queued",
          }).onConflictDoNothing();
        });
      } catch (error) {
        authorizationErrors.push(error);
        throw error;
      }
      return { accepted: true };
    });
    const makeService = () => {
      const service = chatChannelService(db, {
        runtime,
        publicBaseUrl: "https://paperclip.example",
        heartbeat: { wakeup: wakeup as never },
        scheduleDeferredWork: () => {},
      });
      services.push(service);
      return service;
    };
    let service = makeService();
    const endpoint = await service.create(
      companyId,
      { provider: "imessage-photon", assignedAgentId: agentId },
      userId,
    );
    await service.configure(
      endpoint.id,
      {
        action: "configure",
        photon: { projectId: "project", lineId: "line" },
        credentials: { projectSecret: "secret" },
      },
      userId,
    );
    const callbacks = () => replacement.mock.calls.at(-1)![0].callbacks;
    const guardContext = new AsyncLocalStorage<true>();
    let guardArmed = false;
    let gateUsed = false;
    let heldFirstGuardTx = false;
    const originalAssertOwned = callbacks().onPhotonAssertOwned!;
    callbacks().onPhotonAssertOwned = async (activeThreadId) => {
      const first = guardArmed && !gateUsed;
      if (first) {
        gateUsed = true;
        await firstGuard.mayStart;
      }
      try {
        await guardContext.run(true, () => originalAssertOwned(activeThreadId));
      } finally {
        if (first) firstGuard.releaseDone();
      }
    };
    const originalTransaction = db.transaction.bind(db);
    db.transaction = (async (work: (tx: never) => Promise<unknown>, ...args: never[]) =>
      originalTransaction(async (tx) => {
        const inGuard = guardContext.getStore() === true;
        const result = await work(tx as never);
        if (inGuard && guardArmed && !heldFirstGuardTx) {
          heldFirstGuardTx = true;
          if (overlap) {
            // Any lock the guard took is held until this callback returns.
            // Let the wake transaction authorize its receipt now, and keep the
            // typing guard's transaction open until that authorization has
            // finished, whatever it returned.
            firstGuard.releaseLocked();
            await firstGuard.authorized;
          }
        }
        return result;
      }, ...args)) as typeof db.transaction;
    const deliver = async (event: LiveEvent) => {
      if (event.type === "message.received") inboundMessages.set(event.message.guid, event.message);
      await callbacks().onPhotonEvent!(event);
      await service.processPendingDeliveries();
    };
    const link = async (address = "+15555550101", person = userId) => {
      const principal = (await service.listPrincipals(endpoint.id)).find((entry) => entry.externalLabel === address)!;
      expect(principal).toBeDefined();
      const intent = await service.createLinkIntent(endpoint.id, principal.principalId, 1800, null);
      await service.confirmIdentityLink(new URL(intent.confirmationUrl).searchParams.get("token")!, person, null);
    };
    return {
      f, companyId, agentId, userId, endpoint, service, callbacks, deliver, link, wakeup, authorizationErrors,
      armGuard: () => { guardArmed = true; },
      restartDbTransaction: () => { db.transaction = originalTransaction; },
      chats,
    };
  }

  it("admits the wake on its first pass when the Photon typing guard holds the endpoint row across receipt authorization", async () => {
    const mode = process.env.R4C1_TYPING_OVERLAP ?? "1";
    if (mode !== "0" && mode !== "1") throw new Error(`R4C1_TYPING_OVERLAP must be 0 (control) or 1 (overlap), got ${mode}`);
    const t = await setup(mode === "1");
    try {
      await t.deliver(photonEvent(1));
      expect(await t.service.listConversations(t.endpoint.id)).toHaveLength(0);
      await t.link();
      t.armGuard();
      await t.deliver(photonEvent(2));
      const actions = await db.select().from(chatActions).where(and(
        eq(chatActions.companyId, t.companyId),
        eq(chatActions.endpointId, t.endpoint.id),
        eq(chatActions.kind, "inbound_wakeup"),
      ));
      expect(actions).toHaveLength(1);
      const action = actions[0]!;
      const errorCode = (() => {
        let current: unknown = t.authorizationErrors[0];
        for (let depth = 0; depth < 4 && current && typeof current === "object"; depth += 1) {
          if ("code" in current && typeof current.code === "string") return current.code;
          current = "cause" in current ? current.cause : undefined;
        }
        return null;
      })();
      expect(
        action.result?.retryAt ?? null,
        `retryAt: the counted wake was parked instead of admitted on the first pass (status=${action.status}, receiptAuthorizationError=${errorCode ?? "none"})`,
      ).toBeNull();
      expect(errorCode, "55P03: receipt authorization hit the typing guard's endpoint row lock").toBeNull();
      expect(t.wakeup).toHaveBeenCalledTimes(1);
      expect(action.status, "the accepted inbound wake must be durable on the first pass").toBe("processed");
      const [delivery] = await db.select().from(chatDeliveries).where(eq(chatDeliveries.id, action.deliveryId!));
      expect(delivery?.state).toBe("processed");
    } finally {
      t.restartDbTransaction();
    }
  }, 120_000);
});
