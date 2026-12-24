import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  beforeAll,
  afterAll,
  afterEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { eq } from "drizzle-orm";
import {
  createDb,
  companies,
  agents,
  authUsers,
  companyMemberships,
  principalPermissionGrants,
  chatEndpoints,
  agentWakeupRequests,
  type Db,
} from "@paperclipai/db";
import { TypedEventStream } from "@photon-ai/advanced-imessage";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { photonFixture, stream } from "../../__tests__/photon/fixture.js";
import { chatChannelService, type ChatChannelService } from "../chat-channels.js";
import { ChatSdkRuntime } from "../chat-sdk-runtime.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { PhotonChatAdapter } from "../photon/adapter.js";
import { PhotonCloudClient, PhotonError } from "../photon/cloud.js";

// Lever: 160 ms holds the real initialize check step in flight so a fatal
// cancellation lands while the replacement is still checking. 0 removes the
// delay without changing any query, result, or assertion.
const HOLD_MS = Number(process.env.PHOTON_REPLACEMENT_CHECK_HOLD_MS ?? "160");

type Gate = { promise: Promise<void>; release: () => void };
function gate(): Gate {
  let release!: () => void;
  const promise = new Promise<void>((resolve) => { release = resolve; });
  return { promise, release };
}

let initializeHold: { entered: Gate; hold: Promise<void> } | null = null;

describe("Photon receiver replacement visibility", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  let secrets: string;
  const oldKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const services: ChatChannelService[] = [];
  const coordinators: ReturnType<typeof createDeliveryWorkCoordinator>[] = [];
  const companyIds: string[] = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-photon-visibility-");
    db = createDb(database.connectionString);
    secrets = await mkdtemp(path.join(tmpdir(), "photon-visibility-secrets-"));
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secrets, "master.key");
  }, 60_000);
  afterEach(async () => {
    initializeHold = null;
    try {
      await Promise.allSettled(coordinators.splice(0).map((coordinator) => coordinator.stop()));
      await Promise.allSettled(services.splice(0).map((service) => service.shutdown().catch(() => undefined)));
      for (const id of companyIds.splice(0))
        await db.update(chatEndpoints).set({ status: "archived" }).where(eq(chatEndpoints.companyId, id));
    } finally {
      vi.restoreAllMocks();
    }
  });
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (secrets) await rm(secrets, { recursive: true, force: true });
    if (oldKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = oldKey;
  });
  async function setup() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
    companyIds.push(companyId);
    await db.insert(companies).values({
      id: companyId,
      name: "Photon test",
      issuePrefix: `P${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Photon Agent", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    });
    await db.insert(authUsers).values({
      id: userId, name: "Operator", email: `${userId}@example.com`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "operator",
    });
    await db.insert(principalPermissionGrants).values({
      companyId, principalType: "user", principalId: userId, permissionKey: "tools:manage_connections", grantedByUserId: userId,
    });
    const f = photonFixture();
    const allocation = await f.cloud.allocation("project", "secret");
    vi.spyOn(PhotonCloudClient.prototype, "allocation").mockResolvedValue(allocation);
    function idleStream<T>() {
      let close!: () => void;
      const done = new Promise<void>((resolve) => { close = resolve; });
      return new TypedEventStream<T>(
        (async function* () { await done; })(),
        async () => close(),
      );
    }
    for (const resource of [f.client.messages, f.client.chats, f.client.groups, f.client.polls])
      resource.subscribeEvents.mockImplementation(() => idleStream());
    vi.spyOn(PhotonChatAdapter.prototype, "initialize").mockImplementation(
      async function (this: PhotonChatAdapter) {
        await this.client.close();
        Object.defineProperty(this, "client", { value: f.client });
        await this.authentication.token();
        const hold = initializeHold;
        if (hold) {
          hold.entered.release();
          await hold.hold;
        }
      },
    );
    vi.spyOn(PhotonChatAdapter.prototype, "recoveryStream").mockImplementation(
      () => stream([{ type: "catchup.complete", headSequence: 0 }]),
    );
    const chats = new Map([[f.chat.guid, f.chat]]);
    f.client.chats.get.mockImplementation(async (guid?: string) => {
      const chat = chats.get(guid ?? "");
      if (!chat) throw new Error("Missing chat");
      return chat;
    });
    const runtime = new ChatSdkRuntime();
    const replacement = vi.spyOn(runtime, "replaceEndpoint");
    const wakeup = vi.fn(async (assignedAgentId: string, opts: any) => {
      const request = opts.durableChatRequest;
      if (request)
        await db.transaction(async (tx) => {
          await request.authorize(tx);
          await tx.insert(agentWakeupRequests).values({
            id: request.id, companyId: request.companyId, agentId: assignedAgentId,
            source: opts.source, triggerDetail: opts.triggerDetail, reason: opts.reason, payload: opts.payload,
            requestedByActorType: opts.requestedByActorType, requestedByActorId: opts.requestedByActorId,
            idempotencyKey: request.idempotencyKey, requestedAt: request.requestedAt, status: "queued",
          }).onConflictDoNothing();
        });
      return { accepted: true };
    });
    const objects = new Map<string, Buffer>();
    const storage: any = {
      provider: "local_disk",
      putFile: async (input: any) => {
        const objectKey = `${input.namespace}/${randomUUID()}`;
        if (!Buffer.isBuffer(input.body)) throw new Error("Expected a buffered attachment body");
        objects.set(objectKey, input.body);
        return { provider: "local_disk", objectKey, contentType: input.contentType, byteSize: input.body.length,
          sha256: createHash("sha256").update(input.body).digest("hex"), originalFilename: input.originalFilename };
      },
      getObject: async (_company: string, key: string) => ({
        stream: Readable.from([objects.get(key)!]), contentLength: objects.get(key)!.length,
      }),
      headObject: async (_company: string, key: string) => ({ exists: objects.has(key) }),
      deleteObject: async (_company: string, key: string) => { objects.delete(key); },
    };
    const service = chatChannelService(db, {
      runtime,
      publicBaseUrl: "https://paperclip.example",
      heartbeat: { wakeup },
      storage,
      scheduleDeferredWork: () => {},
    } as any);
    services.push(service);
    const endpoint = await service.create(
      companyId, { provider: "imessage-photon", assignedAgentId: agentId }, userId,
    );
    await service.configure(endpoint.id, {
      action: "configure",
      photon: { projectId: "project", lineId: "line" },
      credentials: { projectSecret: "secret" },
    }, userId);
    const callbacks = () => replacement.mock.calls.at(-1)![0].callbacks as any;
    return { f, companyId, agentId, userId, endpoint, service, callbacks, chats, wakeup };
  }

  it("never exposes a replacement runtime to discovery before its checks pass", async () => {
    const t = await setup();
    const onError = vi.fn();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError } as any);
    coordinators.push(coordinator);
    await t.service.registerReceiverWork(coordinator, () => true).ready;
    const first = t.service.runtime.get(t.endpoint.id);
    expect(first).not.toBeNull();
    const entered = gate(), hold = gate();
    const releaseHold: () => void = hold.release;
    if (HOLD_MS > 0) initializeHold = { entered, hold: hold.promise };
    try {
      await t.callbacks().onPhotonFailure!(new Error("transport interrupted"));
      if (HOLD_MS > 0) {
        await Promise.race([
          entered.promise,
          new Promise<never>((_, reject) => setTimeout(() => reject(new Error("replacement initialize was not reached")), 5000)),
        ]);
        // A fatal cancellation fails the in-flight ownership/version check
        // while the replacement runtime is still inside its check step.
        await t.callbacks().onPhotonFailure!(new PhotonError("credentials", "Rejected credentials"));
        await vi.waitFor(() => expect(t.service.runtime.get(t.endpoint.id)).toBeNull(), { timeout: 5000 });
      } else {
        await vi.waitFor(() => {
          const current = t.service.runtime.get(t.endpoint.id);
          expect(current).not.toBeNull();
          expect(current).not.toBe(first);
        }, { timeout: 5000 });
        await t.service.reconcileProviderRuntimes();
        await vi.waitFor(() => expect(coordinator.nextWakeAt()).toBeNull(), { timeout: 5000 });
        await t.callbacks().onPhotonFailure!(new PhotonError("credentials", "Rejected credentials"));
      }
    } finally {
      initializeHold = null;
      releaseHold();
    }
    await vi.waitFor(() => expect(t.service.runtime.get(t.endpoint.id)).toBeNull(), { timeout: 5000 });
    await t.service.shutdown();
    // A failed discovery pass reports AggregateError("Chat receiver discovery
    // could not settle") through this coordinator error sink.
    expect(onError).not.toHaveBeenCalled();
    await coordinator.stop();
  }, 30_000);
});
