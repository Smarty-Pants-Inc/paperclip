import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { createServer, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import { WebSocket } from "ws";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueAccessGrants, issues } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import type { Duplex } from "node:stream";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { logger } from "../middleware/logger.js";
import { idleWorkSnapshot, startTaskDrain, stopTaskDrain } from "../services/task-admission.js";
import { readIdleSleepSafety } from "../services/idle-sleep-safety.js";
import * as liveEventDelivery from "../realtime/live-event-delivery.js";
import * as liveRunEventRedaction from "../services/live-run-event-redaction.js";
import { publishLiveEvent } from "../services/live-events.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres.js";

vi.mock("../middleware/logger.js", () => ({
  logger: {
    warn: vi.fn(),
    error: vi.fn(),
  },
}));

class FakeUpgradeSocket extends EventEmitter {
  destroyed = false;
  writable = true;
  writableEnded = false;
  writableDestroyed = false;
  endedChunks: string[] = [];
  destroyCalls = 0;

  end(chunk?: string) {
    if (chunk) this.endedChunks.push(chunk);
    this.writableEnded = true;
    this.writable = false;
    setImmediate(() => {
      if (this.destroyed) return;
      this.emit("finish");
      if (!this.destroyed) {
        this.emit("close");
      }
    });
    return this;
  }

  destroy() {
    this.destroyCalls += 1;
    this.destroyed = true;
    this.writable = false;
    this.writableDestroyed = true;
    this.emit("close");
    return this;
  }

  emitSocketError(err: Error) {
    this.writable = false;
    this.writableDestroyed = true;
    this.emit("error", err);
  }
}

function createUpgradeRequest(overrides: Partial<IncomingMessage> = {}) {
  return {
    url: "/api/companies/company-1/events/ws",
    headers: {},
    ...overrides,
  } as IncomingMessage;
}

async function flushPromises() {
  await new Promise<void>((resolve) => setImmediate(resolve));
}

describe("setupLiveEventsWebSocketServer", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it.each([false, true])("counts accepted upgrade authentication after disconnect (failure=%s)", async (fail) => {
    const server = new EventEmitter();
    const socket = new FakeUpgradeSocket();
    let finishAuth!: () => void;
    const pending = new Promise<void>(resolve => { finishAuth = resolve; });
    setupLiveEventsWebSocketServer(server as never, {} as never, {
      deploymentMode: "authenticated",
      resolveCloudActor: async () => {
        await pending;
        if (fail) throw new Error("fixture authentication write failed");
        return { userId: "fixture-user", companyIds: ["company-1"] };
      },
    });
    server.emit("upgrade", createUpgradeRequest(), socket as unknown as Duplex, Buffer.alloc(0));
    const hold = startTaskDrain({ purpose: "idle", ttlMs: 60_000 });
    const emptyDb = { transaction: async (run: (tx: unknown) => Promise<unknown>) =>
      run({ select: () => ({ from: () => ({ where: async () => [] }) }), execute: async () => [{ blocked: false }] }) };
    const report = () => readIdleSleepSafety(emptyDb as never,
      () => ({ ...hold, draining: true, activeRuns: 0, pendingWakes: 0 }), Date.now, hold.ownerId, async () => "none");
    try {
      socket.destroy();
      await flushPromises();
      expect(idleWorkSnapshot().active).toBe(1);
      expect((await report()).backgroundWork).toBe("unknown");
      finishAuth();
      await flushPromises();
      expect(idleWorkSnapshot().active).toBe(0);
      expect((await report()).backgroundWork).toBe("none");
      expect(socket.endedChunks).toEqual([]);
    } finally {
      finishAuth();
      await flushPromises();
      stopTaskDrain();
      server.emit("close");
    }
  });

  it("withholds an already-authorized live frame when membership is revoked before send", async () => {
    const temporary = await startRecoveryPostgres("live-ws-inflight-revocation-");
    const db = createDb(temporary.connectionString);
    const previousPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    const companyId = randomUUID(), owner = randomUUID(), viewer = randomUUID(), issueId = randomUUID();
    const server = createServer();
    let wss: ReturnType<typeof setupLiveEventsWebSocketServer> | undefined;
    let socket: WebSocket | undefined;
    let release!: () => void, entered!: () => void, observed!: () => void, processed!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const allowed = new Promise<void>(resolve => { entered = resolve; });
    const auditObserved = new Promise<void>(resolve => { observed = resolve; });
    const auditProcessed = new Promise<void>(resolve => { processed = resolve; });
    const isRevocation = (event: LiveEvent) => event.companyId === companyId && event.type === "activity.logged"
      && event.payload.action === "company_member.archived" && event.payload.entityId === viewer;
    let auditDecision: LiveEvent | null | undefined;
    let paused = false;
    const createRedactor = liveRunEventRedaction.createLiveRunEventRedactor;
    const redact = vi.spyOn(liveRunEventRedaction, "createLiveRunEventRedactor").mockImplementation(database => {
      const realRedactor = createRedactor(database);
      return async (event, reads) => {
        // This hook is reached only AFTER the real visibleEvent returned an allow,
        // at the same pre-redaction boundary as the in-flight revocation probe.
        if (!paused && event.companyId === companyId && event.payload.seq === 2) {
          paused = true;
          entered();
          await gate;
        }
        return realRedactor(event, reads);
      };
    });
    const createDelivery = liveEventDelivery.createLiveEventDelivery;
    const delivery = vi.spyOn(liveEventDelivery, "createLiveEventDelivery").mockImplementation(input => {
      const realDelivery = createDelivery({ ...input, authorize: async (event, reads) => {
        const visible = await input.authorize(event, reads);
        if (isRevocation(event)) { auditDecision = visible; processed(); }
        return visible;
      } });
      return { ...realDelivery, enqueue(event) {
        realDelivery.enqueue(event);
        // Observe the real audit's queue position, not an access signal.
        // The actual membership writer's commit hint must fence the paused frame.
        if (isRevocation(event)) observed();
      } };
    });
    try {
      await db.insert(companies).values({ id: companyId, name: "In-flight revocation", issuePrefix: `IR${companyId.slice(0, 6)}` });
      await db.insert(authUsers).values([owner, viewer].map(id => ({ id, name: "Fixture reader", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() })));
      const memberships = await db.insert(companyMemberships).values([owner, viewer].map(principalId => ({ companyId, principalType: "user", principalId, membershipRole: "operator", status: "active" }))).returning();
      const [agent] = await db.insert(agents).values({ companyId, name: "Fixture worker", adapterType: "process" }).returning();
      await db.insert(issues).values({ id: issueId, companyId, title: "Private task", visibility: "private", privacyRootIssueId: issueId, responsibleUserId: owner });
      await db.insert(issueAccessGrants).values({ issueId, subjectType: "user", subjectId: viewer, source: "explicit" });
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, scopeKind: "issue", issueId, status: "running" }).returning();
      wss = setupLiveEventsWebSocketServer(server, db, { deploymentMode: "authenticated",
        resolveCloudActor: async () => ({ userId: viewer, companyIds: [companyId] }) });
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      socket = new WebSocket(`ws://127.0.0.1:${(server.address() as AddressInfo).port}/api/companies/${companyId}/events/ws`);
      const messages: LiveEvent[] = [];
      socket.on("message", bytes => messages.push(JSON.parse(bytes.toString())));
      await once(socket, "open");
      const subscribed = once(socket, "message");
      socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds: [run.id] }));
      expect(JSON.parse((await subscribed)[0].toString())).toMatchObject({ type: "live.subscribed", revision: 1 });
      const publishFrame = (seq: number) => publishLiveEvent({ companyId, type: "heartbeat.run.event", payload: {
        runId: run.id, agentId: agent.id, seq,
        payload: { prpEvent: { eventType: "item.delta", payload: { kind: "agentMessage", text: `frame-${seq}` } } },
      } });
      // Positive control: the same reader/run really can deliver a frame.
      const warm = once(socket, "message");
      publishFrame(1);
      expect(JSON.parse((await warm)[0].toString())).toMatchObject({ type: "heartbeat.run.event", payload: { runId: run.id, seq: 1 } });
      publishFrame(2);
      await allowed;
      expect(messages.filter(event => event.type === "heartbeat.run.event")).toHaveLength(1);
      // Direct SQL has only the 1 s age bound. Exercise the real commit-bound
      // writer, before publishing its separate audit, for immediate revocation.
      const { accessService } = await import("../services/access.js");
      await accessService(db).archiveMember(companyId, memberships.find(member => member.principalId === viewer)!.id);
      publishLiveEvent({ companyId, type: "activity.logged", payload: {
        action: "company_member.archived", entityType: "company_membership", entityId: viewer, actorType: "system", details: {},
      } });
      await auditObserved;
      release();
      await auditProcessed;
      expect(auditDecision).toBeNull();
      // The audit is behind the paused frame in the real ordered drain. A ping
      // queued now is a wire barrier: any earlier leaked frame arrives before it.
      const wireBarrier = once(socket, "ping");
      for (const client of wss.clients) client.ping();
      await wireBarrier;
      expect(socket.readyState).toBe(WebSocket.OPEN);
      expect(messages.filter(event => event.type === "heartbeat.run.event" && event.payload.seq === 2)).toEqual([]);
    } finally {
      release();
      socket?.terminate();
      if (wss) {
        for (const client of wss.clients) client.terminate();
        const closed = new Promise<void>(resolve => wss!.on("close", resolve));
        wss.close();
        await closed;
      }
      if (server.listening) await new Promise<void>(resolve => server.close(() => resolve()));
      delivery.mockRestore();
      redact.mockRestore();
      if (previousPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
      else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacy;
      await db.$client.end();
      await temporary.cleanup();
    }
  }, 120_000);

  it("does not write a rejection response after the raw upgrade socket is already closed", async () => {
    const server = new EventEmitter();
    setupLiveEventsWebSocketServer(server as never, {} as never, { deploymentMode: "authenticated" });
    const socket = new FakeUpgradeSocket();

    server.emit("upgrade", createUpgradeRequest(), socket as unknown as Duplex, Buffer.alloc(0));
    socket.destroy();
    await flushPromises();

    expect(socket.endedChunks).toEqual([]);
    expect(socket.destroyCalls).toBe(1);
  });

  it("handles raw upgrade socket errors during async authorization", async () => {
    const server = new EventEmitter();
    let resolveSession: (value: null) => void = () => undefined;
    setupLiveEventsWebSocketServer(server as never, {} as never, {
      deploymentMode: "authenticated",
      resolveSessionFromHeaders: () =>
        new Promise((resolve) => {
          resolveSession = resolve;
        }),
    });
    const socket = new FakeUpgradeSocket();

    server.emit("upgrade", createUpgradeRequest(), socket as unknown as Duplex, Buffer.alloc(0));
    expect(() => socket.emitSocketError(new Error("write EPIPE"))).not.toThrow();
    resolveSession(null);
    await flushPromises();

    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ err: expect.any(Error), path: "/api/companies/company-1/events/ws" }),
      "live websocket upgrade socket error",
    );
    expect(socket.endedChunks).toEqual([]);
    expect(socket.destroyed).toBe(true);
  });

  it("destroys and cleans up listeners after flushing a rejection response", async () => {
    const server = new EventEmitter();
    setupLiveEventsWebSocketServer(server as never, {} as never, { deploymentMode: "authenticated" });
    const socket = new FakeUpgradeSocket();

    server.emit("upgrade", createUpgradeRequest(), socket as unknown as Duplex, Buffer.alloc(0));
    await flushPromises();
    await flushPromises();

    expect(socket.endedChunks[0]).toContain("403 Forbidden");
    expect(socket.destroyed).toBe(true);
    expect(socket.listenerCount("error")).toBe(0);
    expect(socket.listenerCount("close")).toBe(0);
    expect(socket.listenerCount("finish")).toBe(0);
  });

  it("authorizes a cloud-proxied browser for a company in its membership scope", async () => {
    const server = new EventEmitter();
    const resolveSessionFromHeaders = vi.fn(async () => null);
    const socket = new FakeUpgradeSocket();
    setupLiveEventsWebSocketServer(server as never, {} as never, {
      deploymentMode: "authenticated",
      resolveSessionFromHeaders,
      resolveCloudActor: async () => {
        // Stop before the ws handshake writes to the fake socket; the
        // assertion is that authorization passed without any rejection.
        socket.writable = false;
        return { userId: "cloud-user-1", companyIds: ["company-1", "company-2"] };
      },
    });

    server.emit("upgrade", createUpgradeRequest(), socket as unknown as Duplex, Buffer.alloc(0));
    await flushPromises();
    await flushPromises();

    expect(socket.endedChunks).toEqual([]);
    expect(resolveSessionFromHeaders).not.toHaveBeenCalled();
  });

  it("rejects a cloud actor for a company outside its membership scope", async () => {
    const server = new EventEmitter();
    const resolveSessionFromHeaders = vi.fn(async () => null);
    setupLiveEventsWebSocketServer(server as never, {} as never, {
      deploymentMode: "authenticated",
      resolveSessionFromHeaders,
      resolveCloudActor: async () => ({ userId: "cloud-user-1", companyIds: ["company-other"] }),
    });
    const socket = new FakeUpgradeSocket();

    server.emit("upgrade", createUpgradeRequest(), socket as unknown as Duplex, Buffer.alloc(0));
    await flushPromises();
    await flushPromises();

    expect(socket.endedChunks[0]).toContain("403 Forbidden");
    // A resolved cloud actor is authoritative; the session path must not run.
    expect(resolveSessionFromHeaders).not.toHaveBeenCalled();
  });

  it("falls through to session auth when no cloud actor resolves", async () => {
    const server = new EventEmitter();
    const resolveSessionFromHeaders = vi.fn(async () => null);
    setupLiveEventsWebSocketServer(server as never, {} as never, {
      deploymentMode: "authenticated",
      resolveSessionFromHeaders,
      resolveCloudActor: async () => null,
    });
    const socket = new FakeUpgradeSocket();

    server.emit("upgrade", createUpgradeRequest(), socket as unknown as Duplex, Buffer.alloc(0));
    await flushPromises();
    await flushPromises();

    expect(resolveSessionFromHeaders).toHaveBeenCalledTimes(1);
    expect(socket.endedChunks[0]).toContain("403 Forbidden");
  });
});
