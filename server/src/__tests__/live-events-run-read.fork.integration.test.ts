// Fork-only guards (Smarty-Pants-Inc/paperclip). Re-homed from the fork's
// live-events-run-read.test.ts when the upstream merge took upstream's file
// byte for byte. Keep upstream's test file untouched.
//
// Guards: 625a174c "perf(realtime): authorize a signed-in live socket's frame
// with the single-query task check", with its test follow-ups 1ebbb1c5,
// 01023f4e and 2ed518f8 (older-scope isolation: a live session frame is
// authorized with fresh reads, not an older open authorization scope).
// Frame (recovery Postgres, privacy and secrets env) is upstream's file's.
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, onTestFinished } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issues, projects, type Db,
} from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { publishLiveEvent } from "../services/live-events.js";
import { authorizationService } from "../services/authorization.js";
import { withFreshAuthorizationReads } from "../services/authorization-read-scope.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "../services/task-admission.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres.js";

type RunReadClient = { socket: WebSocket; events: LiveEvent[] };

async function publishThroughSockets(clients: RunReadClient[], publish: () => LiveEvent[]) {
  const events = publish();
  if (idleWorkSnapshot().active) {
    await new Promise<void>(resolve => {
      const unsubscribe = subscribeIdleWorkSettled(() => { unsubscribe(); resolve(); });
    });
  }
  await Promise.all(clients.map(async ({ socket }) => {
    const pong = once(socket, "pong");
    socket.ping();
    await pong;
  }));
  return events;
}

function receivedFrom(client: RunReadClient, published: LiveEvent[]) {
  const ids = new Set(published.map(event => event.id));
  return client.events.filter(event => ids.has(event.id));
}

async function setRunInterests(client: RunReadClient, runIds: string[], revision = 1) {
  const message = once(client.socket, "message");
  client.socket.send(JSON.stringify({ type: "live.interests", version: 1, revision, runIds }));
  const [bytes] = await message;
  expect(JSON.parse(bytes.toString())).toMatchObject({ type: "live.subscribed", revision });
}

const runFrames = [
  "heartbeat.run.status", "heartbeat.run.event", "heartbeat.run.status", "heartbeat.run.log",
  "heartbeat.run.status", "heartbeat.run.tool_progress", "heartbeat.run.progress", "heartbeat.run.queued",
  "heartbeat.run.startup_stage",
] as const;

function expectedRunFrames(published: LiveEvent[], interested: boolean) {
  return published.map(event => {
    if (!interested && (event.type === "heartbeat.run.event" || event.type === "heartbeat.run.log" || event.type === "heartbeat.run.tool_progress")) {
      return { ...event, type: "heartbeat.run.activity", payload: {
        runId: event.payload.runId, agentId: event.payload.agentId, lastOutputAt: event.createdAt,
      } };
    }
    return event.type === "heartbeat.run.event" || event.type === "heartbeat.run.log" || event.type === "heartbeat.run.tool_progress"
      ? event : { ...event, toastEligible: false };
  });
}

describe("live-event run read boundaries (fork guards)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: Db;
  const previousPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  const previousMasterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("live-event-run-reads-");
    db = createDb(temporary.connectionString);
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("base64");
  }, 120_000);

  afterAll(async () => {
    if (previousPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacy;
    if (previousMasterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY = previousMasterKey;
    await temporary?.cleanup();
  });

  async function sessionRunFixture() {
    const companyId = randomUUID(), viewer = randomUUID(), control = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Session live reads", issuePrefix: `SL${companyId.slice(0, 6)}` });
    await db.insert(authUsers).values([viewer, control].map(id => ({
      id, name: "Fixture viewer", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companyMemberships).values([viewer, control].map(principalId => ({
      companyId, principalType: "user", principalId, membershipRole: "viewer", status: "active",
    })));
    const [project] = await db.insert(projects).values({ companyId, name: "Live project" }).returning({ id: projects.id });
    const [agent] = await db.insert(agents).values({ companyId, name: "Fixture agent", adapterType: "process" }).returning({ id: agents.id });
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId, companyId, title: "Live task", projectId: project.id, responsibleUserId: control,
    });
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId: agent.id, issueId, scopeKind: "issue", status: "running",
    }).returning({ id: heartbeatRuns.id });
    const target = { runId: run.id, issueId };

    const server = createServer();
    const wss = setupLiveEventsWebSocketServer(server, db, {
      deploymentMode: "authenticated",
      resolveSessionFromHeaders: async headers => {
        const userId = headers.get("x-fixture-session");
        return userId === viewer || userId === control ? { user: { id: userId }, session: { id: randomUUID(), userId } } : null;
      },
    });
    onTestFinished(async () => {
      await Promise.all([...wss.clients].map(client => {
        const closed = new Promise<void>(resolve => client.on("close", resolve));
        client.terminate();
        return closed;
      }));
      await new Promise<void>((resolve, reject) => (wss as typeof wss & { close(callback: (error?: Error) => void): void })
        .close(error => error ? reject(error) : resolve()));
      await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const host = `127.0.0.1:${(server.address() as AddressInfo).port}`;
    async function connect(headers: Record<string, string> = { "x-fixture-session": viewer }): Promise<RunReadClient> {
      const socket = new WebSocket(`ws://${host}/api/companies/${companyId}/events/ws`,
        { headers: { origin: `http://${host}`, ...headers } });
      const events: LiveEvent[] = [];
      socket.on("message", bytes => events.push(JSON.parse(bytes.toString())));
      await once(socket, "open");
      return { socket, events };
    }
    async function connectViewers() {
      const [interested, uninterested, legacy, unaffected] = await Promise.all([
        connect(), connect(), connect(), connect({ "x-fixture-session": control }),
      ]);
      await Promise.all([setRunInterests(interested, [target.runId]), setRunInterests(uninterested, [])]);
      return [interested, uninterested, legacy, unaffected];
    }
    const setMembership = (status: "suspended" | "archived") => db.update(companyMemberships).set({ status })
      .where(eq(companyMemberships.principalId, viewer));
    const publish = (type: LiveEvent["type"]) => publishLiveEvent({
      companyId, type, payload: {
        runId: target.runId, agentId: agent.id,
        ...(type === "heartbeat.run.status" ? { status: "running" } : {}),
        ...(type === "heartbeat.run.log" ? { chunk: "fixture transcript" } : {}),
      },
    });
    const publishRun = () => runFrames.map(type => publish(type));
    return { companyId, viewer, connectViewers, setMembership, publishRun };
  }

  function expectRunProjections([interested, uninterested, legacy, control]: RunReadClient[],
    published: LiveEvent[], viewerAllowed: boolean, controlAllowed = true) {
    for (const [name, client] of Object.entries({ interested, uninterested, legacy })) {
      expect.soft(receivedFrom(client, published), name).toEqual(viewerAllowed ? expectedRunFrames(published, name !== "uninterested") : []);
    }
    expect.soft(receivedFrom(control, published), "unaffected viewer").toEqual(controlAllowed ? expectedRunFrames(published, true) : []);
  }

  it("ignores an older open authorization scope when checking a live session event", async () => {
    const f = await sessionRunFixture();
    const sockets = await f.connectViewers();
    const access = authorizationService(db);
    const canReadCompany = async () => (await access.decide({
      actor: { type: "board", userId: f.viewer, source: "session" }, action: "company_scope:read",
      resource: { type: "company", companyId: f.companyId },
    })).allowed;
    expectRunProjections(sockets, await publishThroughSockets(sockets, f.publishRun), true);
    await withFreshAuthorizationReads(async () => {
      expect(await canReadCompany()).toBe(true);
      await f.setMembership("suspended");
      expect(await withFreshAuthorizationReads(canReadCompany)).toBe(false);
      expect(await canReadCompany()).toBe(true);
      expectRunProjections(sockets, await publishThroughSockets(sockets, f.publishRun), false);
    });
    expectRunProjections(sockets, await publishThroughSockets(sockets, f.publishRun), false);
  });
});
