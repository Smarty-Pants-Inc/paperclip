// test-budget:allow-standalone-db: fork-only (#2174); applies the shipped image's process env, which upstream suites must not see
// Fork: every process the fork ships runs with the merged membership read cache off
// (PAPERCLIP_MEMBERSHIP_READ_CACHE_TTL_MS=0, set in the production image). That cache is
// cleared only by writes its own process makes, so a revocation written anywhere else (another
// server process, another pool, raw SQL) must be denied on the very next read. These tests
// run with the TTL the shipped image sets and fall back to upstream's default when it sets none.
import { once } from "node:events";
import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import express from "express";
import request from "supertest";
import { sql } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, onTestFinished } from "vitest";
import {
  agentApiKeys, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
} from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { actorMiddleware } from "../middleware/auth.js";
import { hasCompanyAccess } from "../routes/authz.js";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { publishLiveEvent } from "../services/live-events.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "../services/task-admission.js";
import {
  readCachedActiveMembership,
  readCachedActiveUserCompanyMemberships,
  readCachedCloudTenantMembershipsWithStaleAdmin,
  readCachedInstanceAdmin,
  readCachedMembership,
  readCachedPermissionGrant,
  readCachedPrincipalGrants,
  readCachedResponsibleUserMemberships,
} from "../services/membership-read-cache.js";

const TTL = "PAPERCLIP_MEMBERSHIP_READ_CACHE_TTL_MS";
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../..");

/** The TTL the production image (and the cloud image built on it) sets, or undefined for upstream's default. */
function shippedTtl(): string | undefined {
  const dockerfile = readFileSync(path.join(repoRoot, "Dockerfile"), "utf8");
  const production = dockerfile.split(/^FROM /m).find(stage => /^\S+ AS production\s*$/m.test(stage.split("\n")[0]));
  return production?.match(/\bPAPERCLIP_MEMBERSHIP_READ_CACHE_TTL_MS=(\S+?)\s*\\?$/m)?.[1];
}

let previousTtl: string | undefined;
beforeAll(() => {
  previousTtl = process.env[TTL];
  const ttl = shippedTtl();
  if (ttl === undefined) delete process.env[TTL];
  else process.env[TTL] = ttl;
});
afterAll(() => {
  if (previousTtl === undefined) delete process.env[TTL];
  else process.env[TTL] = previousTtl;
});

describe("membership read cache as the fork ships it", () => {
  it("the production image turns the cache off", () => {
    expect(shippedTtl()).toBe("0");
  });

  it("keeps nothing in any of the eight buckets", async () => {
    const db = {};
    const p = { companyId: "co-1", principalType: "user" as const, principalId: "user-1" };
    const reads: Array<[string, (load: () => Promise<number>) => Promise<number>]> = [
      ["active membership", load => readCachedActiveMembership(db, p, load)],
      ["membership", load => readCachedMembership(db, p, load)],
      ["active user companies", load => readCachedActiveUserCompanyMemberships(db, "user-1", load)],
      ["cloud tenant memberships", load => readCachedCloudTenantMembershipsWithStaleAdmin(db, "user-1", load)],
      ["responsible user memberships", load => readCachedResponsibleUserMemberships(db, { companyId: "co-1", userId: "user-1" }, load)],
      ["permission grant", load => readCachedPermissionGrant(db, { ...p, permissionKey: "tasks:assign" }, load)],
      ["principal grants", load => readCachedPrincipalGrants(db, p, load)],
      ["instance admin", async load => {
        let loaded = 0;
        await readCachedInstanceAdmin(db, "user-1", async () => { loaded = await load(); return loaded > 1; });
        return loaded;
      }],
    ];
    for (const [name, read] of reads) {
      let loads = 0;
      await read(async () => ++loads);
      await read(async () => ++loads);
      expect([name, loads]).toEqual([name, 2]);
    }
  });
});

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a revocation written outside this process's hooks", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  /** Another server process: its own pool, so this process's write hooks never see its writes. */
  let other: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("membership-cache-shipped-ttl-");
    db = createDb(database.connectionString);
    other = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    await other?.$client.end({ timeout: 0 });
    await db?.$client.end({ timeout: 0 });
    await database?.cleanup();
  });

  const suspendElsewhere = (companyId: string, userId: string) => other.execute(sql`
    update company_memberships set status = 'suspended'
    where company_id = ${companyId} and principal_type = 'user' and principal_id = ${userId}`);

  async function companyWithMember(role: "viewer" | "operator" = "operator") {
    const companyId = randomUUID(), userId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Shipped TTL", issuePrefix: `S${companyId.slice(0, 6)}`.toUpperCase() });
    await db.insert(authUsers).values({ id: userId, name: "Member", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: role, status: "active" });
    return { companyId, userId };
  }

  it("HTTP auth middleware: a suspended member's next request no longer carries the company", async () => {
    const { companyId, userId } = await companyWithMember();
    const app = express();
    app.use(actorMiddleware(db, {
      deploymentMode: "authenticated",
      resolveSession: async (req) => {
        const uid = req.header("x-test-user-id");
        return uid ? { session: { id: `sess-${uid}`, userId: uid }, user: { id: uid, name: uid, email: `${uid}@example.test` } } as never : null;
      },
    }));
    app.get("/api/companies/:companyId/probe", (req, res) => {
      res.status(hasCompanyAccess(req, req.params.companyId) ? 200 : 403).json({ companyIds: req.actor.companyIds ?? [] });
    });
    const probe = () => request(app).get(`/api/companies/${companyId}/probe`).set("x-test-user-id", userId);

    const before = await probe();
    expect(before.status).toBe(200);
    expect(before.body.companyIds).toContain(companyId);

    await suspendElsewhere(companyId, userId);
    const after = await probe();
    expect(after.body.companyIds).not.toContain(companyId);
    expect(after.status).toBe(403);
  }, 60_000);

  it("live agent socket: after the key's responsible user is suspended, the next frame of a company run is not delivered", async () => {
    const { companyId, userId } = await companyWithMember();
    const [agent] = await db.insert(agents).values({ companyId, name: "Streamer", adapterType: "process" }).returning({ id: agents.id });
    // A company-bound run: its frames pass on the company decision alone, with no task SQL gate that reads
    // the responsible user's membership directly (heartbeat-run-privacy.ts).
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, scopeKind: "company", status: "running" })
      .returning({ id: heartbeatRuns.id });
    const token = `pcp_${randomUUID()}`;
    await db.insert(agentApiKeys).values({
      agentId: agent.id, companyId, name: "socket", keyHash: createHash("sha256").update(token).digest("hex"), responsibleUserId: userId,
    });

    const server = createServer();
    const wss = setupLiveEventsWebSocketServer(server, db, { deploymentMode: "authenticated", resolveSessionFromHeaders: async () => null });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const socket = new WebSocket(`ws://127.0.0.1:${(server.address() as AddressInfo).port}/api/companies/${companyId}/events/ws`,
      { headers: { authorization: `Bearer ${token}` } });
    const received: LiveEvent[] = [];
    socket.on("message", bytes => received.push(JSON.parse(bytes.toString())));
    await once(socket, "open");
    const subscribed = once(socket, "message");
    socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds: [run.id] }));
    await subscribed;
    onTestFinished(async () => {
      socket.terminate();
      await new Promise<void>(resolve => (wss as unknown as { close(cb: () => void): void }).close(resolve));
      await new Promise<void>(resolve => server.close(() => resolve()));
    });
    const publish = (seq: number) => publishLiveEvent({ companyId, type: "heartbeat.run.log", payload: {
      runId: run.id, agentId: agent.id, seq, stream: "stdout", chunk: `frame ${seq}\n` } });
    const drained = async () => {
      for (let i = 0; i < 2; i++) {
        if (idleWorkSnapshot().active) {
          await new Promise<void>(resolve => { const off = subscribeIdleWorkSettled(() => { off(); resolve(); }); });
        }
        const pong = once(socket, "pong"); socket.ping(); await pong;
      }
    };

    const first = publish(1);
    await drained();
    expect(received.map(event => event.id)).toContain(first.id);

    await suspendElsewhere(companyId, userId);
    const second = publish(2);
    await drained();
    expect(received.map(event => event.id)).not.toContain(second.id);
  }, 60_000);
});
