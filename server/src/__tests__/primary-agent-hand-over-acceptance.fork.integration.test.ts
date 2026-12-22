// Fork: exercise hand-over acceptance through authenticated HTTP and observe the committed writes and wakes.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, heartbeatRuns,
  issues, principalPermissionGrants, userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("main agent hand-over acceptance", () => {
  const companyId = randomUUID();
  const sender = randomUUID(), owner = randomUUID(), other = randomUUID();
  const main = randomUUID(), otherMain = randomUUID();
  const handing = { id: randomUUID(), person: sender, run: randomUUID() };
  const accepting = { id: randomUUID(), person: owner, run: randomUUID() };
  const waiting = { "primary-agent-handover": "waiting", topic: "orchard" };
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const previous = {
    PAPERCLIP_AGENT_JWT_SECRET: process.env.PAPERCLIP_AGENT_JWT_SECRET,
    PAPERCLIP_ISSUE_PRIVACY_MODE: process.env.PAPERCLIP_ISSUE_PRIVACY_MODE,
    PAPERCLIP_CROSS_PROCESS_WORK: process.env.PAPERCLIP_CROSS_PROCESS_WORK,
  };

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    // The API admits real wakes without starting a model.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    server = await startRunnerApiTestServer({ humanSessions: true });
    const { db } = server;
    const people = [sender, owner, other];
    const workers = [handing, accepting];
    const now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Orchard", issuePrefix: "ORCH" });
    await db.insert(authUsers).values(people.map(id => ({
      id, name: id, email: `${id}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now,
    })));
    await db.insert(agents).values([...workers, { id: main, person: owner }, { id: otherMain, person: other }]
      .map(({ id, person }) => ({
        id, companyId, name: id, createdByUserId: person, adapterType: "paperclip_runner", status: "idle",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      })));
    const principals = [
      ...people.map(principalId => ({ companyId, principalId, principalType: "user" })),
      ...workers.map(({ id }) => ({ companyId, principalId: id, principalType: "agent" })),
    ];
    await db.insert(companyMemberships).values(principals.map(p => ({ ...p, status: "active", membershipRole: "member" })));
    await db.insert(principalPermissionGrants).values(principals.map(p => ({ ...p, permissionKey: "tasks:assign" })));
    await db.insert(userCompanyPreferences).values([
      { companyId, userId: owner, primaryAgentId: main, primaryAgentInitialized: true, primaryAgentHandover: "wait" },
      { companyId, userId: other, primaryAgentId: otherMain, primaryAgentInitialized: true, primaryAgentHandover: "wait" },
    ]);
    await db.insert(heartbeatRuns).values(workers.map(({ id, person, run }) => ({
      id: run, companyId, agentId: id, status: "running", responsibleUserId: person,
      runtimeMode: "native", invocationSource: "manual", contextSnapshot: {},
    })));

    // Observe each state change, including intermediate rows within a single transaction.
    await db.execute(sql`create table acceptance_writes (issue_id uuid, status text, labels jsonb)`);
    await db.execute(sql`
      create function record_acceptance_write() returns trigger language plpgsql as $$
      begin
        insert into acceptance_writes values (new.id, new.status, new.kv_labels);
        return new;
      end $$`);
    await db.execute(sql`
      create trigger observe_acceptance after update on issues for each row
      when (old.status is distinct from new.status or old.kv_labels is distinct from new.kv_labels)
      execute function record_acceptance_write()`);
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  });

  async function call(as: string | typeof handing, path: string, body: object, method = "PATCH") {
    const headers = new Headers({ "Content-Type": "application/json", Origin: server.apiUrl });
    if (typeof as === "string") {
      headers.set("Cookie", await server.humanSession(as));
    } else {
      const jwt = createLocalAgentJwt(as.id, companyId, "paperclip_runner", as.run, as.person);
      if (!jwt) throw new Error("Missing agent identity");
      headers.set("Authorization", `Bearer ${jwt}`);
      headers.set("X-Paperclip-Run-Id", as.run);
    }
    return fetch(`${server.apiUrl}/api/${path}`, { method, headers, body: JSON.stringify(body) });
  }

  async function saved(id: string) {
    const [row] = await server.db.select().from(issues).where(eq(issues.id, id));
    return row!;
  }

  async function handOver() {
    const created = await call(handing, `companies/${companyId}/issues`, {
      title: `Prune the orchard ${randomUUID()}`, assigneeAgentId: main, status: "todo", kvLabels: { topic: "orchard" },
    }, "POST");
    expect(created.status).toBe(201);
    const issue = await saved((await created.json()).id);
    expect(issue).toMatchObject({ status: "backlog", assigneeAgentId: main, kvLabels: waiting });
    return issue;
  }

  async function wakes(id: string) {
    return server.db.select({
      agent: agentWakeupRequests.agentId, reason: agentWakeupRequests.reason, run: agentWakeupRequests.runId,
    }).from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`);
  }

  async function expectOneWake(id: string) {
    await expect.poll(() => wakes(id), { timeout: 15_000 }).toEqual([
      { agent: main, reason: "issue_status_changed", run: expect.any(String) },
    ]);
  }

  it("promotes at the expected version and clears only the waiting label in the same write", async () => {
    const issue = await handOver();
    const response = await call(owner, `issues/${issue.id}`, { status: "todo", expectedStatusVersion: issue.statusVersion });
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ status: "todo", statusVersion: issue.statusVersion + 1 });
    expect(await server.db.execute(sql`select status, labels from acceptance_writes where issue_id = ${issue.id}`))
      .toEqual([{ status: "todo", labels: { topic: "orchard" } }]);
    await expectOneWake(issue.id);
  });

  it("does not redirect acceptance or its wake when reassigned before the row lock", async () => {
    const { id } = await handOver();
    let acceptance!: Promise<Response>;
    await server.db.transaction(async tx => {
      // The route still sees the original owner until this transaction commits.
      await tx.update(issues).set({ assigneeAgentId: otherMain }).where(eq(issues.id, id));
      const [holder] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      acceptance = call(owner, `issues/${id}`, { status: "todo" });
      await expect.poll(async () => {
        const [probe] = await server.db.execute<{ blocked: boolean }>(sql`
          select exists (select from pg_stat_activity where datname = current_database()
            and wait_event_type = 'Lock' and ${holder!.pid} = any(pg_blocking_pids(pid))) as blocked`);
        return probe!.blocked;
      }, { timeout: 15_000 }).toBe(true);
    });
    expect([403, 409]).toContain((await acceptance).status);
    expect(await saved(id)).toMatchObject({ status: "backlog", assigneeAgentId: otherMain, kvLabels: waiting });
    expect(await wakes(id)).toEqual([]);
  }, 30_000);

  it("leaves an unmarked primary-agent backlog task under ordinary task permissions", async () => {
    const created = await call(accepting, `companies/${companyId}/issues`, {
      title: "Pick apples", assigneeAgentId: main, status: "backlog",
    }, "POST");
    expect(created.status).toBe(201);
    const { id } = await created.json();
    const parked = await saved(id);
    expect(parked).toMatchObject({ status: "backlog", assigneeAgentId: main });
    expect(parked.kvLabels).not.toHaveProperty("primary-agent-handover");
    expect((await call(handing, `issues/${id}`, { status: "todo" })).status).toBe(200);
    expect(await saved(id)).toMatchObject({ status: "todo", assigneeAgentId: main });
    await expectOneWake(id);
  });

  it.each(["done", "cancelled"])("restores an assignment without reopening a %s task", async status => {
    const id = randomUUID();
    const startedAt = new Date("2025-01-01T00:00:00Z");
    const closed = new Date("2025-01-02T00:00:00Z");
    const timestamps = { startedAt, completedAt: status === "done" ? closed : null, cancelledAt: status === "cancelled" ? closed : null };
    await server.db.insert(issues).values({
      id, companyId, status, title: "Packed apples", createdByAgentId: handing.id, responsibleUserId: sender, ...timestamps,
    });
    const response = await call(handing, `issues/${id}`, { assigneeAgentId: main });
    expect(response.status).toBe(200);
    const restored = await saved(id);
    expect(restored).toMatchObject({ status, assigneeAgentId: main, ...timestamps });
    expect(restored.kvLabels).not.toHaveProperty("primary-agent-handover");
    expect(await wakes(id)).toEqual([]);
  });

  it.each([["owner", owner], ["owner's agent", accepting]] as const)("wakes once on acceptance by the %s", async (_, actor) => {
    const { id } = await handOver();
    expect((await call(actor, `issues/${id}`, { status: "todo" })).status).toBe(200);
    expect(await saved(id)).toMatchObject({ status: "todo", assigneeAgentId: main, kvLabels: { topic: "orchard" } });
    await expectOneWake(id);
  });

  it("does not admit client label changes in a version-guarded promotion", async () => {
    const { id, statusVersion } = await handOver();
    const response = await call(owner, `issues/${id}`, {
      status: "todo", expectedStatusVersion: statusVersion, kvLabels: { topic: "pond" },
    });
    expect(response.status).toBe(422);
    expect(await saved(id)).toMatchObject({ status: "backlog", statusVersion, kvLabels: waiting });
    expect(await wakes(id)).toEqual([]);
  });

  it("refuses the handing agent and leaves the task waiting", async () => {
    const { id } = await handOver();
    expect((await call(handing, `issues/${id}`, { status: "todo" })).status).toBe(403);
    expect(await saved(id)).toMatchObject({ status: "backlog", assigneeAgentId: main, kvLabels: waiting });
    expect(await wakes(id)).toEqual([]);
  });

  it("only the owner lifts the waiting mark, also on a task that left backlog without an acceptance", async () => {
    const { id } = await handOver();
    // Any other writer that moves the status: the mark still holds delivery, so it must still need the owner.
    await server.db.update(issues).set({ status: "todo" }).where(eq(issues.id, id));
    expect((await call(handing, `issues/${id}`, { status: "in_review" })).status).toBe(403);
    expect((await call(handing, `issues/${id}`, { title: "Prune it now" })).status).toBe(403);
    expect(await saved(id)).toMatchObject({ status: "todo", assigneeAgentId: main, kvLabels: waiting });
    expect(await wakes(id)).toEqual([]);
    expect((await call(owner, `issues/${id}`, { status: "todo" })).status).toBe(200);
    expect(await saved(id)).toMatchObject({ status: "todo", assigneeAgentId: main, kvLabels: { topic: "orchard" } });
  });
});
