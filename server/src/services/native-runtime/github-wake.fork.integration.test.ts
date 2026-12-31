import { generateKeyPairSync, randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, connectionGrants, createDb,
  heartbeatRuns, issues, toolApplications, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createRemoteMcpToolFixture } from "../../__tests__/helpers/tool-gateway-service-harness.js";
import { secretService } from "../secrets.js";
import { heartbeatService } from "../heartbeat.js";
import { issueService } from "../issues.js";
import { startMonitorWorker } from "../../__tests__/helpers/monitor-process.fork.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

const sha = "1a2b3c4" + "0".repeat(33);
const check = `widget@${sha}:agent-tests abc`;
const minute = 60_000;

describe("GitHub events on native one-shot monitors", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, peer: typeof db;
  let companyId: string, agentId: string, connectionId: string, now: number;
  let requests: string[], calls: number, pulls: Map<number, string>;
  type CheckRun = { status: string; conclusion?: string };
  let run: CheckRun | null, otherRun: CheckRun | null, nodeCounts: number[];
  let answer: ((signal: AbortSignal) => Promise<Response>) | undefined;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("monitor-github-", { localOnly: true });
    db = createDb(database.connectionString);
    peer = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await peer?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  // Only the wire to GitHub is replaced. Use the real installation, agent,
  // grant, vault, booking receipt and a second database connection.
  async function install(owner: string) {
    const { application, connection } = await createRemoteMcpToolFixture(db, companyId);
    await db.update(toolApplications).set({ name: "GitHub " + owner }).where(eq(toolApplications.id, application.id));
    const key = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" }).toString();
    const secret = await secretService(db).create(companyId, { name: randomUUID(), provider: "local_encrypted", value: key });
    await db.update(toolConnections).set({ config: {
      sourceTemplateKey: "github", connectionMethodKey: "app-installation",
      methodConfig: { appId: "1234", installationId: owner === "acme" ? "456" : "789",
        repositories: `${owner}/widget`, permissionProfile: "custom",
        customPermissions: JSON.stringify({ contents: "read", checks: "read", pull_requests: "read" }) },
    } }).where(eq(toolConnections.id, connection.id));
    await db.update(connectionGrants).set({
      credentialSecretRefs: [{ secretId: secret.id, configPath: "credentials.privateKey" }],
    }).where(eq(connectionGrants.connectionId, connection.id));
    await db.insert(toolConnectionInstalls).values({ connectionId: connection.id, companyId, targetType: "company", targetId: companyId });
    return connection.id;
  }

  beforeEach(async () => {
    now = Date.now();
    companyId = randomUUID(); agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Timers", issuePrefix: "T" + companyId.slice(0, 7) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    connectionId = await install("acme");
    calls = 0; requests = []; pulls = new Map(); run = null; otherRun = null; nodeCounts = []; answer = undefined;
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      calls++;
      const path = new URL(url).pathname;
      const owner = path.includes("456") ? "acme" : "second";
      if (path.endsWith("/access_tokens")) return Response.json({
        token: "fixture-" + owner, expires_at: new Date(Date.now() + 3_600_000).toISOString(),
      });
      if (path.startsWith("/app/installations/")) return Response.json({ account: { login: owner }, repository_selection: "selected" });
      if (path !== "/graphql") throw new Error("Unexpected external call");
      const query = JSON.parse(String(init.body)).query as string;
      requests.push(query);
      if (answer) return answer(init.signal!);
      // Count the entire question up front: an oversized selection rejects
      // even the pull requests that share its batch.
      const fields = query.split(/(?=w\d+:repository\()/).slice(1);
      const limits = fields.map(field => {
        const suites = /checkSuites\(first:(\d+)([^)]*)\)/.exec(field);
        const runs = /checkRuns\(first:(\d+),filterBy:\{checkName:("(?:[^"\\]|\\.)*"),checkType:LATEST\}/.exec(field);
        return { suites: Number(suites?.[1] ?? 0), filtered: !!suites?.[2], runs: Number(runs?.[1] ?? 0),
          name: runs ? JSON.parse(runs[2]!) as string : null };
      });
      const nodes = limits.reduce((total, l) => total + 2 + l.suites * (1 + l.runs), 0);
      nodeCounts.push(nodes);
      if (nodes > 500_000) return Response.json({ errors: [{ type: "MAX_NODE_LIMIT_EXCEEDED" }] });
      // Well below that limit the real GitHub gives up on the runs of every
      // commit in the question; the pull requests beside them still answer.
      const tooMuch = limits.reduce((total, l) => total + l.suites, 0) > 500;
      const errors: { type: string; path: unknown[] }[] = [];
      const data: Record<string, unknown> = {};
      for (const [index, field] of fields.entries()) {
        const [, alias, repoOwner, number, oid] = /^(w\d+):repository\(owner:"([^"]+)",name:"widget"\)\{(?:pullRequest\(number:(\d+)\)|object\(oid:"([^"]+)"\))/.exec(field)!;
        if (new Headers(init.headers).get("authorization") !== "Bearer fixture-" + repoOwner) return new Response(null, { status: 403 });
        if (number) {
          data[alias!] = { pullRequest: { state: pulls.get(Number(number)) ?? "OPEN" } };
          continue;
        }
        // GitHub returns no suites for the suite-level name filter. The
        // matching runs belong to two different suites, beyond the first three.
        const l = limits[index]!;
        const total = l.filtered ? 0 : 20;
        if (tooMuch) errors.push({ type: "RESOURCE_LIMITS_EXCEEDED", path: [alias, "object", "checkSuites", "nodes", 0, "checkRuns"] });
        const suites = Array.from({ length: Math.min(l.suites, total) }, (_, i) => {
          const match = i === 7 ? run : i === 19 ? otherRun ?? run : null;
          const matches = match && l.name === "agent-tests abc" ? [{ name: l.name, ...match }] : [];
          return { checkRuns: { pageInfo: { hasNextPage: matches.length > l.runs }, nodes: matches.slice(0, l.runs) } };
        });
        data[alias!] = { object: { oid, checkSuites: { pageInfo: { hasNextPage: total > l.suites }, nodes: suites } } };
      }
      return Response.json({ data, ...(errors.length ? { errors } : {}) });
    });
  });
  afterEach(async () => {
    vi.unstubAllGlobals();
    await db.update(companies).set({ status: "paused" }).where(eq(companies.id, companyId));
  });

  async function waiter(worker = agentId) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check CI", status: "in_progress", assigneeAgentId: worker });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: worker, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, issueId, agentId: worker, runId });
    const date = new Date(now + 120 * minute);
    const book = (wakeWhen: string[], idempotencyKey = randomUUID()) => authority.execute({
      tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey,
        monitor: { nextCheckAt: date.toISOString(), notes: "Inspect the result.", wakeWhen } },
    });
    const release = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    };
    const read = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    return { issueId, runId, authority, book, release, read, date };
  }

  function event(row: typeof issues.$inferSelect) {
    return (row.executionPolicy?.monitor as { wakeBooking?: { event?: string } } | undefined)?.wakeBooking?.event;
  }

  async function tick(minutes = 2, client = db) {
    const { pollGitHubWatches } = await import("../github-wake.fork.js");
    return pollGitHubWatches(client, new Date(now + minutes * minute));
  }

  it("offers at most one task and one pull from notes, never looking up or booking the pull", async () => {
    const w = await waiter();
    await db.insert(issues).values([1, 2].map(n => ({
      companyId, title: "Source", status: "in_progress", identifier: "NOTE-" + n,
    })));
    const note = (notes: string, wakeWhen?: string[]) => w.authority.execute({
      tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(),
        monitor: { nextCheckAt: w.date.toISOString(), notes, ...(wakeWhen ? { wakeWhen } : {}) } },
    });
    const notes = "Wait for NOTE-1, NOTE-2 and (acme/widget#42), then widget#43.";
    expect(await note(notes)).toMatchObject({ notices: [
      'You name NOTE-1. To be woken when it closes, call again with wakeWhen: ["NOTE-1"].',
      'You name acme/widget#42. To be woken when it merges or closes, call again with wakeWhen: ["acme/widget#42"].',
    ] });
    expect(await note("Check widget#7.")).toMatchObject({ notices: [
      'You name widget#7. To be woken when it merges or closes, call again with wakeWhen: ["widget#7"].',
    ] });
    expect(await note("Review #3965 and #3966.")).toMatchObject({ notices: [
      expect.stringMatching(/#3965.*repository.*wakeWhen: \["<repository>#3965"\]/i),
    ] });
    expect((await w.read()).executionPolicy?.monitor).not.toHaveProperty("wakeWhen");
    expect(await note("No #0 or #123abc.")).not.toHaveProperty("notices");
    expect(await note(notes, ["NOTE-1"])).not.toHaveProperty("notices");
    await w.release();
    await tick();
    expect(calls).toBe(0);
  });

  it("waits for every matching run, reports a failure ahead of success, and ignores other names", async () => {
    const w = await waiter();
    run = { status: "COMPLETED", conclusion: "SUCCESS" };
    otherRun = { status: "QUEUED" };
    await w.book([check, "widget@" + sha + ":other"]);
    expect((await w.read()).executionPolicy?.monitor).toMatchObject({ wakeWhen: [check, "widget@" + sha + ":other"] });
    await w.release();
    otherRun = { status: "IN_PROGRESS" };
    await tick(32);
    expect(event(await w.read())).toBe("other on 1a2b3c4 didn't appear within 30 minutes");

    const single = await waiter();
    await single.book([check]); await single.release();
    await tick(32);
    expect((await single.read()).monitorNextCheckAt).toEqual(single.date);
    otherRun = { status: "COMPLETED", conclusion: "FAILURE" };
    await tick(34, peer);
    expect(event(await single.read())).toBe("agent-tests abc on 1a2b3c4 is done: failure (another run of it: success)");
  });

  it.each(["NEUTRAL", "SKIPPED"])("puts a bad result before %s at booking", async good => {
    const w = await waiter();
    run = { status: "COMPLETED", conclusion: good };
    otherRun = { status: "COMPLETED", conclusion: "TIMED_OUT" };
    expect(await w.book([check])).toMatchObject({ notices: [
      "agent-tests abc on 1a2b3c4 is done: timed_out (another run of it: " + good.toLowerCase() + ")", "Nothing was booked.",
    ] });
    expect((await w.read()).monitorNextCheckAt).toBeNull();
  });

  it("asks for 99 checks and a merge in bounded questions, at most 500 suites each", async () => {
    const waiters = [];
    for (let i = 0; i < 10; i++) {
      const w = await waiter();
      const names = Array.from({ length: 10 }, (_, j) => {
        const id = i * 10 + j;
        return id === 99 ? "widget#99" : "widget@" + id.toString(16).padStart(40, "0") + ":agent-tests abc";
      });
      if (i === 9) names.reverse();
      await w.book(names); await w.release(); waiters.push(w);
    }
    requests = []; nodeCounts = []; pulls.set(99, "MERGED");
    run = { status: "COMPLETED", conclusion: "SUCCESS" };
    await tick();
    expect(nodeCounts).toHaveLength(20);
    expect(nodeCounts.reduce((total, nodes) => total + nodes, 0)).toBe(109_100);
    for (const request of requests) expect(request.match(/checkSuites\(first:100\)/g)!.length).toBeLessThanOrEqual(5);
    expect(requests.join("").match(/checkSuites\(first:100\)/g)).toHaveLength(99);
    expect(requests.join("").match(/checkRuns\(first:10,filterBy:/g)).toHaveLength(99);
    expect(event(await waiters[0]!.read())).toContain("is done: success");
    expect(event(await waiters[9]!.read())).toBe("widget#99 was merged");
  }, 30_000);

  it("omits completed names, reports an unreadable repository without probing it, and replays without a request", async () => {
    const w = await waiter();
    const tool = w.authority.definitions().find(t => t.name === "set_task_monitor")!;
    expect(tool.inputSchema).toMatchObject({ properties: { monitor: { properties: { wakeWhen: { maxItems: 10 } } } } });
    await expect(w.book(["widget@abc:job"])).rejects.toThrow();
    await expect(w.book(Array(11).fill("widget#1"))).rejects.toThrow();
    expect(calls).toBe(0);
    pulls.set(1, "MERGED"); run = { status: "COMPLETED", conclusion: "FAILURE" };
    const key = randomUUID();
    const names = ["widget#1", "acme/widget#2", check, "other/private#8"];
    const receipt = await w.book(names, key);
    expect(JSON.stringify(receipt)).toContain("widget#1 was merged");
    expect(JSON.stringify(receipt)).toContain("agent-tests abc on 1a2b3c4 is done: failure");
    expect(JSON.stringify(receipt)).toMatch(/cannot read/i);
    expect((await w.read()).executionPolicy?.monitor).toMatchObject({ wakeWhen: ["acme/widget#2"] });
    expect(requests.join("")).not.toContain("private");
    const count = calls;
    await w.book(names, key);
    expect(calls).toBe(count);
    await w.book(["widget#1", check]);
    expect((await w.read()).monitorNextCheckAt).toBeNull();
  });

  it("merges notices and keeps the first event when task and GitHub closures race", async () => {
    const w = await waiter();
    const [source] = await db.insert(issues).values([
      { companyId, title: "Dependency", status: "in_progress", identifier: "WORK-1" },
      { companyId, title: "Finished", status: "done", identifier: "WORK-2" },
    ]).returning();
    pulls.set(1, "MERGED");
    const receipt = await w.book(["WORK-1", "widget#1", "WORK-2", "widget#2"]);
    expect(receipt).toMatchObject({ monitor: { wakeWhen: ["WORK-1", "widget#2"] },
      notices: expect.arrayContaining(["WORK-2 is done.", "widget#1 was merged"]) });
    await w.release();
    // The task closes in the gap between the other server's claim and its response.
    answer = async () => {
      await issueService(peer).update(source!.id, { status: "done" });
      return Response.json({ data: { w0: { pullRequest: { state: "MERGED" } } } });
    };
    await tick();
    const won = await w.read();
    expect(event(won)).toBe("WORK-1 is done.");
    await tick(4, peer);
    expect((await w.read()).monitorNextCheckAt).toEqual(won.monitorNextCheckAt);
  }, 20_000);

  it("never fans a result out to a waiter that could not read the same name", async () => {
    const denied = await waiter();
    await db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.id, connectionId));
    expect(JSON.stringify(await denied.book(["widget#7"]))).toMatch(/only the date/i);
    await denied.release();
    await db.update(toolConnections).set({ enabled: true }).where(eq(toolConnections.id, connectionId));
    const allowed = await waiter();
    await allowed.book(["widget#7"]); await allowed.release();
    pulls.set(7, "MERGED");
    await tick();
    expect(event(await allowed.read())).toBe("widget#7 was merged");
    expect((await denied.read()).monitorNextCheckAt).toEqual(denied.date);
  });

  it("does not ask for an active turn, a stopped task, a paused agent, or a revoked installation", async () => {
    const w = await waiter();
    await w.book(["widget#4"]);
    calls = 0;
    await tick();
    await w.release();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, w.issueId));
    await tick(4);
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, w.issueId));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await tick(6);
    await db.update(agents).set({ status: "active" }).where(eq(agents.id, agentId));
    await db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.connectionId, connectionId));
    await tick(8);
    expect(calls).toBe(0);
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
  });

  it("asks once for twenty agents on two servers and consumes only one result per task", async () => {
    const workers = Array.from({ length: 20 }, () => randomUUID());
    await db.insert(agents).values(workers.map(id => ({ id, companyId, name: id, adapterType: "paperclip_runner", status: "idle" })));
    const waiters = [];
    for (const worker of workers) {
      const w = await waiter(worker);
      await w.book(["widget#4", "acme/widget#4", check]);
      await w.release();
      waiters.push(w);
    }
    pulls.set(4, "CLOSED"); run = { status: "COMPLETED", conclusion: "SUCCESS" };
    requests = [];
    await Promise.all([tick(), tick(2, peer)]);
    await tick(4, peer);
    expect(requests).toHaveLength(1);
    expect(requests[0]?.match(/pullRequest/g)).toHaveLength(1);
    for (const w of waiters) {
      const row = await w.read();
      expect(row.monitorNextCheckAt!.getTime()).toBeLessThan(w.date.getTime());
      expect(row.monitorNotes).toBe("Inspect the result.");
      expect(event(row)).toBe("widget#4 was closed");
      expect(row.executionPolicy?.monitor).toMatchObject({ nextCheckAt: row.monitorNextCheckAt?.toISOString() });
    }
  }, 60_000);

  it("never calls an outage a missing check, obeys Retry-After across servers and then reports absence", async () => {
    const w = await waiter();
    await w.book([check]); await w.release();
    await tick(28);
    answer = async () => new Response(null, { status: 429, headers: { "retry-after": "600" } });
    await tick(32);
    requests = []; answer = undefined;
    await tick(34, peer);
    expect(requests).toHaveLength(0);
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    await tick(42, peer);
    expect(event(await w.read())).toBe("agent-tests abc on 1a2b3c4 didn't appear within 30 minutes");
  });

  it("keeps a seen check through a disappearance, then wakes on a failed conclusion", async () => {
    const w = await waiter();
    run = { status: "IN_PROGRESS" };
    await w.book([check]); await w.release();
    run = null;
    await tick(32);
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    run = { status: "COMPLETED", conclusion: "FAILURE" };
    await tick(34);
    expect(event(await w.read())).toBe("agent-tests abc on 1a2b3c4 is done: failure");
  });

  it("books on a stalled lookup within five seconds, then survives a failed read", async () => {
    const w = await waiter();
    answer = signal => new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true }));
    const start = Date.now();
    await w.book(["widget#4"]);
    expect(Date.now() - start).toBeLessThan(5_000);
    await w.release();
    answer = async () => new Response(null, { status: 503 });
    await tick();
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    answer = undefined; pulls.set(4, "MERGED");
    await tick(4, peer);
    expect(event(await w.read())).toBe("widget#4 was merged");
  }, 15_000);

  it("keeps the standby off GitHub and aborts the leader's look at shutdown before delivery stops", async () => {
    const w = await waiter();
    await w.book(["widget#4"]);
    await w.release();
    await db.update(issues).set({
      executionState: sql`jsonb_set(${issues.executionState}, '{monitor,github,nextPollAt}', '0'::jsonb)`,
    }).where(eq(issues.id, w.issueId));
    requests = [];
    const { registerGitHubWatches } = await import("../github-wake.fork.js");
    const { createDeliveryWorkCoordinator } = await import("../delivery-work-coordinator.js");
    const { createRunStartHandover, registerRunStartHandover } = await import("../run-start-handover.js");
    const errors: unknown[] = [];
    const canRun = () => true;
    function controller(client: typeof db) {
      const coordinator = createDeliveryWorkCoordinator({ owner: client, canRun, onError: err => errors.push(err) });
      const lease = createRunStartHandover({ db: client, coordinator, canDispatch: canRun,
        crossProcessWork: true, bootId: randomUUID() });
      return { coordinator, lease };
    }
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const first = controller(db), second = controller(peer);
    const shutdown = new AbortController();
    try {
      await first.lease.begin();
      await second.lease.begin();
      expect(second.lease.readReadiness().self).not.toBeNull();
      expect(second.lease.readReadiness().peers).toHaveLength(1);
      registerRunStartHandover(second.lease);
      const standby = registerGitHubWatches(peer, second.coordinator, canRun, shutdown.signal);
      await standby.ready;
      expect(requests).toHaveLength(0);
      await standby.stop();
      registerRunStartHandover(first.lease);
      let aborted = false;
      answer = async signal => {
        shutdown.abort();
        aborted = signal.aborted;
        return Response.json({ data: { w0: { pullRequest: { state: "MERGED" } } } });
      };
      await registerGitHubWatches(db, first.coordinator, canRun, shutdown.signal).ready;
      expect(errors).toEqual([]);
      expect(requests).toHaveLength(1);
      expect(aborted).toBe(true);
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    } finally {
      registerRunStartHandover(null);
      vi.unstubAllEnvs();
      for (const server of [first, second]) {
        await server.lease.stop();
        await server.coordinator.stop();
      }
    }
  });

  it("recovers a lost look on the other server and delivers one ordinary monitor wake", async () => {
    const w = await waiter();
    await w.book(["widget#4"]); await w.release();
    const controller = new AbortController();
    answer = async () => {
      controller.abort();
      return Response.json({ data: { w0: { pullRequest: { state: "MERGED" } } } });
    };
    const { pollGitHubWatches } = await import("../github-wake.fork.js");
    await pollGitHubWatches(db, new Date(now + 2 * minute), controller.signal);
    expect(controller.signal.aborted).toBe(true);
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    answer = undefined; pulls.set(4, "MERGED");
    await tick(4, peer);
    expect(event(await w.read())).toBe("widget#4 was merged");
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    const processWorker = await startMonitorWorker(db);
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", processWorker.worker], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })
      .where(eq(agents.id, agentId));
    const scheduler = heartbeatService(db);
    try {
      await scheduler.tickIssueMonitors(new Date(now + 5 * minute));
      await scheduler.tickIssueMonitors(new Date(now + 6 * minute));
      const deliveries = await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_monitor_due")));
      expect(deliveries, JSON.stringify((await w.read()).executionState)).toHaveLength(1);
      expect(deliveries[0]?.agentId).toBe(agentId);
      expect(deliveries[0]?.payload).toMatchObject({ monitorEvent: "widget#4 was merged", monitorBookedFor: w.date.toISOString() });
      expect((await w.read()).monitorNextCheckAt).toBeNull();
      await scheduler.drainActiveRunExecutions();
      const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      expect(runs.filter(r => r.id !== w.runId)).toEqual([{ id: deliveries[0]!.runId }]);
      expect((await w.read()).status).toBe("done");
    } finally {
      processWorker.close();
    }
  }, 30_000);

  it("separates installations and does not guess an ambiguous owner", async () => {
    await install("second");
    const w = await waiter();
    const receipt = await w.book(["widget#1", "acme/widget#2", "second/widget#2"]);
    expect(JSON.stringify(receipt)).toMatch(/cannot read widget#1/i);
    expect(requests).toHaveLength(2);
    expect(requests.join("")).not.toContain("number:1");
    await w.release();
    requests = []; pulls.set(2, "MERGED");
    await tick();
    expect(requests).toHaveLength(2);
    expect(event(await w.read())).toBe("acme/widget#2 was merged");
  });

  it("discards an answer when the grant was revoked during the read", async () => {
    const w = await waiter();
    await w.book(["widget#4"]); await w.release();
    answer = async () => {
      await peer.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.connectionId, connectionId));
      return Response.json({ data: { w0: { pullRequest: { state: "MERGED" } } } });
    };
    await tick();
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
  });

  it("does not use a late merge to wake a replacement schedule", async () => {
    const w = await waiter();
    await w.book(["widget#4"]); await w.release();
    answer = async () => {
      await peer.update(issues).set({ monitorNextCheckAt: null, executionPolicy: null }).where(eq(issues.id, w.issueId));
      return Response.json({ data: { w0: { pullRequest: { state: "MERGED" } } } });
    };
    await tick();
    expect((await w.read()).monitorNextCheckAt).toBeNull();
  });

  it("never concludes from a partial page, even if all visible runs succeeded", async () => {
    const w = await waiter();
    await w.book([check]); await w.release();
    for (const partial of ["suites", "runs"]) {
      answer = async () => Response.json({ data: { w0: { object: { oid: sha, checkSuites: {
        pageInfo: { hasNextPage: partial === "suites" }, nodes: [{ checkRuns: {
          pageInfo: { hasNextPage: partial === "runs" },
          nodes: [{ name: "agent-tests abc", status: "COMPLETED", conclusion: "SUCCESS" }],
        } }],
      } } } } });
      await tick(partial === "suites" ? 32 : 34);
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    }
    answer = undefined; run = { status: "COMPLETED", conclusion: "SUCCESS" };
    await tick(36);
    expect(event(await w.read())).toBe("agent-tests abc on 1a2b3c4 is done: success");
  });

  it("asks for 40 checks on distinct commits in questions GitHub answers, once per pass for the full hour", async () => {
    run = { status: "IN_PROGRESS" };
    for (let i = 0; i < 4; i++) {
      const w = await waiter();
      await w.book(Array.from({ length: 10 }, (_, j) =>
        "widget@" + (i * 10 + j + 1).toString(16).padStart(40, "0") + ":agent-tests abc"));
      await w.release();
    }
    const bookingCalls = calls;
    nodeCounts = [];
    for (let i = 1; i <= 30; i++) await tick(i * 2);
    // Five commits a question: eight questions a pass, and the same 40 points as one question would cost.
    expect(calls - bookingCalls).toBe(30 * 8);
    expect(nodeCounts).toEqual(Array(30 * 8).fill(5 * 1_102));
    console.info("GitHub monitor: 40 checks, one hour", { total: calls, bookingCalls, queries: requests.length });
  }, 60_000);

  it("wakes all 40 when their checks are done, although GitHub refuses them in one question", async () => {
    run = { status: "IN_PROGRESS" };
    const all = [];
    for (let i = 0; i < 4; i++) {
      const w = await waiter();
      await w.book(Array.from({ length: 10 }, (_, j) =>
        "widget@" + (i * 10 + j + 1).toString(16).padStart(40, "0") + ":agent-tests abc"));
      await w.release();
      all.push(w);
    }
    run = { status: "COMPLETED", conclusion: "SUCCESS" };
    await tick(4);
    for (const w of all) expect(event(await w.read())).toContain("is done: success");
  }, 60_000);

  it("keeps 200 distinct names below 300 requests over 30 two-minute passes including booking", async () => {
    const ids = [];
    for (let i = 0; i < 20; i++) {
      const w = await waiter();
      await w.book(Array.from({ length: 10 }, (_, j) => "widget#" + (10 * i + j + 1)));
      await w.release();
      ids.push(w.issueId);
    }
    for (let i = 1; i <= 30; i++) await tick(i * 2);
    expect(requests.join("").match(/pullRequest/g)).toHaveLength(200 * 31);
    expect(calls).toBeLessThan(300);
    expect(requests).toHaveLength(80);
    const waiting = await db.select().from(issues).where(and(inArray(issues.id, ids), eq(issues.status, "in_progress")));
    expect(waiting).toHaveLength(20);
    console.info("GitHub monitor: 200 names, one hour including booking", { total: calls, queries: requests.length });
  }, 90_000);
});
