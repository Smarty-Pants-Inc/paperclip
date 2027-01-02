import { createHmac, generateKeyPairSync, randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, chatActions, chatEndpointResources, chatEndpoints, companies, companyMemberships, companySecretBindings, connectionGrants, createDb, heartbeatRuns, issueComments, issues, issueTreeHolds, toolApplications, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL, enableRegisteredDatabaseWorkNotifications, receiveDatabaseWorkNotification } from "@paperclipai/db/work-signals";
import type { IssueExecutionMonitorState } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createRemoteMcpToolFixture } from "../../__tests__/helpers/tool-gateway-service-harness.js";
import { secretService } from "../secrets.js";
import { heartbeatService } from "../heartbeat.js";
import { lineUpForSlots, readRunsWaitingForSlot, runSlotMemory } from "../heartbeat/run-slot-priority.js";
import { issueService } from "../issues.js";
import { startMonitorWorker } from "../../__tests__/helpers/monitor-process.fork.js";
import { chatChannelService } from "../chat-channels.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerScheduledWork } from "../scheduled-work.js";
import { routineService } from "../routines.js";
import { registerGitHubWatches } from "../github-wake.fork.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../delivery-work-notifications.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

const sha = "1a2b3c4" + "0".repeat(33);
const check = `widget@${sha}:agent-tests abc`;
const count = `widget@${sha}:ci-count`;
const minute = 60_000;

describe("GitHub events on native one-shot monitors", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, peer: typeof db;
  let companyId: string, agentId: string, connectionId: string, now: number;
  let requests: string[], calls: number, pulls: Map<number, string>;
  type CheckRun = { status: string; conclusion?: string };
  let run: CheckRun | null, otherRun: CheckRun | null;
  type Request = { url: URL; headers: Headers };
  let checks: Request[], answer: ((signal: AbortSignal, request: Request) => Promise<Response>) | undefined;
  let statuses: Request[], statusAnswer: typeof answer;
  function marks(states: Record<string, string>, headers?: HeadersInit) {
    const statuses = Object.entries(states).map(([context, state]) => ({ context, state }));
    return Response.json({ total_count: statuses.length, statuses }, { headers });
  }
  const completed = { status: "completed", conclusion: "success" };
  const running = { status: "in_progress" };

  function result(name: string, runs: CheckRun[], headers?: HeadersInit) {
    return Response.json({ total_count: runs.length, check_runs: runs.map(r => ({ name, ...r })) }, { headers });
  }
  function stall(signal: AbortSignal) {
    return new Promise<Response>((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true }));
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("monitor-github-", { localOnly: true, trackPlanning: true });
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
  async function install(owner: string, installation = owner === "acme" ? "456" : "789") {
    const { application, connection } = await createRemoteMcpToolFixture(db, companyId);
    await db.update(toolApplications).set({ name: "GitHub " + owner + " " + installation }).where(eq(toolApplications.id, application.id));
    const key = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" }).toString();
    const secret = await secretService(db).create(companyId, { name: randomUUID(), provider: "local_encrypted", value: key });
    await db.update(toolConnections).set({ config: {
      sourceTemplateKey: "github", connectionMethodKey: "app-installation",
      methodConfig: { appId: "1234", installationId: installation,
        repositories: `${owner}/widget,${owner}/paperclip`, permissionProfile: "custom",
        customPermissions: JSON.stringify({ contents: "read", checks: "read", statuses: "read", pull_requests: "read" }) },
    } }).where(eq(toolConnections.id, connection.id));
    await db.update(connectionGrants).set({
      credentialSecretRefs: [{ secretId: secret.id, configPath: "credentials.privateKey" }],
    }).where(eq(connectionGrants.connectionId, connection.id));
    await db.insert(toolConnectionInstalls).values({ connectionId: connection.id, companyId, targetType: "company", targetId: companyId });
    return connection.id;
  }

  beforeEach(async () => {
    // Start right before the slot changes, on the same clock used by booking.
    now = Math.floor(Date.now() / 120_000) * 120_000 - 100;
    vi.useFakeTimers({ toFake: ["Date"], now });
    companyId = randomUUID(); agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Timers", issuePrefix: "T" + companyId.slice(0, 7) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    connectionId = await install("acme");
    calls = 0; requests = []; pulls = new Map(); run = null; otherRun = null; checks = []; answer = undefined;
    statuses = []; statusAnswer = undefined;
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      calls++;
      const path = new URL(url).pathname;
      const owner = path.includes("789") ? "second" : "acme";
      if (path.endsWith("/access_tokens")) return Response.json({
        token: "fixture-" + (path.includes("999") ? "other" : owner), expires_at: new Date(Date.now() + 3_600_000).toISOString(),
      });
      if (path.startsWith("/app/installations/")) return Response.json({ account: { login: owner }, repository_selection: "selected" });
      const request = { url: new URL(url), headers: new Headers(init.headers) };
      const auth = request.headers.get("authorization");
      if (path.endsWith("/status")) {
        requests.push(url); statuses.push(request);
        if ((init.method ?? "GET") !== "GET" || !/^\/repos\/acme\/widget\/commits\/[0-9a-f]{40}\/status$/.test(path)
          || request.url.search !== "?per_page=100" || !["Bearer fixture-acme", "Bearer fixture-other"].includes(auth ?? "")) {
          return new Response(null, { status: 400 });
        }
        return statusAnswer ? statusAnswer(init.signal!, request) : marks({});
      }
      if (path.endsWith("/check-runs")) {
        const { searchParams } = request.url;
        const name = searchParams.get("check_name");
        requests.push(url); checks.push(request);
        if ((init.method ?? "GET") !== "GET" || !/^\/repos\/acme\/widget\/commits\/[0-9a-f]{40}\/check-runs$/.test(path)
          || !name || searchParams.get("filter") !== "latest" || searchParams.get("per_page") !== "100"
          || !["Bearer fixture-acme", "Bearer fixture-other"].includes(auth ?? "")) return new Response(null, { status: 400 });
        if (answer) return answer(init.signal!, request);
        return result(name, name === "agent-tests abc" && run ? [run, otherRun ?? run] : []);
      }
      if (path !== "/graphql") throw new Error("Unexpected external call");
      const query = JSON.parse(String(init.body)).query as string;
      requests.push(query);
      if (answer) return answer(init.signal!, request);
      const data: Record<string, unknown> = {};
      for (const [, alias, repoOwner, number] of query.matchAll(/(w\d+):repository\(owner:"([^"]+)",name:"widget"\)\{pullRequest\(number:(\d+)\)/g)) {
        if (auth !== "Bearer fixture-" + repoOwner) return new Response(null, { status: 403 });
        data[alias!] = { pullRequest: { state: pulls.get(Number(number)) ?? "OPEN" } };
      }
      return Response.json({ data });
    });
  });
  afterEach(async () => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    await db.update(companies).set({ status: "paused" }).where(eq(companies.id, companyId));
  });

  async function waiter(worker = agentId, client = db) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check CI", status: "in_progress", assigneeAgentId: worker });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: worker, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const authority = new PaperclipRunnerToolAuthority(client, { companyId, issueId, agentId: worker, runId });
    const date = new Date(now + 120 * minute);
    const book = (wakeWhen?: string[], idempotencyKey = randomUUID()) => authority.execute({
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

  describe("running versions", () => {
    const named = "a".repeat(40), old = "b".repeat(40), current = "c".repeat(40), later = "d".repeat(40);
    const wait = "running:" + named, pull = "running:paperclip#7";
    const clients: ReturnType<typeof createDb>[] = [];
    let paths: string[], outage: boolean, beforeCompare: (() => Promise<void>) | undefined;
    const entry = (id: string, message = "Land change", second = "00", parents = 1) => ({
      sha: id, commit: { message, author: { date: "2026-10-01T00:00:" + second + "Z" } },
      parents: Array.from({ length: parents }, () => ({ sha: old })),
    });
    // One backend per boot, just like a persistent LISTEN. Each key carries
    // a different word, even for a build made up of five identical words.
    async function server(version?: string, started = now) {
      const boot = randomUUID();
      const client = createDb(database.connectionString, { applicationName: "paperclip:" + boot, maxConnections: 1 });
      clients.push(client);
      await client.execute(sql`insert into controller_instances (boot_id, process_space, pid, started_at, lease_expires_at)
        values (${boot}, 'fixture', 1, ${new Date(started).toISOString()}, now() - interval '1 hour')`);
      const announce = (commit: string) => client.execute(sql`select pg_advisory_lock_shared(k, v) from
        (values ${sql.join(commit.match(/.{8}/g)!.map((word, i) => sql`(${0x52554e30 + i}::int, ${parseInt(word, 16) | 0}::int)`), sql`, `)}) pieces(k,v)`);
      if (version) await announce(version);
      return { announce, silence: () => client.execute(sql`select pg_advisory_unlock_all()`), stop: () => client.execute(sql`update controller_instances set stopped_at = now() where boot_id = ${boot}`),
        die: () => client.$client.end({ timeout: 0 }) };
    }

    beforeEach(async () => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      paths = []; outage = false; beforeCompare = undefined;
      const original = globalThis.fetch;
      vi.stubGlobal("fetch", async (input: string, init: RequestInit) => {
        const url = new URL(input);
        if (!url.pathname.startsWith("/repos/acme/paperclip/")) return original(input, init);
        const path = url.pathname.slice("/repos/acme/paperclip/".length);
        paths.push(path + url.search);
        if (url.origin !== "https://api.github.com" || init.method !== "GET"
          || new Headers(init.headers).get("authorization") !== "Bearer fixture-acme") return new Response(null, { status: 403 });
        if (outage) return new Response(null, { status: 503 });
        if (path === "pulls/8") return Response.json({ state: "closed", merged: false });
        if (path === "pulls/7") return Response.json({ state: "closed", merged: true, merge_commit_sha: sha, commits: 3 });
        if (path === "pulls/7/commits" && url.searchParams.get("per_page") === "100") {
          return Response.json([entry(named), entry("e".repeat(40), "Merge", "00", 2), entry("f".repeat(40), "Finish")]);
        }
        if (/^commits\/1{36}[0-9a-f]{4}$/.test(path)) return Response.json(entry(path.slice(8), path));
        if (path === "commits/" + named) return Response.json(entry(named, "Land change\n\nbody"));
        if (path.startsWith("compare/") && !path.includes("0".repeat(40))) {
          const [base, head] = path.slice(8).split("...");
          const hook = beforeCompare; beforeCompare = undefined;
          await hook?.();
          return Response.json({ status: head === later || (head === current && base === "f".repeat(40)) ? "ahead" : "diverged",
            ...(url.searchParams.get("page") === "2" ? {} : { files: [{}] }) });
        }
        if (path === "commits" && url.searchParams.get("per_page") === "100") {
          const page = Number(url.searchParams.get("page"));
          if (page === 1) return Response.json(url.searchParams.has("since") ? [] : Array(100).fill(entry(sha, "Unrelated")));
          if (page === 2) return Response.json([entry(later, "Land change", url.searchParams.get("sha") === old ? "01" : "00"),
            entry(sha, "Land changes")]);
        }
        return new Response(null, { status: 404 });
      });
    });
    afterEach(async () => {
      vi.unstubAllEnvs();
      for (const client of clients.splice(0)) await client.$client.end({ timeout: 0 });
    });

    it("sleeps between rollouts, shares history, counts draining and unknown boots and rings once after a hard stop", async () => {
      const { nextGitHubLookAt } = await import("../github-wake.fork.js");
      await db.update(issues).set({ monitorNextCheckAt: null });
      const draining = await server(old);
      const w = await waiter();
      expect(JSON.stringify(await w.book([wait, pull]))).toContain("Not in the version that runs now (bbbbbbb)");
      await w.release();
      expect(await nextGitHubLookAt(db)).toBeNull();
      const legacy = await server();
      await Promise.all(Array.from({ length: 8 }, () => server(current)));
      await Promise.all([tick(1), tick(1, peer)]);
      expect(event(await w.read())).toBeUndefined();
      expect(await nextGitHubLookAt(db, now + minute)).toBe(now + 11 * minute);
      await draining.stop();
      await tick(2);
      expect(event(await w.read())).toBeUndefined();
      await legacy.die();
      await Promise.all([tick(12), tick(12, peer)]);
      expect(event(await w.read())).toMatch(/is running on all 8 servers since .* UTC \(version ccccccc\)/);
      expect(paths.filter(p => p.startsWith("commits?"))).toHaveLength(4);
      const compares = paths.filter(p => p.startsWith("compare/"));
      expect(compares.every(p => p.endsWith("?per_page=1&page=2"))).toBe(true);
      expect(new Set(compares).size).toBe(compares.length);
      expect(compares.some(p => p.startsWith("compare/" + "e".repeat(40)))).toBe(false);
      expect(await nextGitHubLookAt(db)).toBeNull();
    }, 30_000);

    it("uses direct merge ancestry or all non-merges; omits satisfied names and leaves bad references date-only", async () => {
      const c = await server(current, now - 25 * 60 * minute);
      const w = await waiter();
      for (const bad of [wait + "+0h", wait + "+169h", pull + "+1.5h", "running:123", "running:paperclip#0"]) {
        await expect(w.book([bad])).rejects.toThrow();
      }
      expect(JSON.stringify(await w.book([pull, wait + "+24h"]))).toContain("Nothing was booked");
      expect((await w.read()).monitorNextCheckAt).toBeNull();
      for (const ref of ["running:paperclip#8", "running:" + "0".repeat(40), "running:private/widget#3"]) {
        expect(JSON.stringify(await w.book([ref]))).toMatch(/only the date/i);
        expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
      }
      await c.stop(); await server(later);
      expect(JSON.stringify(await w.book(["running:acme/paperclip#7", "widget#1"]))).toContain("running on all");
      expect((await w.read()).executionPolicy?.monitor).toMatchObject({ wakeWhen: ["widget#1"] });
      pulls.set(1, "MERGED"); await w.release(); await tick();
      expect(event(await w.read())).toBe("widget#1 was merged");
    });

    it("keeps the hour across a starting server and a later build", async () => {
      await server(current);
      const w = await waiter(), second = await waiter();
      await w.book([wait + "+1h"]); await w.release();
      await second.book([pull + "+1h"]); await second.release();
      const joining = await server(undefined, now + 59 * minute);
      await tick(60);
      expect(event(await w.read())).toBeUndefined();
      await joining.announce(later); await tick(61);
      expect(event(await w.read())).toContain("is running on all 2 servers");
      expect(event(await second.read())).toContain("paperclip#7 is running on all");
    });

    it("takes back a delayed wake and does not count the time before rollback", async () => {
      await server(current);
      const w = await waiter();
      await w.book([wait + "+1h"]); await w.release();
      const rollback = await server(old);
      await tick(10);
      await rollback.stop(); await tick(15);
      await tick(61);
      expect(event(await w.read())).toBeUndefined();
      await tick(75, peer);
      expect(event(await w.read())).toContain("is running on all 1 server");
    });

    it("does not ring on stale GitHub answers or lost access and retries a transient error", async () => {
      const first = await server(old);
      const w = await waiter();
      await w.book([wait]); await w.release();
      await first.stop(); await server(later);
      outage = true; await tick(2);
      expect(event(await w.read())).toBeUndefined();
      outage = false;
      let rollback!: Awaited<ReturnType<typeof server>>;
      beforeCompare = async () => { rollback = await server(old); };
      await tick(4);
      expect(rollback).toBeDefined();
      expect(event(await w.read())).toBeUndefined();
      await tick(6); await rollback.die();
      await db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.id, connectionId));
      await tick(8);
      expect(event(await w.read())).toBeUndefined();
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    });

    it("reads one history for 200 distinct bookings and leaves the unchanged server asleep for an hour", async () => {
      await db.update(issues).set({ monitorNextCheckAt: null });
      const first = await server(old);
      const ids: string[] = [];
      for (let i = 0; i < 200; i++) {
        const w = await waiter();
        await w.book(["running:" + "1".repeat(36) + i.toString(16).padStart(4, "0")]);
        await w.release();
        ids.push(w.issueId);
      }
      const booking = paths.length;
      paths.length = 0;
      const loginCalls = calls;
      await first.stop(); await server(current);
      await tick(1, peer);
      const waiting = await db.select().from(issues).where(inArray(issues.id, ids));
      expect(waiting.filter(event)).toHaveLength(0);
      const compare = paths.filter(p => p.startsWith("compare/")).length;
      const history = paths.filter(p => p.startsWith("commits?")).length;
      expect([compare, history]).toEqual([200, 2]);
      const wire = paths.length;
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: err => errors.push(err) });
      // Only the server that leads the timers looks.
      const { registerRunStartHandover } = await import("../run-start-handover.js");
      registerRunStartHandover({ subscribe: () => () => {},
        readReadiness: () => ({ self: { bootId: randomUUID(), epoch: 1 }, peers: [] }) } as never);
      try {
        await registerGitHubWatches(db, coordinator, () => true, new AbortController().signal).ready;
        expect(coordinator.nextWakeAt()).toBeNull();
        await db.execute(sql`create extension if not exists pg_stat_statements`);
        await db.execute(sql`select pg_stat_statements_reset()`);
        vi.useFakeTimers({ now, toFake: ["Date", "setTimeout", "clearTimeout"] });
        await vi.advanceTimersByTimeAsync(60 * minute);
        vi.useRealTimers();
        const [total] = await db.execute<{ n: number }>(sql`select coalesce(sum(calls),0)::int n from pg_stat_statements
          where dbid = (select oid from pg_database where datname = current_database())
            and (query like '%monitor_next_check_at%' or query like '%pg_stat_activity%' or query like '%github-monitor-look%')`);
        expect(total?.n).toBe(0);
        expect(errors).toEqual([]);
        expect(paths.length).toBe(wire);
        console.info("Version monitors: 200 timers", { booking, newBuild: wire, compare, history, login: calls - loginCalls, idle: total?.n });
      } finally { registerRunStartHandover(null); await coordinator.stop(); }
    }, 90_000);

    it("keeps the date if another boot appears during the booking answer", async () => {
      await server(later);
      const w = await waiter();
      beforeCompare = async () => { await server(old); };
      const result = await w.book([wait]);
      expect(JSON.stringify(result)).not.toContain("Nothing was booked");
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    });

    it("does not use the merge title or a partial set of a pull's commits", async () => {
      await server("2".repeat(40));
      const w = await waiter();
      // The first commit is present by title and author second. The second
      // non-merge isn't, even though the merge itself has the first title.
      const receipt = await w.book([pull, wait]);
      expect(JSON.stringify(receipt)).toContain("Not in the version");
      expect((await w.read()).executionPolicy?.monitor).toMatchObject({ wakeWhen: [pull] });
      expect(paths.some(p => p.startsWith("compare/" + "f".repeat(40)))).toBe(true);
    });

    it("checks the grant again after the answer and never spends a revoked booking", async () => {
      const first = await server(old);
      const w = await waiter();
      await w.book([wait]); await w.release();
      beforeCompare = async () => {
        await peer.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.connectionId, connectionId));
      };
      await first.stop(); await server(current); await tick();
      expect(beforeCompare).toBeUndefined();
      expect(event(await w.read())).toBeUndefined();
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    });

    it("announces on the real listener, including after its backend is replaced", async () => {
      const { setDatabaseConnectionFence, parseDirectDatabaseEndpoints } = await import("@paperclipai/db");
      const { startCrossProcessWork } = await import("../cross-process-work.js");
      const { readFleet } = await import("../running-versions.fork.js");
      const boot = randomUUID(), url = database.connectionString;
      const tag = "paperclip:" + boot;
      const build = "80000000ffffffff0000000100000000fffffffe";
      setDatabaseConnectionFence({ bootId: boot, buildCommit: build,
        directEndpoints: parseDirectDatabaseEndpoints(new URL(url).host) });
      const owner = createDb(url);
      let stop: (() => Promise<void>) | undefined;
      const announced = async () => {
        const [lock] = await db.execute<{ pid: number }>(sql`select a.pid from pg_stat_activity a join pg_locks l using (pid)
          where a.application_name = ${tag} and l.locktype = 'advisory' and l.classid = ${0x52554e30}
            and a.query ilike 'listen %'`);
        return lock?.pid;
      };
      try {
        stop = await startCrossProcessWork(owner, url);
        const pid = await announced();
        expect(pid).toBeTruthy();
        expect((await readFleet(db)).builds).toEqual([build]);
        await db.execute(sql`select pg_terminate_backend(${pid!})`);
        await expect.poll(async () => {
          const next = await announced();
          return !!next && next !== pid;
        }, { timeout: 10_000 }).toBe(true);
        expect((await readFleet(db)).builds).toEqual([build]);
      } finally {
        setDatabaseConnectionFence(null);
        await stop?.();
        await owner.$client.end({ timeout: 1 });
      }
    }, 20_000);

    it("uses the local build without cross-process work and leaves an unknown GitHub revision date-only", async () => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
      vi.stubEnv("PAPERCLIP_BUILD_COMMIT", current);
      const w = await waiter();
      expect(JSON.stringify(await w.book([wait]))).toContain("Nothing was booked");
      vi.stubEnv("PAPERCLIP_BUILD_COMMIT", "0".repeat(40));
      expect(JSON.stringify(await w.book([wait]))).toMatch(/only the date/i);
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    });

    it("keeps the hours while a listener reconnects, but not once a boot has had no version for ten minutes", async () => {
      await server(current, now - 5 * 24 * 60 * minute);
      const blinking = await server(current, now - 5 * 24 * 60 * minute);
      const jobs = [await waiter(), await waiter()];
      for (const w of jobs) { await w.book([wait + "+121h"]); await w.release(); }
      await blinking.silence(); await tick(10);
      await blinking.announce(current); await tick(11);
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, jobs[1]!.issueId));
      await tick(61);
      expect(event(await jobs[0]!.read())).toContain("is running on all 2 servers");
      await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, jobs[1]!.issueId));
      await blinking.silence(); await tick(62); await tick(72);
      await blinking.announce(current); await tick(74); await tick(76);
      expect(event(await jobs[1]!.read())).toBeUndefined();
    });

    it("waits on past a version that GitHub doesn't have, booked before it or under it", async () => {
      const local = "0".repeat(40);
      const first = await server(old);
      const before = await waiter(), under = await waiter();
      await before.book([wait]); await before.release();
      const closed = await server(local); await first.stop(); await tick(2);
      expect(event(await before.read())).toBeUndefined();
      expect(JSON.stringify(await under.book([wait]))).toContain("GitHub doesn't have the version that runs now (0000000) in paperclip");
      await under.release();
      const asked = paths.length;
      await tick(14); await tick(30);
      expect(paths.length).toBe(asked);
      await server(later); await closed.stop(); await tick(32);
      for (const w of [before, under]) expect(event(await w.read())).toContain("is running on all 1 server");
    });

    it("looks a build with commits of its own up by the one below them, and says when only time and title match", async () => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
      vi.stubEnv("PAPERCLIP_BUILD_COMMIT", "0".repeat(40));
      vi.stubEnv("PAPERCLIP_BUILD_BASE_COMMIT", current);
      const w = await waiter();
      const twin = JSON.stringify(await w.book([wait]));
      expect(twin).toContain("(version ccccccc). There it is ddddddd, found by its author time and title");
      vi.stubEnv("PAPERCLIP_BUILD_BASE_COMMIT", later);
      const same = JSON.stringify(await w.book([wait]));
      expect(same).toContain("(version ddddddd)");
      expect(same).not.toContain("There it is");
    });

    it("sees a boot that appears within one transaction", async () => {
      const { readFleet } = await import("../running-versions.fork.js");
      await server(current);
      await db.transaction(async tx => {
        expect((await readFleet(tx)).builds).toEqual([current]);
        await server(old);
        expect((await readFleet(tx)).builds.sort()).toEqual([old, current]);
      });
    });

    it("keeps a paused, held, closed or handed-over timer out of a rollout", async () => {
      const first = await server(old);
      const jobs = await Promise.all(Array.from({ length: 4 }, () => waiter()));
      for (const w of jobs) { await w.book([wait]); await w.release(); }
      await db.insert(issueTreeHolds).values({ companyId, rootIssueId: jobs[0]!.issueId, mode: "pause", status: "active" });
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, jobs[1]!.issueId));
      await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, jobs[2]!.issueId));
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
      await first.stop(); await server(current); await tick(2);
      for (const w of jobs) expect(event(await w.read())).toBeUndefined();
      await db.update(agents).set({ status: "active" }).where(eq(agents.id, agentId));
      await tick(4);
      for (const w of jobs.slice(0, 3)) expect(event(await w.read())).toBeUndefined();
      expect(event(await jobs[3]!.read())).toContain("is running");
    });
  });

  describe("the queue after a GitHub check", () => {
    let worker: Awaited<ReturnType<typeof startMonitorWorker>>;
    beforeAll(async () => { worker = await startMonitorWorker(db); });
    afterAll(() => { worker.close(); });
    afterEach(() => { vi.unstubAllEnvs(); });

    // Fill the server before any timers fire. The other three tasks wake by
    // date alone and have already been waiting when the GitHub answer arrives.
    async function fullServer() {
      vi.useRealTimers();
      now = Date.now();
      vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
      runSlotMemory(db).given.clear(); // Each case starts with place one, not the previous case’s tenth.
      const user = randomUUID(), busy = randomUUID();
      await db.insert(authUsers).values({ id: user, name: "Owner", email: user + "@example.test", createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, membershipRole: "owner" });
      await db.update(companies).set({ defaultResponsibleUserId: user }).where(eq(companies.id, companyId));
      const processAgent = { adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", worker.worker], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } };
      await db.update(agents).set(processAgent).where(eq(agents.id, agentId));
      async function addAgent() {
        const id = randomUUID();
        await db.insert(agents).values({ id, companyId, name: id, status: "active", ...processAgent });
        return id;
      }
      await db.insert(heartbeatRuns).values({ companyId, agentId: await addAgent(), id: busy, status: "running", startedAt: new Date() });
      const full = await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"));
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", String(full));
      const starts: string[] = [];
      const scheduler = heartbeatService(db, { beforeRunAttempt: async id => { starts.push(id); } });
      for (const priority of ["medium", "high", "critical"]) {
        const other = await waiter(await addAgent());
        await db.update(issues).set({ priority }).where(eq(issues.id, other.issueId));
        await other.book();
        await other.release();
      }
      await scheduler.tickIssueMonitors(new Date(now + 121 * minute));
      const w = await waiter();
      const waiting = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")));
      const free = async () => {
        await scheduler.drainActiveRunExecutions();
        expect(starts).toEqual([]);
        expect(await waiting()).toHaveLength(4);
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy));
        return lineUpForSlots(await readRunsWaitingForSlot(db, { cutoff: null }), new Set());
      };
      return { w, scheduler, starts, waiting, free };
    }

    it.each(["SUCCESS", "FAILURE", "CANCELLED", "commit status", "critical", "MERGED", "CLOSED", "task", "absent", "clock", "manual", "older server"])(
      "orders the actual monitor wake: %s", async outcome => {
        const { w, scheduler, starts, free } = await fullServer();
        const critical = outcome === "critical";
        if (critical) await db.update(issues).set({ priority: "critical" }).where(eq(issues.id, w.issueId));
        const ended = critical || ["SUCCESS", "FAILURE", "CANCELLED", "commit status"].includes(outcome);
        const identifier = "T" + companyId.slice(0, 7).toUpperCase() + "-1";
        const [task] = await db.insert(issues).values({ companyId, title: "Source", identifier, status: "in_progress" }).returning();
        await w.book(["widget#4", identifier, check]);
        await w.release();
        if (outcome === "task") await issueService(db).update(task!.id, { status: "done" });
        if (outcome === "MERGED" || outcome === "CLOSED") pulls.set(4, outcome);
        if (outcome === "commit status") statusAnswer = async () => marks({ "agent-tests abc": "failure" });
        else if (ended || outcome === "older server" || outcome === "manual") {
          run = ended && !critical ? { ...completed, conclusion: outcome.toLowerCase() } : completed;
        }
        await tick(outcome === "absent" ? 32 : 2);
        if (outcome === "older server") {
          // An older writer parses the booking but drops the unfamiliar field.
          await db.update(issues).set({ executionPolicy: sql`${issues.executionPolicy} #- '{monitor,wakeBooking,checkEnded}'` })
            .where(eq(issues.id, w.issueId));
        }
        const moved = await w.read();
        if (outcome === "clock") expect(moved.monitorNextCheckAt).toEqual(w.date);
        else expect(event(moved)).toContain(outcome === "absent" ? "after 30 minutes" : outcome === "task" ? identifier
          : ["MERGED", "CLOSED"].includes(outcome) ? "widget#4" : "is done:");
        if (outcome === "manual") await scheduler.triggerIssueMonitor(w.issueId, { actorType: "agent", actorId: agentId, agentId });
        else await scheduler.tickIssueMonitors(new Date(now + (outcome === "clock" ? 121 : 33) * minute));
        const line = await free();
        // Follow the first open place through real claims and processes.
        for (let i = 0; i < line.length && starts.length < line.length; i++) {
          await scheduler.resumeQueuedRunsAfterDrain();
          await scheduler.drainActiveRunExecutions();
        }
        expect(starts).toEqual(line.map(r => r.id));
        expect((await w.read()).status).toBe("done");
        // The start of an ended check waits by its task's priority and its age, like every other one.
        expect(line.map(r => r.issueId === w.issueId ? "return" : r.priority)).toEqual(critical
          ? ["critical", "return", "high", "medium"] : ["critical", "high", "medium", "return"]);
      }, 60_000);

    it("marks only the start of the ended check, not the next booking on the same task", async () => {
      const { w, scheduler, waiting, free } = await fullServer();
      await w.book([check]); await w.release();
      run = completed;
      await tick();
      await scheduler.tickIssueMonitors(new Date(now + 3 * minute));
      const first = (await waiting()).find(row => row.agentId === agentId)!;
      expect(first.contextSnapshot?.monitorCheckEnded).toBe(true);
      expect((await w.read()).monitorNextCheckAt).toBeNull();
      // The returning agent books a date for a different job.
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: w.issueId }).where(eq(heartbeatRuns.id, first.id));
      await db.update(issues).set({ executionRunId: first.id }).where(eq(issues.id, w.issueId));
      const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId: w.issueId, runId: first.id });
      await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(),
        monitor: { nextCheckAt: w.date.toISOString(), notes: "Read the next result." } } });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.id));
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, first.wakeupRequestId!));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, w.issueId));
      await scheduler.tickIssueMonitors(new Date(now + 121 * minute));
      expect((await free())[3]).toMatchObject({ issueId: w.issueId, rank: 3, lift: 0 });
    });

    it("keeps the mark through the server's start retry, including its changed wake reason", async () => {
      const { w, scheduler, waiting, free } = await fullServer();
      await w.book([check]); await w.release();
      run = { ...completed, conclusion: "failure" };
      await tick();
      await scheduler.tickIssueMonitors(new Date(now + 3 * minute));
      const first = (await waiting()).find(row => row.agentId === agentId)!;
      const at = new Date();
      await db.update(heartbeatRuns).set({ status: "failed", startedAt: at, finishedAt: at, errorCode: "adapter_failed",
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, first.id));
      await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: at }).where(eq(agentWakeupRequests.id, first.wakeupRequestId!));
      const plan = await scheduler.scheduleBoundedRetry(first.id, { delayMs: minute, maxAttempts: 1, retryReason: "transient_failure" });
      expect(plan.outcome).toBe("scheduled");
      await scheduler.promoteDueScheduledRetries(new Date(now + 3 * minute));
      const next = (await waiting()).find(row => row.agentId === agentId)!;
      expect(next.retryOfRunId).toBe(first.id);
      expect(next.contextSnapshot?.wakeReason).not.toBe("issue_monitor_due");
      expect(next.contextSnapshot?.monitorCheckEnded).toBe(true);
      expect((await free())[3]).toMatchObject({ id: next.id, rank: 3, lift: 0 });
    });

    it("does not take the marker from a booking input, an agent setting, a wake or a comment", async () => {
      const { w, scheduler, free } = await fullServer();
      const fields = { monitorCheckEnded: true, checkEnded: true, monitorEvent: "agent-tests abc on 1a2b3c4 is done: success" };
      await expect(w.authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(),
        monitor: { nextCheckAt: w.date.toISOString(), notes: "Check", wakeBooking: { agentId, userIds: [], checkEnded: true } } } })).rejects.toThrow();
      await w.release();
      await db.update(agents).set({ metadata: fields }).where(eq(agents.id, agentId));
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: w.issueId, authorType: "agent", authorAgentId: agentId,
        body: JSON.stringify(fields) }).returning();
      const context = { issueId: w.issueId, source: "issue.monitor", wakeReason: "issue_monitor_due", commentId: comment!.id, ...fields };
      await scheduler.wakeup(agentId, { reason: "issue_monitor_due", source: "automation", triggerDetail: "system",
        requestedByActorType: "agent", requestedByActorId: agentId, contextSnapshot: context, payload: context });
      expect((await free())[3]).toMatchObject({ issueId: w.issueId, rank: 3, lift: 0 });
    });
  });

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
    run = completed;
    otherRun = { status: "queued" };
    await w.book([check, "widget@" + sha + ":other"]);
    expect((await w.read()).executionPolicy?.monitor).toMatchObject({ wakeWhen: [check, "widget@" + sha + ":other"] });
    await w.release();
    otherRun = { status: "in_progress" };
    await tick(32);
    expect(event(await w.read())).toBe("GitHub doesn't show other on 1a2b3c4 after 30 minutes");

    const single = await waiter();
    await single.book([check]); await single.release();
    await tick(32);
    expect((await single.read()).monitorNextCheckAt).toEqual(single.date);
    otherRun = { status: "completed", conclusion: "failure" };
    await tick(34, peer);
    expect(event(await single.read())).toBe("agent-tests abc on 1a2b3c4 is done: failure (another run of it: success)");
  });

  it.each(["neutral", "skipped"])("puts a bad result before %s at booking", async good => {
    const w = await waiter();
    run = { status: "completed", conclusion: good };
    otherRun = { status: "completed", conclusion: "timed_out" };
    expect(await w.book([check])).toMatchObject({ notices: [
      "agent-tests abc on 1a2b3c4 is done: timed_out (another run of it: " + good.toLowerCase() + ")", "Nothing was booked.",
    ] });
    expect((await w.read()).monitorNextCheckAt).toBeNull();
  });

  it("asks for the merge before 99 separate checks, even when listed last", async () => {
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
    requests = []; checks = []; pulls.set(99, "MERGED");
    run = completed;
    await tick();
    expect(requests[0]).toContain("pullRequest(number:99)");
    expect(requests[0]).not.toContain("object(");
    expect(checks).toHaveLength(99);
    expect(new Set(checks.map(r => r.url.href)).size).toBe(checks.length);
    expect(event(await waiters[0]!.read())).toContain("is done: success");
    expect(event(await waiters[9]!.read())).toBe("widget#99 was merged");
  }, 30_000);

  it("finds one literal name on a commit with 2,200 suites and never asks for a suite page", async () => {
    const name = 'build / #4 + a&b?ref="é"';
    const w = await waiter();
    const suites = Array.from({ length: 2200 }, (_, id) => ({ name: id === 2199 ? name : "unrelated", ...completed, check_suite: { id } }));
    answer = async (_, { url }) => {
      const matches = suites.filter(s => s.name === url.searchParams.get("check_name"));
      return Response.json({ total_count: matches.length, check_runs: matches });
    };
    expect(await w.book([`widget@${sha}:${name}`])).toMatchObject({ notices: [
      name + " on 1a2b3c4 is done: success", "Nothing was booked.",
    ] });
    expect(requests).toHaveLength(1);
    expect(checks[0]?.url.pathname).toBe(`/repos/acme/widget/commits/${sha}/check-runs`);
  });

  // Refuse just one timer's write, not the other timers of the same agent.
  async function refuseWrite(issueId: string, look: () => Promise<void>, stage: "wake" | "claim" | "queue" = "wake") {
    const condition = stage === "wake" ? sql`new.monitor_next_check_at is distinct from old.monitor_next_check_at`
      : stage === "queue" ? sql`new.execution_state #> '{monitor,github,deferredSince}' is not null` : sql`true`;
    await db.update(issues).set({ title: "Reject this wake" }).where(eq(issues.id, issueId));
    await db.execute(sql`create function refuse_github_wake() returns trigger language plpgsql as $$
      begin raise exception 'fixture rejected this wake'; end $$`);
    try {
      await db.execute(sql`create trigger refuse_github_wake before update on issues
        for each row when (old.title = 'Reject this wake' and ${condition}) execute function refuse_github_wake()`);
      await look();
    } finally {
      await db.execute(sql`drop function refuse_github_wake() cascade`);
    }
  }

  it("claims other timers when one row refuses the batched claim", async () => {
    const a = await waiter(), b = await waiter();
    for (const w of [a, b]) { await w.book(["widget#8"]); await w.release(); }
    pulls.set(8, "MERGED");
    await refuseWrite(a.issueId, () => tick(), "claim");
    expect(event(await a.read())).toBeUndefined();
    expect(event(await b.read())).toBe("widget#8 was merged");
  });

  it("saves the remaining queue even if one timer refuses its end-of-look write", async () => {
    const a = await waiter(), b = await waiter();
    for (const w of [a, b]) {
      await w.book([check, `widget@${sha}:other`]); await w.release();
    }
    const controller = new AbortController();
    answer = async () => { controller.abort(); return new Response(null, { status: 503 }); };
    const { pollGitHubWatches } = await import("../github-wake.fork.js");
    await refuseWrite(a.issueId, () => pollGitHubWatches(db, new Date(now + 2 * minute), controller.signal), "queue");
    expect(((await a.read()).executionState?.monitor as IssueExecutionMonitorState)?.github?.deferredSince).toBeUndefined();
    expect(((await b.read()).executionState?.monitor as IssueExecutionMonitorState)?.github?.deferredSince).toHaveProperty(`widget@${sha}:other`);
  });

  it("handles a refused merge write while check logins are resolving, without an unhandled rejection", async () => {
    const merge = await waiter();
    await merge.book(["widget#8"]); await merge.release();
    const workers = Array.from({ length: 8 }, () => randomUUID());
    await db.insert(agents).values(workers.map(id => ({ id, companyId, name: id, adapterType: "paperclip_runner", status: "idle" })));
    const jobs = [];
    for (const id of workers) {
      const job = await waiter(id);
      await job.book([check]); await job.release();
      jobs.push(job);
    }
    pulls.set(8, "MERGED"); run = completed;
    // Vitest also fails the suite on an unhandled promise rejection.
    await refuseWrite(merge.issueId, () => tick());
    expect(event(await merge.read())).toBeUndefined();
    for (const job of jobs) expect(event(await job.read())).toContain("is done: success");
    await tick(4, peer);
    expect(event(await merge.read())).toBe("widget#8 was merged");
  }, 30_000);

  it("wakes the other eleven checks in the same look after one refused check write", async () => {
    const jobs = [];
    for (let i = 0; i < 12; i++) {
      const job = await waiter();
      await job.book(["widget@" + i.toString(16).padStart(40, "0") + ":agent-tests abc"]);
      await job.release();
      jobs.push(job);
    }
    const rejected = jobs[0]!;
    checks = []; run = completed;
    await refuseWrite(rejected.issueId, () => tick());
    expect(checks).toHaveLength(12);
    expect((await rejected.read()).monitorNextCheckAt).toEqual(rejected.date);
    for (const job of jobs.slice(1)) expect(event(await job.read())).toContain("is done: success");
    await tick(4, peer);
    expect(checks).toHaveLength(13);
    expect(event(await rejected.read())).toContain("is done: success");
  }, 30_000);

  it("keeps the merge before timeout and starts the next look with the names it never reached", async () => {
    const merge = await waiter(), jobs = await waiter();
    const names = Array.from({ length: 10 }, (_, i) => "job-" + i);
    await merge.book(["widget#8"]); await merge.release();
    await jobs.book(names.map(name => `widget@${sha}:${name}`)); await jobs.release();
    const controller = new AbortController();
    checks = []; requests = [];
    answer = async (signal, { url }) => {
      if (url.pathname === "/graphql") {
        if (requests.length > 1) controller.abort();
        return Response.json({ data: { w0: { pullRequest: { state: "MERGED" } } } });
      }
      if (checks.length === 5) controller.abort();
      return signal.aborted ? new Response(null, { status: 503 }) : stall(signal);
    };
    const { pollGitHubWatches } = await import("../github-wake.fork.js");
    await pollGitHubWatches(db, new Date(now + 2 * minute), controller.signal);
    expect(event(await merge.read())).toBe("widget#8 was merged");
    expect(controller.signal.aborted).toBe(true);
    expect(checks).toHaveLength(5);
    const asked = checks.map(r => r.url.searchParams.get("check_name"));
    checks = []; answer = undefined;
    await tick(4, peer);
    expect(checks.slice(0, 5).map(r => r.url.searchParams.get("check_name")).sort()).toEqual(names.filter(n => !asked.includes(n)));
  });

  it("asks for 300 checks at half a second each within one look, at most five at once", async () => {
    run = running;
    for (let i = 0; i < 30; i++) {
      const w = await waiter();
      await w.book(Array.from({ length: 10 }, (_, j) =>
        "widget@" + (10 * i + j).toString(16).padStart(40, "0") + ":agent-tests abc"));
      await w.release();
    }
    checks = [];
    let active = 0, peak = 0, answered = 0;
    answer = async signal => {
      peak = Math.max(peak, ++active);
      await new Promise(resolve => setTimeout(resolve, 500));
      active--;
      if (!signal.aborted) answered++;
      return result("agent-tests abc", [running]);
    };
    await tick();
    expect(peak).toBe(5);
    expect(answered).toBe(300);
    expect(new Set(checks.map(r => r.url.pathname)).size).toBe(300);
  }, 110_000);

  it("delivers the other result while one check hangs, and aborts that request after ten seconds", async () => {
    const slow = await waiter(), fast = await waiter();
    await slow.book([check]); await slow.release();
    await fast.book([`widget@${sha}:fast`]); await fast.release();
    let atAbort: ReturnType<typeof fast.read> | undefined;
    const start = performance.now();
    answer = async (signal, { url }) => {
      if (url.searchParams.get("check_name") === "fast") return result("fast", [completed]);
      signal.addEventListener("abort", () => { atAbort = fast.read(); }, { once: true });
      return stall(signal);
    };
    await tick();
    expect(performance.now() - start).toBeLessThan(12_000);
    expect(atAbort).toBeDefined();
    expect(event(await atAbort!)).toBe("fast on 1a2b3c4 is done: success");
    expect((await slow.read()).monitorNextCheckAt).toEqual(slow.date);
  }, 20_000);

  it("keeps completed booking answers and books only the names still outstanding at 4.5s", async () => {
    const w = await waiter();
    answer = async (signal, { url }) => url.searchParams.get("check_name") === "fast"
      ? result("fast", [completed]) : stall(signal);
    const start = performance.now();
    expect(await w.book([check, `widget@${sha}:fast`])).toMatchObject({
      notices: ["fast on 1a2b3c4 is done: success"], monitor: { wakeWhen: [check] },
    });
    expect(performance.now() - start).toBeLessThan(5_000);
    await w.release();
    answer = undefined; run = completed;
    await tick();
    expect(event(await w.read())).toContain("is done: success");
  });

  it("uses 304 for absence, but never infers absence from a cold 304 after a server restart", async () => {
    const w = await waiter();
    answer = async () => result("agent-tests abc", [], { etag: '"missing"' });
    await w.book([check]); await w.release();
    answer = async () => new Response(null, { status: 304 });
    await tick(28);
    expect(checks.at(-1)?.headers.get("if-none-match")).toBe('"missing"');
    // Another server has the same durable state and no in-memory validators.
    await tick(32, peer);
    expect(checks.at(-1)?.headers.has("if-none-match")).toBe(false);
    expect(event(await w.read())).toBeUndefined();
    await tick(34);
    expect(event(await w.read())).toBe("GitHub doesn't show agent-tests abc on 1a2b3c4 after 30 minutes");
    const fresh = await waiter();
    await fresh.book([check]);
    expect(checks.at(-1)?.headers.has("if-none-match")).toBe(false);
  });

  it("remembers a pending commit status through disappearance, then reports success, failure and error", async () => {
    const w = await waiter();
    statusAnswer = async () => marks({ "ci-count": "pending" });
    await w.book([count]); await w.release();
    statusAnswer = async () => marks({});
    await tick(32, peer);
    expect(event(await w.read())).toBeUndefined();
    statusAnswer = async () => marks({ "ci-count": "success" });
    await tick(34);
    expect(event(await w.read())).toBe("ci-count on 1a2b3c4 is done: success");
    for (const state of ["failure", "error"]) {
      statusAnswer = async () => marks({ "ci-count": state });
      expect(await (await waiter()).book([count])).toMatchObject({
        notices: ["ci-count on 1a2b3c4 is done: " + state, "Nothing was booked."],
      });
    }
  });

  it("prefers even an unfinished check to a commit status and reads only for missing checks", async () => {
    const w = await waiter();
    statusAnswer = async () => marks({ "agent-tests abc": "failure", review: "pending" });
    run = running;
    await w.book([check]);
    expect(statuses).toHaveLength(0);
    await w.book([check, `widget@${sha}:review`]); await w.release();
    expect(statuses).toHaveLength(1);
    run = completed;
    await tick();
    expect(event(await w.read())).toBe("agent-tests abc on 1a2b3c4 is done: success");
  });

  it.each([403, 404])("still waits for a check that hasn't begun if the login may not read statuses (%i)", async status => {
    statusAnswer = async () => new Response(null, { status });
    const w = await waiter(), named = await waiter();
    expect(await w.book([check])).not.toHaveProperty("notices");
    await named.book([count]);
    await w.release(); await named.release();
    await tick(28);
    run = completed;
    await tick(30);
    expect(event(await w.read())).toBe("agent-tests abc on 1a2b3c4 is done: success");
    expect(event(await named.read())).toBe("GitHub doesn't show ci-count on 1a2b3c4 after 30 minutes");
  });

  it("shares one commit status page across three names and keeps each answer on 304", async () => {
    const names = [count, `acme/widget@${sha}:review`, `widget@${sha}:Review`];
    const jobs = [await waiter(), await waiter(), await waiter()];
    answer = async (_, r) => result(r.url.searchParams.get("check_name")!, [], { etag: '"checks"' });
    statusAnswer = async () => marks({ "ci-count": "pending", review: "pending" }, { etag: '"marks"' });
    for (const [i, w] of jobs.entries()) { await w.book([names[i]!]); await w.release(); }
    statuses = []; checks = [];
    answer = async () => new Response(null, { status: 304 });
    statusAnswer = async () => new Response(null, { status: 304 });
    await tick(28);
    expect(statuses).toHaveLength(1);
    expect(statuses[0]?.headers.get("if-none-match")).toBe('"marks"');
    expect(checks.map(r => r.headers.get("if-none-match"))).toEqual(Array(3).fill('"checks"'));
    await tick(30);
    expect(event(await jobs[2]!.read())).toBe("GitHub doesn't show Review on 1a2b3c4 after 30 minutes");
    expect(event(await jobs[0]!.read())).toBeUndefined();
    expect(event(await jobs[1]!.read())).toBeUndefined();
    statusAnswer = async () => marks({ "ci-count": "success", review: "error" });
    await tick(32);
    expect(statuses).toHaveLength(3);
    expect(event(await jobs[0]!.read())).toBe("ci-count on 1a2b3c4 is done: success");
    expect(event(await jobs[1]!.read())).toBe("review on 1a2b3c4 is done: error");
  });

  it("never calls an incomplete commit status page, an outage or a cold 304 a missing name", async () => {
    const w = await waiter();
    await w.book([count]); await w.release();
    statusAnswer = async () => Response.json({ total_count: 101,
      statuses: Array.from({ length: 100 }, (_, i) => ({ context: "other-" + i, state: "success" })) });
    await tick(32);
    expect(event(await w.read())).toBeUndefined();
    statusAnswer = async () => new Response(null, { status: 304 });
    await tick(34, peer);
    expect(event(await w.read())).toBeUndefined();
    statusAnswer = async () => new Response(null, { status: 503 });
    await tick(36);
    expect(event(await w.read())).toBeUndefined();
    statusAnswer = async () => marks({});
    await tick(38);
    expect(event(await w.read())).toBe("GitHub doesn't show ci-count on 1a2b3c4 after 30 minutes");
  });

  it("respects the shared REST reserve before and after the commit status request", async () => {
    const w = await waiter();
    const reserve = (minutes: number) => ({ "x-ratelimit-remaining": "2999",
      "x-ratelimit-reset": String(Math.floor((now + minutes * minute) / 1000)) });
    answer = async () => result("ci-count", [], reserve(10));
    await w.book([count]); await w.release();
    expect(statuses).toHaveLength(0);
    answer = undefined;
    statusAnswer = async () => marks({ "ci-count": "pending" }, reserve(20));
    await tick(10);
    expect(statuses).toHaveLength(1);
    await tick(12, peer);
    expect(checks).toHaveLength(2);
    statusAnswer = async () => marks({ "ci-count": "success" });
    await tick(20, peer);
    expect(event(await w.read())).toBe("ci-count on 1a2b3c4 is done: success");
  });

  it.each([[1, 10], [30, 10], [30, 24]])("leaves room during thirty bookings by %i agents on a pool of %i", async (agentCount, pool) => {
    const workers = Array.from({ length: agentCount }, () => randomUUID());
    await db.insert(agents).values(workers.map(id => ({ id, companyId, name: id, adapterType: "paperclip_runner", status: "idle" })));
    const client = createDb(database.connectionString, { maxConnections: pool });
    const jobs = await Promise.all(Array.from({ length: 30 }, (_, i) => waiter(workers[i % agentCount], client)));
    function gate() {
      let resolve!: () => void;
      const promise = new Promise<void>(done => { resolve = done; });
      return { resolve, promise };
    }
    const looking = gate(), twenty = gate(), release = gate();
    let booked = 0;
    answer = async signal => {
      looking.resolve();
      await Promise.race([release.promise, stall(signal)]);
      return result("ci-count", []);
    };
    const start = performance.now();
    const all = Promise.all(jobs.map(async w => {
      await w.book([count]);
      if (++booked === 20) twenty.resolve();
    }));
    try {
      // At least twenty bookings and an unrelated transaction finish while
      // GitHub hasn't answered even the first request. Don't rely on sleeps.
      await Promise.race([Promise.all([looking.promise, twenty.promise]), all]);
      await client.transaction(tx => tx.execute(sql`select 1`));
      const elapsed = performance.now() - start;
      console.info("GitHub monitor: 30 bookings", { agentCount, pool, booked, elapsed, reads: checks.length });
      expect(elapsed).toBeLessThan(4_500);
      if (agentCount === 30) expect(checks.length).toBeGreaterThan(0);
    } finally {
      release.resolve();
      await all.finally(() => client.$client.end());
    }
    expect(checks.length).toBeLessThanOrEqual(10);
    for (const w of jobs) await w.release();
    statusAnswer = async () => marks({ "ci-count": "success" });
    statuses = [];
    await tick();
    expect(statuses).toHaveLength(1);
    for (const w of jobs) expect(event(await w.read())).toBe("ci-count on 1a2b3c4 is done: success");
  }, 45_000);

  it.each(["check", "commit status"])("shares one %s read per login, never its validator or answer with the other login", async kind => {
    const other = randomUUID(), shared = randomUUID();
    await db.insert(agents).values([other, shared].map(id => ({ id, companyId, name: id, adapterType: "paperclip_runner", status: "idle" })));
    const second = await install("acme", "999");
    await db.update(toolConnectionInstalls).set({ targetType: "agent", targetId: other }).where(eq(toolConnectionInstalls.connectionId, second));
    await db.update(toolConnectionInstalls).set({ targetType: "agent", targetId: agentId }).where(eq(toolConnectionInstalls.connectionId, connectionId));
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: shared });
    const a = await waiter(), b = await waiter(shared), c = await waiter(other);
    const secondLogin = (r: Request) => r.headers.get("authorization") === "Bearer fixture-other";
    const headers = (r: Request) => ({ etag: secondLogin(r) ? '"two"' : '"one"' });
    if (kind === "check") answer = async (_, r) => result("agent-tests abc", [running], headers(r));
    else statusAnswer = async (_, r) => marks({ "agent-tests abc": "pending" }, headers(r));
    for (const w of [a, b, c]) { await w.book([check]); await w.release(); }
    checks = []; statuses = [];
    if (kind === "check") answer = async (_, r) => secondLogin(r) ? new Response(null, { status: 304 }) : result("agent-tests abc", [completed]);
    else statusAnswer = async (_, r) => secondLogin(r) ? new Response(null, { status: 304 }) : marks({ "agent-tests abc": "success" });
    await tick();
    const reads = kind === "check" ? checks : statuses;
    expect(reads).toHaveLength(2);
    expect(reads.find(secondLogin)?.headers.get("if-none-match")).toBe('"two"');
    expect(reads.find(r => !secondLogin(r))?.headers.get("if-none-match")).toBe('"one"');
    expect(event(await a.read())).toContain("is done: success");
    expect(event(await b.read())).toBe(event(await a.read()));
    expect(event(await c.read())).toBeUndefined();
  });

  it("does not defer other names on the same task on a failed request with Retry-After", async () => {
    const w = await waiter();
    answer = async (_, { url }) => url.searchParams.get("check_name") === "broken"
      ? new Response(null, { status: 503, headers: { "retry-after": "600" } })
      : result("agent-tests abc", [running], { "x-ratelimit-remaining": "3000",
        "x-ratelimit-reset": String(Math.ceil((now + 10 * minute) / 1000)) });
    await w.book([`widget@${sha}:broken`, check]); await w.release();
    checks = []; answer = undefined; run = completed;
    await tick(2, peer);
    expect(checks.map(r => r.url.searchParams.get("check_name"))).toEqual(["agent-tests abc"]);
    expect(event(await w.read())).toContain("is done: success");
  });

  it("rechecks the grant after a conditional read, before using the cached absence", async () => {
    const w = await waiter();
    answer = async () => result("agent-tests abc", [], { etag: '"first"' });
    await w.book([check]); await w.release();
    answer = async () => {
      await peer.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.connectionId, connectionId));
      return new Response(null, { status: 304 });
    };
    await tick(32);
    expect(checks.at(-1)?.headers.get("if-none-match")).toBe('"first"');
    expect(event(await w.read())).toBeUndefined();
  });

  it("reserves the last 3,000 requests for the login across bookings and servers, but still reads pulls", async () => {
    const other = randomUUID();
    await db.insert(agents).values({ id: other, companyId, name: other, adapterType: "paperclip_runner", status: "idle" });
    const first = await waiter(), second = await waiter(other);
    answer = async () => result("agent-tests abc", [running], {
      "x-ratelimit-remaining": "2999", "x-ratelimit-reset": String(Math.floor((now + 10 * minute) / 1000)),
    });
    await first.book([check]); await first.release();
    answer = undefined;
    await second.book([check, "widget#7"]); await second.release();
    pulls.set(7, "MERGED");
    await tick(2, peer);
    expect(event(await second.read())).toBe("widget#7 was merged");
    expect(checks).toHaveLength(1);
    run = completed;
    await tick(10, peer);
    expect(event(await first.read())).toContain("is done: success");
    expect(checks).toHaveLength(2);
  });

  it("omits completed names, reports an unreadable repository without probing it, and replays without a request", async () => {
    const w = await waiter();
    const tool = w.authority.definitions().find(t => t.name === "set_task_monitor")!;
    expect(tool.inputSchema).toMatchObject({ properties: { monitor: { properties: { wakeWhen: { maxItems: 10 } } } } });
    expect(JSON.stringify(tool.inputSchema)).toContain("check or commit status");
    await expect(w.book(["widget@abc:job"])).rejects.toThrow();
    await expect(w.book(Array(11).fill("widget#1"))).rejects.toThrow();
    expect(calls).toBe(0);
    pulls.set(1, "MERGED"); run = { status: "completed", conclusion: "failure" };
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
    pulls.set(4, "CLOSED"); run = { status: "completed", conclusion: "success" };
    requests = [];
    await Promise.all([tick(), tick(2, peer)]);
    await tick(4, peer);
    expect(requests.filter(r => r.includes("pullRequest"))).toHaveLength(1);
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
    expect(event(await w.read())).toBe("GitHub doesn't show agent-tests abc on 1a2b3c4 after 30 minutes");
  });

  it("keeps a seen check through a disappearance, then wakes on a failed conclusion", async () => {
    const w = await waiter();
    run = running;
    await w.book([check]); await w.release();
    run = null;
    await tick(32);
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    run = { status: "completed", conclusion: "failure" };
    await tick(34);
    expect(event(await w.read())).toBe("agent-tests abc on 1a2b3c4 is done: failure");
  });

  it("books on a stalled lookup within five seconds, then survives a failed read", async () => {
    const w = await waiter();
    answer = stall;
    const start = performance.now();
    await w.book(["widget#4"]);
    expect(performance.now() - start).toBeLessThan(5_000);
    await w.release();
    answer = async () => new Response(null, { status: 503 });
    await tick();
    expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    answer = undefined; pulls.set(4, "MERGED");
    await tick(4, peer);
    expect(event(await w.read())).toBe("widget#4 was merged");
  }, 15_000);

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

  describe("signed pull request deliveries", () => {
    let chat: ReturnType<typeof chatChannelService>;
    let secret: string, publicId: string;
    const coordinators: ReturnType<typeof createDeliveryWorkCoordinator>[] = [];
    const errors: unknown[] = [];
    const slot = () => now + 100;

    beforeEach(async () => {
      secret = randomUUID();
      publicId = randomUUID();
      const signing = await secretService(db).create(companyId, { name: randomUUID(), provider: "local_encrypted", value: secret });
      const [app] = await db.insert(toolApplications).values({ companyId, name: "Reviews", type: "chat" }).returning();
      const [channel] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id, name: "Reviews",
        uid: randomUUID(), transport: "chat_sdk", connectionPurpose: "channel",
        credentialSecretRefs: [{ secretId: signing.id, configPath: "credentials.webhookSecret" }] }).returning();
      await db.insert(companySecretBindings).values({ companyId, secretId: signing.id, targetType: "tool_connection",
        targetId: channel!.id, configPath: "credentials.webhookSecret", versionSelector: "latest", required: true });
      const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: channel!.id,
        assignedAgentId: agentId, publicId, provider: "github", status: "active" }).returning();
      await db.insert(chatEndpointResources).values({ companyId, endpointId: endpoint!.id,
        type: "repository", providerResourceId: "acme/widget", label: "Acme/Widget", enabled: true });
      // Stop at the durable receipt. Chat processing is independent of the watch.
      chat = chatChannelService(db, { heartbeat: heartbeatService(db), deferWebhookProcessing: true, scheduleDeferredWork() {} });
    });

    afterEach(async () => {
      for (const coordinator of coordinators.splice(0)) await coordinator.stop();
      await chat.shutdown();
      expect(errors.splice(0)).toEqual([]);
    });

    function deliver({ delivery = randomUUID(), action = "closed", number = 7, key = secret, type = "pull_request" } = {}) {
      const body = JSON.stringify({ action, number, repository: { id: 42, full_name: "Acme/Widget" },
        pull_request: { number, merged: false } });
      return chat.handleWebhook(publicId, "github", new Request("https://example.test/hook", { method: "POST", body,
        headers: { "content-type": "application/json", "x-github-event": type, "x-github-delivery": delivery,
          "x-hub-signature-256": "sha256=" + createHmac("sha256", key).update(body).digest("hex") } }));
    }

    function server(owner = db) {
      const work = createDeliveryWorkCoordinator({ owner, crossProcessQueues: true, canRun: () => true, onError: error => errors.push(error) });
      coordinators.push(work);
      return work;
    }

    it("wakes the agent within seconds of a signed close just after a look, using the agent's answer", async () => {
      const w = await waiter();
      await w.book(["WiDgEt#7"]);
      await w.release();
      const worker = await startMonitorWorker(db);
      const disconnect = [db, peer].map(owner => enableRegisteredDatabaseWorkNotifications(owner, () => "controller"));
      const listener = await db.$client.listen(DATABASE_WORK_CHANNEL, payload => {
        for (const owner of [db, peer]) receiveDatabaseWorkNotification(owner, payload);
      });
      let remoteSignals = 0;
      const stop = subscribeDeliveryWork(peer, DELIVERY_QUEUES.githubMonitors, () => { remoteSignals++; });
      try {
        const userId = randomUUID();
        await db.insert(authUsers).values({ id: userId, name: "Owner", email: userId + "@example.test", createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
        await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
        await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", worker.worker], cwd: process.cwd() },
          runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }).where(eq(agents.id, agentId));
        const scheduler = heartbeatService(db);
        const work = server();
        vi.setSystemTime(slot());
        await registerGitHubWatches(db, work, () => true, new AbortController().signal).ready;
        expect(requests).toHaveLength(2); // booking and the shared look
        expect(work.nextWakeAt()).toBe(slot() + 120_000);
        await registerGitHubWatches(peer, server(peer), () => true, new AbortController().signal).ready;
        const routines = routineService(db);
        const scheduled = registerScheduledWork(work, {
          canRun: () => true, retryMs: 30_000,
          tickIssueMonitors: () => scheduler.tickIssueMonitors(new Date()),
          nextIssueMonitorAt: () => scheduler.nextIssueMonitorAt(),
          tickAgentTimers: () => scheduler.tickAgentTimers(new Date()),
          nextAgentTimerAt: () => scheduler.nextAgentTimerAt(),
          tickRoutines: () => routines.tickScheduledTriggers(new Date()),
          nextRoutineRunAt: () => routines.nextScheduledTriggerAt(),
        });
        await scheduled.monitors.ready;
        vi.setSystemTime(slot() + 1_000);
        pulls.set(7, "MERGED"); // The delivery itself says not merged.
        const delivery = randomUUID();
        expect((await deliver({ delivery })).status).toBe(202);
        expect((await deliver({ delivery })).status).toBe(202);
        await expect.poll(async () => (await w.read()).status, { timeout: 5_000 }).toBe("done");
        await scheduler.drainActiveRunExecutions();
        expect(remoteSignals).toBe(1);
        expect(requests).toHaveLength(3);
        const wakes = await db.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_monitor_due")));
        expect(wakes).toHaveLength(1);
        expect(wakes[0]?.payload).toMatchObject({ monitorEvent: "WiDgEt#7 was merged", monitorBookedFor: w.date.toISOString() });
      } finally {
        stop();
        await listener.unlisten();
        for (const close of disconnect) close();
        worker.close();
      }
    }, 20_000);

    it("only advances exact names in the receiving company, and leaves agent access and task holds in force", async () => {
      const short = await waiter(), full = await waiter(), other = await waiter(), held = await waiter();
      for (const [w, name] of [[short, "widget#7"], [full, "ACME/WiDgEt#7"], [other, "widget#70"], [held, "widget#7"]] as const) {
        await w.book([name]); await w.release();
      }
      await db.insert(issueTreeHolds).values({ companyId, rootIssueId: held.issueId, mode: "pause", status: "active" });
      const foreign = randomUUID();
      await db.insert(companies).values({ id: foreign, name: "Other", issuePrefix: "F" + foreign.slice(0, 7) });
      const timer = await short.read();
      const [copy] = await db.insert(issues).values({ companyId: foreign, title: "Other", status: "in_progress",
        executionPolicy: timer.executionPolicy, executionState: timer.executionState, monitorNextCheckAt: short.date }).returning();
      const pollAt = (row: typeof issues.$inferSelect) => (row.executionState?.monitor as IssueExecutionMonitorState).github!.nextPollAt;
      const before = calls;
      expect((await deliver({ key: randomUUID() })).status).toBe(401);
      expect((await deliver({ type: "issues" })).status).toBe(202);
      expect((await deliver({ action: "opened" })).status).toBe(202);
      expect((await deliver({ number: 77 })).status).toBe(202);
      expect(pollAt(await short.read())).toBe(slot());
      const delivery = randomUUID();
      expect((await deliver({ delivery })).status).toBe(202);
      expect(calls).toBe(before); // No worker yet. Ingress never asked GitHub.
      expect(pollAt(await short.read())).toBe(now);
      expect(pollAt(await full.read())).toBe(now);
      expect(pollAt(await other.read())).toBe(slot());
      expect(pollAt((await db.select().from(issues).where(eq(issues.id, copy!.id)))[0]!)).toBe(slot());

      requests = [];
      const work = server();
      await registerGitHubWatches(db, work, () => true, new AbortController().signal).ready;
      expect(requests).toHaveLength(1);
      expect(event(await short.read())).toBeUndefined(); // GitHub still says open.
      expect((await deliver({ delivery })).status).toBe(202);
      expect(pollAt(await short.read())).toBe(slot()); // no re-arm on replay
      pulls.set(7, "CLOSED");
      expect((await deliver()).status).toBe(202);
      await expect.poll(async () => event(await full.read())).toBe("ACME/WiDgEt#7 was closed");
      await expect.poll(async () => event(await short.read())).toBe("widget#7 was closed");
      expect((await held.read()).monitorNextCheckAt).toEqual(held.date);
      expect((await other.read()).monitorNextCheckAt).toEqual(other.date);
    });

    it("does not wake on a signed close after the waiting agent loses access", async () => {
      const w = await waiter();
      await w.book(["widget#7"]); await w.release();
      await db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.connectionId, connectionId));
      pulls.set(7, "MERGED");
      const before = calls;
      expect((await deliver()).status).toBe(202);
      await registerGitHubWatches(db, server(), () => true, new AbortController().signal).ready;
      expect(calls).toBe(before);
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    });

    it("takes another look when the delivery commits during a running look on the same server", async () => {
      const w = await waiter();
      await w.book(["widget#7"]); await w.release();
      vi.setSystemTime(slot());
      let accepted = 0;
      answer = async () => {
        answer = undefined;
        pulls.set(7, "CLOSED");
        accepted = (await deliver()).status;
        return Response.json({ data: { w0: { pullRequest: { state: "OPEN" } } } });
      };
      await registerGitHubWatches(db, server(), () => true, new AbortController().signal).ready;
      expect(accepted).toBe(202);
      await expect.poll(async () => event(await w.read())).toBe("widget#7 was closed");
      expect(requests).toHaveLength(3);
    });

    it("rejects a stale reply even when another server has reserved the very same slot", async () => {
      const w = await waiter();
      await w.book(["widget#7"]); await w.release();
      vi.setSystemTime(slot());
      let reply!: (value: Response) => void;
      answer = () => new Promise<Response>(resolve => { reply = resolve; });
      const first = registerGitHubWatches(peer, server(peer), () => true, new AbortController().signal);
      try {
        await expect.poll(() => requests.length).toBe(2);
        answer = undefined;
        await registerGitHubWatches(db, server(), () => true, new AbortController().signal).ready;
        expect((await deliver()).status).toBe(202);
        await expect.poll(() => requests.length).toBe(3); // the second server reads OPEN
      } finally {
        reply?.(Response.json({ data: { w0: { pullRequest: { state: "CLOSED" } } } }));
        await first.ready;
      }
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
      pulls.set(7, "MERGED");
      await tick(4);
      expect(event(await w.read())).toBe("widget#7 was merged");
    });

    it("keeps the signed receipt and the fallback look when the optional update fails", async () => {
      const w = await waiter();
      await w.book(["widget#7"]); await w.release();
      const delivery = randomUUID();
      await refuseWrite(w.issueId, async () => {
        expect((await deliver({ delivery })).status).toBe(202);
      }, "claim");
      const [receipt] = await db.select().from(chatActions)
        .where(eq(chatActions.providerActionId, "github_webhook_ingress:" + delivery));
      expect(receipt?.status).toBe("received");
      pulls.set(7, "MERGED");
      const work = server();
      await registerGitHubWatches(db, work, () => true, new AbortController().signal).ready;
      expect(work.nextWakeAt()).toBe(slot());
      expect(event(await w.read())).toBeUndefined();
      vi.setSystemTime(slot());
      await expect.poll(async () => event(await w.read())).toBe("widget#7 was merged");
    });
  });

  it.each([true, false])("wakes the resting reader on every server for the next slot (immediate lookup: %s)", async immediate => {
    type Work = { run: (signal: AbortSignal) => Promise<unknown>; nextRunAt: () => number | null };
    const server = (own: typeof db) => {
      let work!: Work;
      registerGitHubWatches(own, { register: (_queue: string, task: Work) => {
        work = task;
        return { wake() {}, ready: Promise.resolve() };
      } } as never, () => true, new AbortController().signal);
      return { get at() { return work.nextRunAt(); }, run: () => work.run(new AbortController().signal) };
    };
    const first = server(db), second = server(peer);
    // An active turn, a stopped task and a past date need no look; only a booked watch does.
    await db.update(issues).set({ monitorNextCheckAt: null });
    await first.run(); await second.run();
    expect([first.at, second.at]).toEqual([null, null]);

    let wakes = 0;
    // A one-connection pool has room for the booking, but not an immediate look.
    const client = immediate ? db : createDb(database.connectionString, { maxConnections: 1 });
    const stop = subscribeDeliveryWork(client, DELIVERY_QUEUES.githubMonitors, () => { wakes++; });
    const task = await waiter(agentId, client);
    try {
      await task.authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
        idempotencyKey: randomUUID(), monitor: { nextCheckAt: task.date.toISOString(), notes: "Only a date." } } });
      expect(wakes).toBe(0);
      const start = performance.now();
      await task.book(["acme/widget#7"]);
      if (!immediate) expect(performance.now() - start).toBeLessThan(4_500);
      expect(wakes).toBe(1);
      expect(requests).toHaveLength(immediate ? 1 : 0);
      if (!immediate) expect(calls).toBe(0);
    } finally {
      stop();
      if (!immediate) await client.$client.end();
    }

    // The turn still runs: nothing is due, but the clock is set for when it ends.
    const slot = Math.floor(now / (2 * minute)) * 2 * minute + 2 * minute, before = calls;
    await first.run(); await second.run();
    expect([first.at, second.at]).toEqual([slot, slot]);
    expect(calls).toBe(before);

    await task.release();
    pulls.set(7, "MERGED");
    vi.setSystemTime(slot);
    await first.run();
    expect((await task.read()).monitorNextCheckAt!.getTime()).toBeLessThanOrEqual(slot);
    await second.run();
    expect([first.at, second.at]).toEqual([null, null]);
  });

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

  it("books with a signed-in GitHub account without waiting for the lock it holds itself", async () => {
    const secret = await secretService(db).create(companyId, { name: randomUUID(), provider: "local_encrypted", value: "fixture-acme" });
    await db.update(toolConnections).set({ credentialPolicy: "per_agent", config: { sourceTemplateKey: "github", connectionMethodKey: "oauth" } })
      .where(eq(toolConnections.id, connectionId));
    await db.update(connectionGrants).set({ kind: "agent", subjectAgentId: agentId, isDefault: false,
      providerTenant: { github: { userId: "1", login: "worker", installationCount: 1, repositoryCount: 1 } } as never,
      credentialSecretRefs: [{ secretId: secret.id, configPath: "oauth.access_token" }],
    }).where(eq(connectionGrants.connectionId, connectionId));
    const w = await waiter();
    pulls.set(1, "MERGED");
    const start = performance.now();
    const receipt = await w.book(["acme/widget#1", "acme/widget#2"]);
    expect(performance.now() - start).toBeLessThan(3_000);
    expect(JSON.stringify(receipt)).toContain("widget#1 was merged");
    await w.release(); pulls.set(2, "MERGED"); await tick();
    expect(event(await w.read())).toBe("acme/widget#2 was merged");
  }, 30_000);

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
    for (const count of [100, 1]) {
      answer = async () => Response.json({ total_count: 101,
        check_runs: Array.from({ length: count }, () => ({ name: "agent-tests abc", ...completed })) });
      await tick(count === 100 ? 32 : 34);
      expect((await w.read()).monitorNextCheckAt).toEqual(w.date);
    }
    answer = undefined; run = { status: "completed", conclusion: "success" };
    await tick(36);
    expect(event(await w.read())).toBe("agent-tests abc on 1a2b3c4 is done: success");
  });

  it("asks for 40 checks on distinct commits in questions GitHub answers, once per pass for the full hour", async () => {
    run = running;
    for (let i = 0; i < 4; i++) {
      const w = await waiter();
      await w.book(Array.from({ length: 10 }, (_, j) =>
        "widget@" + (i * 10 + j + 1).toString(16).padStart(40, "0") + ":agent-tests abc"));
      await w.release();
    }
    const bookingCalls = calls;
    checks = [];
    answer = async (_, { headers }) => headers.get("if-none-match") === '"busy"'
      ? new Response(null, { status: 304 })
      : result("agent-tests abc", [running], { etag: '"busy"' });
    for (let i = 1; i <= 30; i++) await tick(i * 2);
    expect(calls - bookingCalls).toBe(30 * 40);
    expect(checks.filter(r => r.headers.get("if-none-match") === '"busy"')).toHaveLength(29 * 40);
    console.info("GitHub monitor: 40 checks, one hour", { total: calls, bookingCalls, queries: requests.length });
  }, 60_000);

  it("wakes all four monitors when the 40 checks finish", async () => {
    run = running;
    const all = [];
    for (let i = 0; i < 4; i++) {
      const w = await waiter();
      await w.book(Array.from({ length: 10 }, (_, j) =>
        "widget@" + (i * 10 + j + 1).toString(16).padStart(40, "0") + ":agent-tests abc"));
      await w.release();
      all.push(w);
    }
    run = completed;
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
