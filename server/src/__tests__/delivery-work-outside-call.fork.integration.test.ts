// Fork-only: a delivery queue's sweep belongs to no run API call. Real PostgreSQL with every migration, a real HTTP
// server with the real run call admission and request fence, the real delivery coordinator with one real queue
// (scheduled board posts), its real producer and its real sweep, and a TCP relay in front of the server's connections.
// The relay reads the PostgreSQL protocol, so it counts every statement really sent, and it can hold one statement.
// A sweep that a commit inside a fenced call wakes must cost what any other sweep costs, hold no lock on
// native_run_finalizations, and still do its work when that call's lease is released in this process.
import { createConnection, createServer, type Socket } from "node:net";
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import { afterEach, beforeEach, describe, expect, it, onTestFinished } from "vitest";
import { createDb, issueComments, nativeRunFinalizations, scheduledBoardPosts } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPaperclipHttpServer } from "../http/server.js";
import { idleAdmissionMiddleware, trackIdleRequestHandlers } from "../middleware/idle-admission.js";
import { currentControllerBootId, currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { createScheduledBoardPostsWorker, createSchedule } from "../services/headless-events-schedules-interactions.js";
import { bindNativeExecutionLease, markNativeExecutionLeaseReleased, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { createPostgresProtocolObserver } from "./helpers/maintenance/postgres-proxy.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// A hang guard, far above the milliseconds each wait normally takes: a wait that never ends fails with what it waited for.
const HANG_GUARD_MS = 15_000;
// The last statement of one sweep of this queue when nothing is due: it reads the next deadline.
const NEXT_DEADLINE = "MIN(next_run_at)";

// Wake a waiter each time something arrives; nobody sleeps or polls.
function arrivals() {
  const waiters = new Set<() => void>();
  return {
    fire() { for (const waiter of [...waiters]) waiter(); },
    until(condition: () => boolean, what: () => string) {
      return new Promise<void>((resolve, reject) => {
        const guard = AbortSignal.timeout(HANG_GUARD_MS);
        const stop = () => { waiters.delete(check); guard.removeEventListener("abort", expire); };
        const expire = () => { stop(); reject(new Error(`gave up waiting for ${what()}`)); };
        const check = () => { if (condition()) { stop(); resolve(); } };
        guard.addEventListener("abort", expire, { once: true });
        waiters.add(check);
        check();
      });
    },
  };
}

// A relay in front of the server's connections. It forwards every byte and records each statement the database
// receives. It can also hold the next statement that carries a given text: the database sees nothing of it, and nothing
// after it on that connection, until the hold is released.
async function startRelay(databaseUrl: string, seen: ReturnType<typeof arrivals>) {
  const upstream = new URL(databaseUrl);
  const sockets = new Set<Socket>();
  const statements: string[] = [];
  let holdNext: { marker: string; armed: PromiseWithResolvers<{ release: () => void }> } | undefined;
  const server = createServer(client => {
    const target = createConnection({ host: upstream.hostname, port: Number(upstream.port) || 5432 });
    const observer = createPostgresProtocolObserver(query => { statements.push(query.sql.trim()); seen.fire(); });
    const forward = (chunk: Buffer) => { observer.frontend(chunk); target.write(chunk); };
    let held: Buffer[] | undefined;
    const close = () => { client.destroy(); target.destroy(); };
    for (const socket of [client, target]) { sockets.add(socket); socket.on("error", close); socket.on("close", () => { sockets.delete(socket); close(); }); }
    // Only whole protocol messages go on: TCP may cut a statement anywhere, so the text to hold is looked for in a
    // complete message. The first message of a connection has no type byte.
    let unread = Buffer.alloc(0);
    let started = false;
    client.on("data", chunk => {
      unread = Buffer.concat([unread, chunk]);
      for (;;) {
        const type = started ? 1 : 0;
        if (unread.length < type + 4) return;
        const size = type + unread.readInt32BE(type);
        if (unread.length < size) return;
        const message = unread.subarray(0, size);
        unread = unread.subarray(size);
        started = true;
        if (held) held.push(message);
        else if (holdNext && message.includes(holdNext.marker)) {
          const buffered = held = [message];
          const { armed } = holdNext;
          holdNext = undefined;
          armed.resolve({ release() { held = undefined; for (const pending of buffered) forward(pending); } });
        } else forward(message);
      }
    });
    target.on("data", chunk => client.write(chunk));
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  const { port } = server.address() as { port: number };
  const url = new URL(databaseUrl);
  url.hostname = "127.0.0.1";
  url.port = String(port);
  url.searchParams.set("sslmode", "disable");
  return {
    url: url.toString(),
    statements,
    // Resolves with the release once a statement carrying the text has reached the relay and is held there.
    holdNextStatement(marker: string) {
      const armed = Promise.withResolvers<{ release: () => void }>();
      holdNext = { marker, armed };
      return armed.promise;
    },
    async stop() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>(resolve => server.close(() => resolve()));
    },
  };
}

describeEmbeddedPostgres("a delivery queue sweep woken by a commit inside a fenced run API call", () => {
  const fixture = nativeRestartFixture();
  let previousSecret: string | undefined;
  beforeEach(() => {
    previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  });
  afterEach(() => {
    if (previousSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousSecret;
  });

  // The coordinator with its one queue, and a native run whose API calls carry the real fence.
  async function scene(label: string) {
    const { companyId, agentId, temporary } = fixture.current;
    const direct = temporary.connectionString;
    const seen = arrivals();
    const relay = await startRelay(direct, seen);
    const db = createDb(relay.url);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); seen.fire(); } });

    // The run: its task, its lease row, and the lease this controller holds for it, as a native run has them.
    const { db: admin, runId, issueId } = await fixture.seedRun(label);
    const leaseOwner = `native-execution:${label}`;
    await admin.update(nativeRunFinalizations).set({ controllerBootId: currentControllerBootId(), controllerGeneration: 1,
      controllerHostHash: currentProcessSpaceHash(), controllerPid: 2_147_000_000, controllerProcessStartedAt: new Date(0),
      leaseOwner, leaseExpiresAt: new Date(Date.now() + 600_000),
    }).where(eq(nativeRunFinalizations.runId, runId));
    setNativeExecutionActive(runId, true);
    bindNativeExecutionLease({ runId, companyId, leaseOwner, controllerGeneration: 1 });

    const worker = coordinator.register(DELIVERY_QUEUES.scheduledBoardPosts, createScheduledBoardPostsWorker(db).deliveryTask);
    await worker.ready;

    // The queue's real producer: it saves a post for this run's task, and its commit wakes the queue.
    const message = `post of ${label}`;
    const schedule = (delay: string) => createSchedule(db, companyId,
      { companyId, companyName: "Delivery Co", companyPrefix: "DLV", agentIdentityPolicy: "strict_agent_keys", principalType: "agent",
        userId: null, agentId, agentName: null, agentRole: null, actorProfile: null, scopes: null, isInstanceAdmin: false,
        responsibleUserId: null },
      { target: issueId, message, in: delay, post: true });

    // One API route that writes to the queue inside the call, as a run's API calls do, and stays open until released.
    const committed = Promise.withResolvers<number>();
    const leave = Promise.withResolvers<void>();
    let afterCommit = () => {};
    let delay = "1h";
    const app = express();
    app.use(idleAdmissionMiddleware);
    app.post("/api/schedule-in-call", async (_req, res) => {
      try {
        await schedule(delay);
        // Nothing runs between the commit's wake and these two lines: the queue's timer has not fired yet.
        afterCommit();
        committed.resolve(relay.statements.length);
      } catch (error) { committed.reject(error); }
      await leave.promise;
      res.status(204).end();
    });
    trackIdleRequestHandlers(app);
    const server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as { port: number };
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId)!;

    onTestFinished(async () => {
      leave.resolve();
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
      setNativeExecutionActive(runId, false, companyId);
      await coordinator.stop();
      await db.$client.end({ timeout: 0 });
      await relay.stop();
    });
    return {
      relay, seen, errors, worker, schedule,
      // The run's API call: writes to the queue inside the call, then stays open until leaveCall. Resolves with the
      // number of statements sent up to the commit, so that everything after it is the sweep's.
      startCall(options: { delay: string; afterCommit?: () => void }) {
        delay = options.delay;
        afterCommit = options.afterCommit ?? afterCommit;
        const response = fetch(`http://127.0.0.1:${port}/api/schedule-in-call`, { method: "POST",
          headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": runId } });
        // The response only ends the call. A test that ends while the call is open does not wait for it.
        response.catch(() => undefined);
        return committed.promise.then(since => ({ since, response }));
      },
      leaveCall() { leave.resolve(); },
      // This controller gives up the run's lease (a stop, a takeover or a hand-over): every call of the run is aborted.
      releaseLease() { markNativeExecutionLeaseReleased({ companyId, runId }); },
      // One whole sweep from `since` on: wait for its last read, then for the worker to finish it.
      async sweepSince(since: number) {
        await seen.until(() => relay.statements.slice(since).some(statement => statement.includes(NEXT_DEADLINE)), () => "the sweep");
        await worker.stop();
        return relay.statements.slice(since);
      },
      // True when a second connection cannot take the run's lease row for update right now.
      async leaseRowIsLocked() {
        const probe = createDb(direct, { maxConnections: 1 });
        try {
          await probe.$client.begin(async tx => { await tx`select 1 from native_run_finalizations where run_id = ${runId} for update nowait`; });
          return false;
        } catch (error) {
          if ((error as { code?: string }).code === "55P03") return true;
          throw error;
        } finally { await probe.$client.end({ timeout: 0 }); }
      },
      // What the database holds of the posts: the comments written, and each saved post's state.
      async delivered() {
        const comments = await admin.select({ body: issueComments.body }).from(issueComments)
          .where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, message)));
        const posts = await admin.select({ status: scheduledBoardPosts.status, runCount: scheduledBoardPosts.runCount })
          .from(scheduledBoardPosts).where(eq(scheduledBoardPosts.issueId, issueId));
        return { comments: comments.length, posts };
      },
    };
  }

  const fenceStatement = (statement: string) => statement.includes("pg_stat_activity") || statement.includes("native_run_finalizations");

  it("sends the sweep's statements as any sweep's, with no fence probe and no lease row read", async () => {
    // The same sweep, woken by the same producer with no call anywhere.
    const plain = await scene("SWEEP-PLAIN");
    await plain.schedule("1h");
    const outside = plain.relay.statements.length;
    const unfenced = await plain.sweepSince(outside);

    const page = await scene("SWEEP-CALL");
    const { since } = await page.startCall({ delay: "1h" });
    const sweep = await page.sweepSince(since);
    page.leaveCall();
    console.info(`statements per sweep: woken outside any call ${unfenced.length}, woken inside a call ${sweep.length}`);
    expect(sweep.filter(fenceStatement)).toEqual([]);
    expect(sweep).toHaveLength(unfenced.length);
  }, 60_000);

  it("holds no lock on the call's lease row while the sweep reads", async () => {
    const page = await scene("SWEEP-LOCK");
    const held = page.relay.holdNextStatement(NEXT_DEADLINE);
    await page.startCall({ delay: "1h" });
    const read = await held;
    // The sweep's read is on its way, not yet delivered: a transaction around it would still hold its locks.
    const locked = await page.leaseRowIsLocked();
    read.release();
    page.leaveCall();
    expect(locked).toBe(false);
  }, 60_000);

  it("still delivers the post, once, after the call's lease is released and the call is aborted", async () => {
    const page = await scene("SWEEP-LOST");
    const { since, response } = await page.startCall({ delay: "0ms", afterCommit: () => page.releaseLease() });
    page.leaveCall();
    await response;
    const sweep = () => page.relay.statements.slice(since);
    // The sweep marks the post and commits. Nothing else wakes the queue in this test.
    await page.seen.until(() => {
      const marked = sweep().findIndex(statement => /^update "scheduled_board_posts"/i.test(statement));
      return marked >= 0 && sweep().slice(marked).some(statement => /^commit/i.test(statement));
    }, () => `the post to be delivered; sweep errors so far: ${page.errors.map(String).join("; ") || "none"}`);
    await page.worker.stop();
    expect(await page.delivered()).toEqual({ comments: 1, posts: [{ status: "completed", runCount: 1 }] });
    expect(page.errors).toEqual([]);
  }, 60_000);
});
