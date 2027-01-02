import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

type Writer = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Heartbeat = ReturnType<typeof heartbeatService>;

describe("claiming a queued run while another session edits it", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let writer: Db;
  let starts: string;
  const companyId = randomUUID();
  const userId = "task-owner";

  beforeAll(async () => {
    starts = mkdtempSync(join(tmpdir(), "queue-starts-"));
    database = await startEmbeddedPostgresTestDatabase("queued-run-locks-");
    db = createDb(database.connectionString, { maxConnections: 8 });
    writer = createDb(database.connectionString, { maxConnections: 1 });
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: "owner@example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Queue", issuePrefix: "QUE", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await writer?.$client.end();
    await db?.$client.end();
    await database?.cleanup();
    if (starts) rmSync(starts, { recursive: true, force: true });
  });

  async function queueRun(issueNumber: number) {
    const agentId = randomUUID(), issueId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Worker ${issueNumber}`, status: "idle",
      adapterType: "process", adapterConfig: { command: process.execPath, cwd: starts,
        args: ["-e", "require('node:fs').writeFileSync(require('node:path').join(process.argv[1], process.env.PAPERCLIP_RUN_ID), 'started')", starts] },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } });
    await db.insert(issues).values({ id: issueId, companyId, issueNumber, identifier: `QUE-${issueNumber}`,
      title: "Waiting task", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId });

    // A drain accepts the wake but leaves the first claim to resumeQueuedRuns, without a competing run.
    const heartbeat = heartbeatService(db);
    heartbeat.startTaskDrain();
    try {
      const wake = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_status_changed" } });
      expect(wake).toMatchObject({ status: "queued", startedAt: null });
      const runId = wake!.id;
      return { heartbeat, issueId, runId, started: () => existsSync(join(starts, runId)) };
    } finally {
      heartbeat.stopTaskDrain();
    }
  }

  // Observe which happens first, without using a slow pass as evidence of a lock. pg_locks is live even
  // inside the writer's transaction. Always release the writer before joining a blocked pass, including on failure.
  async function withWriter(check: (tx: Writer, resume: (service: Heartbeat) => Promise<"blocked" | "returned">) => Promise<void>) {
    let pass: Promise<void> | undefined;
    let service: Heartbeat | undefined;
    try {
      await writer.transaction(tx => check(tx, async heartbeat => {
        service = heartbeat;
        let settled = false;
        const done = () => { settled = true; };
        pass = heartbeat.resumeQueuedRuns();
        void pass.then(done, done);
        const deadline = performance.now() + 15_000;
        while (!settled) {
          const [waiter] = await tx.execute(sql`select pid from pg_locks
            where not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`);
          if (waiter) return "blocked";
          if (performance.now() >= deadline) throw new Error("Queue pass neither returned nor waited on the writer");
        }
        await pass;
        return "returned";
      }));
    } finally {
      await pass;
      await service?.drainActiveRunExecutions();
    }
  }

  async function markDenied(tx: Writer, runId: string) {
    await tx.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"interactionDeliveryDenied":true}'::jsonb`,
    }).where(eq(heartbeatRuns.id, runId));
  }

  async function expectRefused(run: Awaited<ReturnType<typeof queueRun>>) {
    expect(await run.heartbeat.getRun(run.runId)).toMatchObject({
      status: "cancelled", errorCode: "agent_interaction_delivery_denied", startedAt: null,
    });
    expect(run.started()).toBe(false);
  }

  it("honors a change committed after the queue loaded the run", async () => {
    const run = await queueRun(1);
    await withWriter(async (tx, resume) => {
      // The recheck takes the task lock after loading the run but before locking it.
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, run.issueId)).for("update");
      expect(await resume(run.heartbeat)).toBe("blocked");
      await markDenied(tx, run.runId);
    });
    await expectRefused(run);
  });

  it("waits for an uncommitted run edit and honors it on commit", async () => {
    const run = await queueRun(2);
    await withWriter(async (tx, resume) => {
      await markDenied(tx, run.runId);
      expect(await resume(run.heartbeat)).toBe("blocked");
    });
    await expectRefused(run);
  });

  it("leaves a busy run queued at the final claim and starts it on the next pass", async () => {
    const run = await queueRun(3);
    await withWriter(async (tx, resume) => {
      let held = false;
      const service = heartbeatService(db, { beforeChatControlRecoveryCheck: async ({ stage, runId }) => {
        if (stage !== "claim" || runId !== run.runId) return;
        const [row] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("update");
        held = row?.id === runId;
      } });
      expect(await resume(service)).toBe("returned");
      expect(held).toBe(true);
      expect(await service.getRun(run.runId)).toMatchObject({ status: "queued", startedAt: null });
      expect(run.started()).toBe(false);
    });
    await run.heartbeat.resumeQueuedRuns();
    await run.heartbeat.drainActiveRunExecutions();
    expect(await run.heartbeat.getRun(run.runId)).toMatchObject({ status: "succeeded" });
    expect(run.started()).toBe(true);
  });
});
