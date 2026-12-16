import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, dedicatedDbConnectionStats, issues, routineRuns } from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { routineService } from "../services/routines.ts";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres routine webhook burst tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

// A webhook service can call one routine's public trigger several times at once. The routine
// row is locked for the whole dispatch while the issue is created and the agent is woken on
// other connections. When the callers outnumber the connection pool, every connection is held
// by a caller waiting for that row lock and the lock holder can never get the connection it
// needs, so the API stops answering until restart. Waiting for the lock on a dedicated
// connection ends that, but its pool must stay small too: it admits every waiter past its limit
// once the wait ends, so a big slow burst would open as many database sessions as it has callers.
describeEmbeddedPostgres("routine webhook bursts on a small connection pool", () => {
  const POOL_SIZE = 3;
  const BURST_SIZE = 12;
  const MAIN_POOL_PROBE_LIMIT_MS = 2_000;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;

  const originalPaperclipApiUrl = process.env.PAPERCLIP_API_URL;

  beforeAll(async () => {
    process.env.PAPERCLIP_API_URL = "http://localhost:3100";
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-routine-webhook-burst-");
    db = createDb(tempDb.connectionString, { maxConnections: POOL_SIZE });
  }, 30_000);

  afterAll(async () => {
    if (originalPaperclipApiUrl === undefined) delete process.env.PAPERCLIP_API_URL;
    else process.env.PAPERCLIP_API_URL = originalPaperclipApiUrl;
    await db?.$client.end({ timeout: 2 });
    await tempDb?.cleanup();
  });

  it("serves a burst of fires of one always_enqueue routine while the main pool and the dedicated pool stay usable", async () => {
    const companyId = randomUUID();
    const agentId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Paperclip",
      issuePrefix: `B${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      defaultResponsibleUserId: randomUUID(),
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Webhook agent",
      role: "engineer",
      status: "active",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    // The wakeup uses the pool like the real one does, without starting a run in the background.
    const svc = routineService(db, {
      heartbeat: {
        wakeup: async () => {
          await db.execute(sql`select 1`);
          return null;
        },
      },
    });
    const routine = await svc.create(
      companyId,
      {
        projectId: null,
        goalId: null,
        parentIssueId: null,
        title: "Webhook burst",
        description: "Fired by a service that sends its events in parallel",
        assigneeAgentId: agentId,
        priority: "medium",
        status: "active",
        concurrencyPolicy: "always_enqueue",
        catchUpPolicy: "skip_missed",
        variables: [],
      },
      {},
    );
    const { trigger } = await svc.createTrigger(
      routine.id,
      { kind: "webhook", enabled: true, signingMode: "none", replayWindowSec: 300 },
      { userId: "board-user" },
    );

    // While the fires are in flight, the main pool must still answer: this is what the API needs.
    let burstDone = false;
    let slowestProbeMs = 0;
    let stalledProbes = 0;
    const probes = (async () => {
      while (!burstDone) {
        const startedAt = Date.now();
        const answered = await Promise.race([
          db.execute(sql`select 1`).then(() => true),
          new Promise<false>((resolve) => setTimeout(() => resolve(false), MAIN_POOL_PROBE_LIMIT_MS)),
        ]);
        if (!answered) stalledProbes += 1;
        slowestProbeMs = Math.max(slowestProbeMs, Date.now() - startedAt);
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
    })();

    let timer: ReturnType<typeof setTimeout> | undefined;
    const hung = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`${BURST_SIZE} concurrent fires did not finish within 30 s`)), 30_000);
    });
    try {
      const results = await Promise.race([
        Promise.all(
          Array.from({ length: BURST_SIZE }, (_, index) =>
            svc.firePublicTrigger(trigger.publicId!, {
              idempotencyKey: `burst-${index}-${randomUUID()}`,
              payload: { index },
            }),
          ),
        ),
        hung,
      ]);
      expect(results).toHaveLength(BURST_SIZE);
    } finally {
      clearTimeout(timer);
      burstDone = true;
      await probes;
    }

    expect(stalledProbes).toBe(0);
    expect(slowestProbeMs).toBeLessThan(MAIN_POOL_PROBE_LIMIT_MS);
    const dedicated = dedicatedDbConnectionStats(db);
    expect(dedicated).not.toBeNull();
    expect(dedicated!.peakInUse).toBeGreaterThan(0);
    expect(dedicated!.peakInUse).toBeLessThanOrEqual(4);
    expect(dedicated!.overLimit).toBe(0);

    const runs = await db.select().from(routineRuns).where(eq(routineRuns.routineId, routine.id));
    expect(runs.map((run) => run.status)).toEqual(Array(BURST_SIZE).fill("issue_created"));
    const created = await db.select({ id: issues.id }).from(issues).where(eq(issues.originId, routine.id));
    expect(created).toHaveLength(BURST_SIZE);
  }, 90_000);
});
