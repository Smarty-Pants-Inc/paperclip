import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issues, routineRuns } from "@paperclipai/db";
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
// needs, so the API stops answering until restart.
describeEmbeddedPostgres("routine webhook bursts on a small connection pool", () => {
  const POOL_SIZE = 3;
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

  it("answers as many concurrent fires of one always_enqueue routine as the pool has connections", async () => {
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

    let timer: ReturnType<typeof setTimeout> | undefined;
    const hung = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`${POOL_SIZE} concurrent fires did not finish within 20 s`)), 20_000);
    });
    try {
      const results = await Promise.race([
        Promise.all(
          Array.from({ length: POOL_SIZE }, (_, index) =>
            svc.firePublicTrigger(trigger.publicId!, {
              idempotencyKey: `burst-${index}-${randomUUID()}`,
              payload: { index },
            }),
          ),
        ),
        hung,
      ]);
      expect(results).toHaveLength(POOL_SIZE);
    } finally {
      clearTimeout(timer);
    }

    const runs = await db.select().from(routineRuns).where(eq(routineRuns.routineId, routine.id));
    expect(runs.map((run) => run.status)).toEqual(Array(POOL_SIZE).fill("issue_created"));
    const created = await db.select({ id: issues.id }).from(issues).where(eq(issues.originId, routine.id));
    expect(created).toHaveLength(POOL_SIZE);
  }, 60_000);
});
