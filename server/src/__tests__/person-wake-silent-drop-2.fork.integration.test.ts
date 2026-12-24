import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  companies,
  createDb,
  issueComments,
  issues,
} from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { truncateTablesWithDeadlockRetry } from "./helpers/truncate-with-deadlock-retry.js";
import { companyService } from "../services/companies.ts";
import { emergencyResumeCompany, emergencyStopCompany } from "../services/company-emergency-stop.ts";
import { AGENT_TERMINATED_STOP_REASON, COMPANY_ARCHIVED_STOP_REASON } from "../services/governance-pause-stop.ts";
import { heartbeatService } from "../services/heartbeat.ts";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres person-wake silent-drop row 4-6 tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

const LIVE_WAKE_STATUSES = new Set(["queued", "deferred_issue_execution"]);

describeEmbeddedPostgres("person comment wakes survive termination, archive and Emergency STOP (map rows 4-6)", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("person-wake-silent-drop-2-");
    db = createDb(tempDb.connectionString);
  }, 60_000);

  afterEach(async () => {
    await truncateTablesWithDeadlockRetry(
      db,
      `
        TRUNCATE TABLE
          "issue_comments",
          "issues",
          "agent_wakeup_requests",
          "agents",
          "companies"
        RESTART IDENTITY CASCADE
      `,
      { attempts: 10, delayMs: () => 100 },
    );
  });

  afterAll(async () => {
    await tempDb?.cleanup();
  });

  async function seedPersonWake(input: {
    wakeStatus: "queued" | "deferred_issue_execution";
    reason: string;
  }) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const commentId = randomUUID();
    const wakeId = randomUUID();
    const userId = "person-1";
    const prefix = `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;

    await db.insert(companies).values({
      id: companyId,
      name: "Silent drop proof",
      issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Assignee",
      role: "engineer",
      status: "idle",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {},
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "A person's comment waits for the agent",
      status: "todo",
      priority: "medium",
      assigneeAgentId: agentId,
      issueNumber: 1,
      identifier: `${prefix}-1`,
    });
    await db.insert(issueComments).values({
      id: commentId,
      companyId,
      issueId,
      body: "Please pick this up when the agent can run again.",
      authorType: "user",
      authorUserId: userId,
    });
    await db.insert(agentWakeupRequests).values({
      id: wakeId,
      companyId,
      agentId,
      source: "on_demand",
      triggerDetail: "manual",
      reason: input.reason,
      status: input.wakeStatus,
      requestedByActorType: "user",
      requestedByActorId: userId,
      payload: {
        issueId,
        _paperclipWakeContext: { issueId, wakeCommentIds: [commentId] },
      },
    });
    return { companyId, agentId, issueId, commentId, wakeId, userId };
  }

  async function readWake(wakeId: string) {
    return db
      .select()
      .from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, wakeId))
      .then((rows) => rows[0]!);
  }

  function carriesComment(row: typeof agentWakeupRequests.$inferSelect, commentId: string) {
    const payload = row.payload as
      | { _paperclipWakeContext?: { wakeCommentIds?: unknown } }
      | null
      | undefined;
    const ids = payload?._paperclipWakeContext?.wakeCommentIds;
    return Array.isArray(ids) && ids.includes(commentId);
  }

  /** The person's comment wake is still held or has been re-queued, not silently cancelled. */
  async function expectPersonWakeStillOwed(
    seed: { companyId: string; agentId: string; commentId: string; wakeId: string },
    context: string,
  ) {
    const seeded = await readWake(seed.wakeId);
    const wakes = await db
      .select()
      .from(agentWakeupRequests)
      .where(and(
        eq(agentWakeupRequests.companyId, seed.companyId),
        eq(agentWakeupRequests.agentId, seed.agentId),
      ));
    const owed = wakes.filter((wake) =>
      LIVE_WAKE_STATUSES.has(wake.status)
      && wake.finishedAt === null
      && carriesComment(wake, seed.commentId)
    );
    expect(
      owed.length,
      `${context}: person wake was dropped: seeded status=${seeded.status} error=${seeded.error ?? "none"}`,
    ).toBeGreaterThan(0);
  }

  /** The wake stays cancelled with its reason, and the task carries one system comment saying it was not delivered. */
  async function expectPersonWakeCancelledWithNotice(
    seed: { issueId: string; wakeId: string },
    reason: string,
    context: string,
  ) {
    const seeded = await readWake(seed.wakeId);
    expect(seeded.status, `${context}: wake status`).toBe("cancelled");
    expect(seeded.error, `${context}: wake error`).toBe(reason);
    expect(seeded.finishedAt, `${context}: wake finishedAt`).not.toBeNull();
    const notices = await db
      .select()
      .from(issueComments)
      .where(and(
        eq(issueComments.issueId, seed.issueId),
        eq(issueComments.authorType, "system"),
      ));
    expect(notices, `${context}: system notice count`).toHaveLength(1);
    expect(notices[0]!.body, `${context}: notice body`).toContain("not delivered");
    expect(notices[0]!.body, `${context}: notice reason`).toContain(reason);
  }

  it("row 4: terminating an agent does not silently cancel a person's queued comment wake", async () => {
    const seed = await seedPersonWake({
      wakeStatus: "queued",
      reason: "issue_commented",
    });

    await heartbeatService(db).cancelInvocationsForAgents(
      [seed.agentId],
      AGENT_TERMINATED_STOP_REASON,
    );

    await expectPersonWakeCancelledWithNotice(seed, AGENT_TERMINATED_STOP_REASON, "agent termination");
  });

  it("row 5: archiving a company does not silently cancel a person's queued comment wake", async () => {
    const seed = await seedPersonWake({
      wakeStatus: "queued",
      reason: "issue_commented",
    });

    await companyService(db).archive(seed.companyId, {
      actorType: "user",
      actorId: seed.userId,
    });

    await expectPersonWakeCancelledWithNotice(seed, COMPANY_ARCHIVED_STOP_REASON, "company archive");
  });

  it("row 6: Emergency STOP holds a person's queued comment wake and RESUME restores it", async () => {
    const seed = await seedPersonWake({
      wakeStatus: "queued",
      reason: "issue_commented",
    });
    const actor = { actorType: "user" as const, actorId: seed.userId };

    await emergencyStopCompany(db, seed.companyId, {
      reason: "row 6 proof",
      actor,
    });
    const afterStop = await readWake(seed.wakeId);

    await emergencyResumeCompany(db, seed.companyId, {
      reason: "row 6 proof resumed",
      actor,
    });
    const afterResume = await readWake(seed.wakeId);

    await expectPersonWakeStillOwed(
      seed,
      `Emergency STOP + RESUME (afterStop status=${afterStop.status} error=${afterStop.error ?? "none"}; afterResume status=${afterResume.status} error=${afterResume.error ?? "none"})`,
    );
  });
});
