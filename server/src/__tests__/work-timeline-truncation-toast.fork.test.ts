import { randomBytes, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  approvals,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  documents,
  documentRevisions,
  heartbeatRuns,
  issueApprovals,
  issueComments,
  issuePlanDecompositions,
  issueThreadInteractions,
  issues,
} from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { workTimelineService } from "../services/work-timeline.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("work timeline truncation reads heartbeat_runs TOAST without detoasting context_snapshot", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-work-timeline-toast-fork-");
    db = createDb(tempDb.connectionString);
  }, 20_000);

  afterEach(async () => {
    await db.delete(activityLog);
    await db.delete(issueComments);
    await db.delete(issueApprovals);
    await db.delete(approvals);
    await db.delete(heartbeatRuns);
    await db.delete(issuePlanDecompositions);
    await db.delete(issueThreadInteractions);
    await db.delete(issues);
    await db.delete(documentRevisions);
    await db.delete(documents);
    await db.delete(agentWakeupRequests);
    await db.delete(agents);
    await db.delete(companyMemberships);
    await db.delete(authUsers);
    await db.delete(companies);
  });

  afterAll(async () => {
    await tempDb?.cleanup();
  });

  it("touches zero heartbeat_runs context_snapshot TOAST blocks in the truncated read, measured by transaction-local counters", async () => {
    const companyId = randomUUID();
    const userId = "user-tpl";
    const agentId = randomUUID();
    const targetIssueId = randomUUID();
    const straddlingRunId = randomUUID();
    const targetNativeRunId = randomUUID();

    await db.insert(companies).values({
      id: companyId,
      name: "Toast Co TPL",
      issuePrefix: uniqueIssuePrefix("TPL"),
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(authUsers).values({
      id: userId,
      name: "Owner",
      email: "tpl@example.com",
      emailVerified: true,
      createdAt: new Date("2026-01-01T00:00:00Z"),
      updatedAt: new Date("2026-01-01T00:00:00Z"),
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "operator",
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Coder",
      role: "engineer",
      status: "active",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });

    const distractorIssueIds = Array.from({ length: 80 }, () => randomUUID());
    await db.insert(issues).values([
      {
        id: targetIssueId,
        companyId,
        title: "Target issue",
        status: "in_progress",
        priority: "medium",
        createdByUserId: userId,
        assigneeAgentId: agentId,
        createdAt: new Date("2026-03-04T20:00:00Z"),
        updatedAt: new Date("2026-03-04T20:00:00Z"),
      },
      ...distractorIssueIds.map((id, idx) => ({
        id,
        companyId,
        title: `Distractor issue ${idx}`,
        status: "in_progress",
        priority: "medium",
        createdByUserId: userId,
        assigneeAgentId: agentId,
        createdAt: new Date(Date.parse("2026-03-04T01:00:00Z") + idx * 60_000),
        updatedAt: new Date(Date.parse("2026-03-04T01:00:00Z") + idx * 60_000),
      })),
    ]);

    const largeContext = { blob: randomBytes(16384).toString("hex") };
    const distractorRuns = Array.from({ length: 240 }, (_, idx) => {
      const distId = distractorIssueIds[idx % distractorIssueIds.length]!;
      const mode = idx % 10;
      return {
        id: randomUUID(),
        companyId,
        agentId,
        scopeKind: mode >= 7 ? ("company" as const) : ("issue" as const),
        nativeIssueId: mode < 4 ? distId : null,
        issueId: mode < 7 ? distId : null,
        status: "succeeded",
        invocationSource: "issue_assigned",
        startedAt: new Date(Date.parse("2026-03-04T02:00:00Z") + idx * 10_000),
        finishedAt: new Date(Date.parse("2026-03-04T02:30:00Z") + idx * 10_000),
        createdAt: new Date(Date.parse("2026-03-04T02:00:00Z") + idx * 10_000),
        updatedAt: new Date(Date.parse("2026-03-04T02:30:00Z") + idx * 10_000),
        contextSnapshot: mode >= 7 ? { issueId: distId } : largeContext,
      };
    });

    const distractorUnfinishedRuns = Array.from({ length: 120 }, (_, idx) => {
      const distId = distractorIssueIds[idx % distractorIssueIds.length]!;
      const isLegacy = idx % 3 === 0;
      return {
        id: randomUUID(),
        companyId,
        agentId,
        scopeKind: isLegacy ? ("company" as const) : ("issue" as const),
        nativeIssueId: isLegacy ? null : distId,
        issueId: isLegacy ? null : distId,
        status: idx % 2 === 0 ? "running" : "failed",
        invocationSource: "issue_assigned",
        startedAt: new Date(Date.parse("2026-03-04T06:00:00Z") + idx * 10_000),
        finishedAt: null,
        createdAt: new Date(Date.parse("2026-03-04T06:00:00Z") + idx * 10_000),
        updatedAt: new Date(Date.parse("2026-03-04T06:00:00Z") + idx * 10_000),
        contextSnapshot: isLegacy ? { issueId: distId } : largeContext,
      };
    });

    await db.transaction(async (tx) => {
      await tx.insert(heartbeatRuns).values([
        ...distractorRuns,
        ...distractorUnfinishedRuns,
        {
          id: targetNativeRunId,
          companyId,
          agentId,
          scopeKind: "issue",
          nativeIssueId: targetIssueId,
          issueId: targetIssueId,
          status: "succeeded",
          invocationSource: "issue_assigned",
          startedAt: new Date("2026-03-04T10:00:00Z"),
          finishedAt: new Date("2026-03-04T10:15:00Z"),
          createdAt: new Date("2026-03-04T10:00:00Z"),
          updatedAt: new Date("2026-03-04T10:15:00Z"),
          contextSnapshot: largeContext,
        },
        {
          id: straddlingRunId,
          companyId,
          agentId,
          scopeKind: "issue",
          nativeIssueId: distractorIssueIds[0]!,
          issueId: distractorIssueIds[0]!,
          status: "succeeded",
          invocationSource: "on_demand",
          startedAt: new Date("2026-03-03T23:30:00Z"),
          finishedAt: new Date("2026-03-04T00:30:00Z"),
          createdAt: new Date("2026-03-03T23:30:00Z"),
          updatedAt: new Date("2026-03-04T00:30:00Z"),
          contextSnapshot: largeContext,
        },
      ]);
      await tx.insert(activityLog).values([
        {
          companyId,
          actorType: "agent",
          actorId: agentId,
          action: "issue.updated",
          entityType: "issue",
          entityId: targetIssueId,
          agentId,
          runId: straddlingRunId,
          createdAt: new Date("2026-03-03T23:45:00Z"),
        },
        ...distractorRuns.slice(0, 80).map((run, idx) => ({
          companyId,
          actorType: "agent",
          actorId: agentId,
          action: "issue.updated",
          entityType: "issue",
          entityId: distractorIssueIds[idx % distractorIssueIds.length]!,
          agentId,
          runId: run.id,
          createdAt: new Date(Date.parse("2026-03-03T10:00:00Z") + idx * 10_000),
        })),
      ]);
      await tx.execute(sql`select pg_stat_force_next_flush()`);
    });

    await db.execute(sql`analyze heartbeat_runs`);
    await db.execute(sql`analyze activity_log`);
    await db.execute(sql`select pg_stat_force_next_flush()`);

    const toastSizeRows = await db.$client.unsafe(
      `select pg_relation_size(reltoastrelid)::bigint as toast_bytes from pg_class where oid = 'heartbeat_runs'::regclass`,
    );
    expect(Number(toastSizeRows[0]?.toast_bytes ?? 0)).toBeGreaterThan(0);

    let beforeToastBlocks = -1;
    let afterToastBlocks = -1;
    let result!: Awaited<ReturnType<ReturnType<typeof workTimelineService>["getTimeline"]>>;
    await db.transaction(async (tx) => {
      const readRunToastBlocks = async () => {
        const rows = await tx.execute<{ toast_blocks: number }>(sql`
          select (
            pg_stat_get_xact_blocks_fetched(reltoastrelid)
            + pg_stat_get_xact_blocks_hit(reltoastrelid)
          )::bigint as toast_blocks
          from pg_class where oid = 'heartbeat_runs'::regclass
        `);
        return Number(rows[0]?.toast_blocks ?? 0);
      };
      beforeToastBlocks = await readRunToastBlocks();
      result = await workTimelineService(tx as unknown as typeof db, { maxSourceRows: 5 }).getTimeline({
        companyId,
        from: new Date("2026-03-04T00:00:00Z"),
        to: new Date("2026-03-05T00:00:00Z"),
        limit: 1,
      });
      afterToastBlocks = await readRunToastBlocks();
    });

    console.log(
      `work-timeline truncation transaction TOAST blocks: before=${beforeToastBlocks} after=${afterToastBlocks} delta=${afterToastBlocks - beforeToastBlocks}`,
    );
    expect(afterToastBlocks - beforeToastBlocks).toBe(0);
    expect(new Set(result.spans.map((span) => span.runId))).toEqual(new Set([targetNativeRunId, straddlingRunId]));
  });
});
