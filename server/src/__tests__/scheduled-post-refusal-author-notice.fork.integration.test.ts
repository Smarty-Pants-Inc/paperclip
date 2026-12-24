// test-budget:allow-standalone-db: fork-only real-service test; refusal notice cases belong with the scheduled-post refusal suite
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  issues,
  scheduledBoardPosts,
} from "@paperclipai/db";
import {
  createSchedule,
  createScheduledBoardPostsWorker,
} from "../services/headless-events-schedules-interactions.js";
import { attentionRoutes } from "../routes/attention.js";
import { errorHandler } from "../middleware/index.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)(
  "a refused scheduled post tells its author once, privately",
  () => {
    let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
    let db: ReturnType<typeof createDb>;

    beforeAll(async () => {
      tempDb = await startEmbeddedPostgresTestDatabase("scheduled-post-refusal-author-");
      db = createDb(tempDb.connectionString);
    }, 60_000);

    afterAll(async () => {
      await db?.$client.end({ timeout: 1 });
      await tempDb?.cleanup();
    });

    const boardActor = (companyId: string, userId: string) => ({
      type: "board" as const,
      source: "session" as const,
      userId,
      companyIds: [companyId],
      isInstanceAdmin: false,
    });

    function forYouApp(companyId: string, userId: string) {
      const testApp = express();
      testApp.use(express.json());
      testApp.use((req, _res, next) => {
        (req as any).actor = boardActor(companyId, userId);
        next();
      });
      testApp.use("/api", attentionRoutes(db));
      testApp.use("/api", errorHandler);
      return testApp;
    }

    async function forYou(companyId: string, userId: string, view: "mine" | "all") {
      const response = await request(forYouApp(companyId, userId))
        .get(`/api/companies/${companyId}/attention?all=true&view=${view}`);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      return response.body as { receipts?: Array<Record<string, unknown>>; items: Array<Record<string, unknown>> };
    }

    async function seedCompany(prefix: string) {
      const companyId = randomUUID();
      const [company] = await db
        .insert(companies)
        .values({ id: companyId, name: `${prefix} Co`, issuePrefix: prefix })
        .returning();
      return { companyId, company: company! };
    }

    async function seedUser(companyId: string, label: string) {
      const userId = randomUUID();
      await db.insert(authUsers).values({
        id: userId,
        name: label,
        email: `${label}-${randomUUID()}@example.test`,
        createdAt: new Date(),
        updatedAt: new Date(),
      });
      await db.insert(companyMemberships).values({
        companyId,
        principalType: "user",
        principalId: userId,
        status: "active",
        membershipRole: "member",
      });
      return userId;
    }

    it("gives a person author exactly one private For you receipt and keeps company activity free of the target", async () => {
      const { companyId } = await seedCompany("PER");
      const authorId = await seedUser(companyId, "author");
      const otherId = await seedUser(companyId, "other-member");
      const issueId = randomUUID();
      const targetTitle = "Secret launch plan for the refusal test";
      await db.insert(issues).values({
        id: issueId,
        companyId,
        title: targetTitle,
        description: "A task the author will lose access to.",
        status: "todo",
        priority: "medium",
        issueNumber: 1,
        identifier: `PER-1`,
        createdByUserId: otherId,
        originKind: "manual",
        originFingerprint: `fp-${issueId}`,
      });

      const schedule = await createSchedule(
        db,
        companyId,
        {
          companyId,
          companyName: "PER Co",
          companyPrefix: "PER",
          agentIdentityPolicy: "open_local_profiles",
          principalType: "user",
          userId: authorId,
          agentId: null,
          agentName: null,
          agentRole: null,
          actorProfile: null,
          scopes: null,
          keyId: null,
          keyScope: null,
          isInstanceAdmin: false,
          responsibleUserId: null,
        },
        { target: issueId, message: "A scheduled post", every: "1h", in: "1h" },
      );
      expect(schedule.status).toBe("scheduled");

      // The author loses read access to the task.
      await db.update(issues).set({ visibility: "private", privacyRootIssueId: issueId }).where(eq(issues.id, issueId));

      const tick = async () => {
        await db
          .update(scheduledBoardPosts)
          .set({ nextRunAt: new Date(Date.now() - 5_000) })
          .where(eq(scheduledBoardPosts.id, schedule.id));
        await createScheduledBoardPostsWorker(db, {
          onWakeAssignee: async () => undefined,
        }).runDueScheduledPosts();
      };

      await tick();

      const authorFeed = await forYou(companyId, authorId, "mine");
      expect(authorFeed.receipts, "the author sees one private receipt").toHaveLength(1);
      expect(authorFeed.receipts![0]).toMatchObject({
        outcome: "schedule_refused",
        sourceKind: "scheduled_post",
        sourceId: schedule.id,
        issue: null,
        title: null,
        text: "Your scheduled post was not sent: you no longer have access to where it was going. Its schedule has ended.",
      });
      expect(JSON.stringify(authorFeed.receipts![0])).not.toContain(issueId);
      expect(JSON.stringify(authorFeed.receipts![0])).not.toContain(targetTitle);

      const otherFeed = await forYou(companyId, otherId, "mine");
      expect(otherFeed.receipts ?? [], "another member sees no receipt").toHaveLength(0);

      const allFeed = await forYou(companyId, authorId, "all");
      expect(allFeed.receipts ?? [], "the Everyone view never shows receipts").toHaveLength(0);

      const refusalRows = await db
        .select({ details: activityLog.details })
        .from(activityLog)
        .where(
          and(
            eq(activityLog.entityId, schedule.id),
            eq(activityLog.action, "schedule.occurrence_refused"),
          ),
        );
      expect(refusalRows, "one refusal row").toHaveLength(1);
      const details = refusalRows[0]!.details as Record<string, unknown>;
      expect(details.reason).toBe("author_access_lost");
      expect(details.handledForUserId).toBe(authorId);
      const detailsJson = JSON.stringify(details);
      expect(detailsJson, "no target id in company activity").not.toContain(issueId);
      expect(detailsJson, "no target title in company activity").not.toContain(targetTitle);
      expect(detailsJson, "no target owner in company activity").not.toContain(otherId);

      const [series] = await db
        .select()
        .from(scheduledBoardPosts)
        .where(eq(scheduledBoardPosts.id, schedule.id));
      expect(series?.status, "the series is cancelled at its first refusal").toBe("cancelled");

      // A retried tick adds nothing: still one receipt and one refusal row.
      await tick();
      const afterRetry = await forYou(companyId, authorId, "mine");
      expect(afterRetry.receipts, "a retry tells the author no second time").toHaveLength(1);
      const refusalRowsAfterRetry = await db
        .select({ details: activityLog.details })
        .from(activityLog)
        .where(
          and(
            eq(activityLog.entityId, schedule.id),
            eq(activityLog.action, "schedule.occurrence_refused"),
          ),
        );
      expect(refusalRowsAfterRetry, "a retry writes no second refusal").toHaveLength(1);
    });

    it("gives an agent author exactly one generic wake and never names the target", async () => {
      const { companyId } = await seedCompany("AGT");
      const ownerId = await seedUser(companyId, "owner");
      const authorAgentId = randomUUID();
      const otherAgentId = randomUUID();
      await db.insert(agents).values([
        {
          id: authorAgentId,
          companyId,
          name: "Scheduled author",
          role: "general",
          status: "idle",
          adapterType: "paperclip_runner",
          adapterConfig: { provider: "codex" },
        },
        {
          id: otherAgentId,
          companyId,
          name: "Other agent",
          role: "general",
          status: "idle",
          adapterType: "paperclip_runner",
          adapterConfig: { provider: "codex" },
        },
      ]);
      const issueId = randomUUID();
      const targetTitle = "Private task the agent cannot read after scheduling";
      await db.insert(issues).values({
        id: issueId,
        companyId,
        title: targetTitle,
        description: "A task the agent will lose access to.",
        status: "todo",
        priority: "medium",
        issueNumber: 1,
        identifier: "AGT-1",
        createdByUserId: ownerId,
        assigneeAgentId: authorAgentId,
        conversationAgentId: authorAgentId,
        conversationUserId: ownerId,
        conversationState: "active",
        originKind: "manual",
        originFingerprint: `fp-${issueId}`,
      });

      const schedule = await createSchedule(
        db,
        companyId,
        {
          companyId,
          companyName: "AGT Co",
          companyPrefix: "AGT",
          agentIdentityPolicy: "open_local_profiles",
          principalType: "agent",
          userId: null,
          agentId: authorAgentId,
          agentName: "Scheduled author",
          agentRole: "general",
          actorProfile: null,
          scopes: null,
          keyId: null,
          keyScope: null,
          isInstanceAdmin: false,
          responsibleUserId: null,
        },
        { target: issueId, message: "A scheduled agent post", every: "1h", in: "1h" },
      );
      expect(schedule.status).toBe("scheduled");

      // The author agent loses read access to the task (but stays an active agent).
      await db
        .update(issues)
        .set({
          visibility: "private",
          privacyRootIssueId: issueId,
          assigneeAgentId: otherAgentId,
          conversationAgentId: otherAgentId,
          conversationUserId: ownerId,
        })
        .where(eq(issues.id, issueId));

      const authorWakes: Array<{
        agentId: string;
        scheduleId: string;
        reason: string;
        idempotencyKey: string;
        paperclipAgentMessage: { text: string };
      }> = [];
      const tick = async () => {
        await db
          .update(scheduledBoardPosts)
          .set({ nextRunAt: new Date(Date.now() - 5_000) })
          .where(eq(scheduledBoardPosts.id, schedule.id));
        await createScheduledBoardPostsWorker(db, {
          onWakeAssignee: async () => undefined,
          onWakeAuthor: async (wake) => {
            authorWakes.push(wake as never);
          },
        }).runDueScheduledPosts();
      };

      await tick();

      expect(authorWakes, "the agent author gets exactly one wake").toHaveLength(1);
      const wake = authorWakes[0]!;
      expect(wake.agentId).toBe(authorAgentId);
      expect(wake.scheduleId).toBe(schedule.id);
      expect(wake.reason).toBe("author_access_lost");
      expect(wake.idempotencyKey).toBe(`schedule:${schedule.id}:refused`);
      expect(wake.paperclipAgentMessage.text).toContain(schedule.id);
      expect(wake.paperclipAgentMessage.text).toContain("author_access_lost");
      const wakeJson = JSON.stringify(wake);
      expect(wakeJson, "no target id in the wake").not.toContain(issueId);
      expect(wakeJson, "no target title in the wake").not.toContain(targetTitle);
      expect(wakeJson, "no target owner in the wake").not.toContain(ownerId);

      const refusalRows = await db
        .select({ details: activityLog.details })
        .from(activityLog)
        .where(
          and(
            eq(activityLog.entityId, schedule.id),
            eq(activityLog.action, "schedule.occurrence_refused"),
          ),
        );
      expect(refusalRows).toHaveLength(1);
      expect(refusalRows[0]!.details).toEqual({ reason: "author_access_lost" });
      const detailsJson = JSON.stringify(refusalRows[0]!.details);
      expect(detailsJson).not.toContain(issueId);
      expect(detailsJson).not.toContain(targetTitle);
      expect(detailsJson).not.toContain(ownerId);

      // A retried tick never tells the agent twice.
      await tick();
      expect(authorWakes, "the wake is not repeated on retry").toHaveLength(1);
      const refusalRowsAfterRetry = await db
        .select({ details: activityLog.details })
        .from(activityLog)
        .where(
          and(
            eq(activityLog.entityId, schedule.id),
            eq(activityLog.action, "schedule.occurrence_refused"),
          ),
        );
      expect(refusalRowsAfterRetry).toHaveLength(1);
    });
  },
);
