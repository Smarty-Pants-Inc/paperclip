// test-budget:allow-standalone-db: fork-only real-service test; the owning schedule suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  companies,
  createDb,
  issueComments,
  issues,
  scheduledBoardPosts,
} from "@paperclipai/db";
import {
  createSchedule,
  createScheduledBoardPostsWorker,
} from "../services/headless-events-schedules-interactions.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)(
  "a recurring scheduled post refused for lost author access",
  () => {
    let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
    let db: ReturnType<typeof createDb>;

    beforeAll(async () => {
      tempDb = await startEmbeddedPostgresTestDatabase("scheduled-post-first-refusal-");
      db = createDb(tempDb.connectionString);
    }, 60_000);

    afterAll(async () => {
      await db?.$client.end({ timeout: 1 });
      await tempDb?.cleanup();
    });

    it("cancels the series at its first refusal with one reason-code activity row", async () => {
      const companyId = randomUUID();
      const agentId = randomUUID();
      const ownerId = `owner-${randomUUID()}`;
      const chatId = randomUUID();
      const [company] = await db
        .insert(companies)
        .values({ id: companyId, name: "Scheduled post test", issuePrefix: `S${companyId.slice(0, 6)}` })
        .returning();
      await db.insert(agents).values({
        id: agentId,
        companyId,
        name: "Scheduler agent",
        role: "general",
        status: "idle",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
      });
      await db.insert(issues).values({
        id: chatId,
        companyId,
        title: "Scheduler's chat",
        description: "A chat the agent schedules a recurring reminder into.",
        status: "todo",
        issueNumber: 1,
        identifier: `${company!.issuePrefix}-1`,
        assigneeAgentId: agentId,
        conversationAgentId: agentId,
        conversationUserId: ownerId,
        conversationState: "active",
      });

      const schedule = await createSchedule(
        db,
        companyId,
        {
          companyId,
          companyName: company!.name,
          companyPrefix: company!.issuePrefix,
          agentIdentityPolicy: "open_local_profiles",
          principalType: "agent",
          userId: null,
          agentId,
          agentName: "Scheduler agent",
          agentRole: "general",
          actorProfile: null,
          scopes: null,
          keyId: null,
          keyScope: null,
          isInstanceAdmin: false,
          responsibleUserId: null,
        },
        { target: chatId, message: "Recurring update", every: "1h", in: "1h" },
      );
      expect(schedule.status).toBe("scheduled");

      // The author loses access: the agent is terminated after scheduling.
      await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, agentId));

      // Run delivery due-processing for two occurrences.
      for (let occurrence = 1; occurrence <= 2; occurrence += 1) {
        await db
          .update(scheduledBoardPosts)
          .set({ nextRunAt: new Date(Date.now() - 5_000) })
          .where(eq(scheduledBoardPosts.id, schedule.id));
        await createScheduledBoardPostsWorker(db, {
          onWakeAssignee: async () => undefined,
        }).runDueScheduledPosts();
      }

      const refusals = await db
        .select({ details: activityLog.details })
        .from(activityLog)
        .where(
          and(
            eq(activityLog.entityId, schedule.id),
            eq(activityLog.action, "schedule.occurrence_refused"),
          ),
        );
      expect.soft(refusals.map((row) => row.details), "one refusal, reason code only").toEqual([
        { reason: "author_access_lost" },
      ]);

      const [series] = await db
        .select()
        .from(scheduledBoardPosts)
        .where(eq(scheduledBoardPosts.id, schedule.id));
      expect.soft(series?.status, "the series is cancelled at its first refusal").toBe("cancelled");

      const delivered = await db
        .select({ id: issueComments.id })
        .from(issueComments)
        .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, "Recurring update")));
      expect.soft(delivered, "nothing was delivered").toHaveLength(0);
    });
  },
);
