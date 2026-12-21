import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { issueComments, issueThreadInteractions, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { expirePendingInteractionsOnClosedIssues } from "../services/closed-issue-interaction-sweep.js";
import { issueService } from "../services/issues.js";
import {
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

describe("addressed question shared-rule regression", () => {
  const ctx = useEmbeddedPostgres("paperclip-addressed-question-shared-rules-", {
    resetEach: async (db) => {
      await db.transaction(async (tx) => {
        await tx.execute(sql`SET LOCAL client_min_messages = warning`);
        await tx.execute(sql`TRUNCATE TABLE companies CASCADE`);
      });
    },
  });

  const questionPayload = {
    version: 1 as const,
    questions: [{
      id: "option",
      prompt: "Which option should we use?",
      options: [{ id: "a", label: "A" }],
      selectionMode: "single" as const,
      required: true,
      allowOther: true,
    }],
  };
  const questionCreatedAt = new Date("2026-12-01T10:00:00.000Z");
  const commentCreatedAt = new Date(questionCreatedAt.getTime() + 60_000);

  async function seedAddressedQuestion(
    companyId: string,
    status: string,
    addresseeUserId: string,
  ) {
    const issueId = randomUUID();
    const questionId = randomUUID();
    await ctx.db.insert(issues).values({
      id: issueId,
      companyId,
      title: `Addressed question on ${status} task`,
      status,
      scope: "agent",
      originKind: "chat_channel",
      createdAt: new Date("2026-12-01T09:00:00.000Z"),
      updatedAt: new Date("2026-12-01T09:00:00.000Z"),
    });
    await ctx.db.insert(issueThreadInteractions).values({
      id: questionId,
      companyId,
      issueId,
      kind: "ask_user_questions",
      status: "pending",
      title: "Which option?",
      addresseeUserId,
      requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only",
      payload: questionPayload,
      createdAt: questionCreatedAt,
      updatedAt: questionCreatedAt,
    });
    await ctx.db.insert(issueComments).values({
      companyId,
      issueId,
      authorUserId: "another-human",
      authorType: "user",
      body: "Another person replied on the task.",
      createdAt: commentCreatedAt,
      updatedAt: commentCreatedAt,
    });
    return { issueId, questionId };
  }

  it("keeps the completed-task sweep and participation/unread rules at the shared base behaviour", async () => {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Addressed shared rules");

    const completed = await seedAddressedQuestion(companyId, "done", userId);
    const sweep = await expirePendingInteractionsOnClosedIssues(ctx.db);
    expect(sweep).toEqual({ issues: 0, expired: 0, failed: 0 });
    const [completedQuestion] = await ctx.db
      .select({
        status: issueThreadInteractions.status,
        result: issueThreadInteractions.result,
      })
      .from(issueThreadInteractions)
      .where(sql`${issueThreadInteractions.id} = ${completed.questionId}`);
    expect(completedQuestion).toEqual({ status: "pending", result: null });

    const open = await seedAddressedQuestion(companyId, "todo", userId);
    const app = routeApp(ctx.db, actor, issueRoutes);
    const path = `/api/companies/${companyId}/issues`;
    const unread = await request(app).get(`${path}?unreadForUserId=me`).expect(200);
    expect(unread.body.map((row: { id: string }) => row.id)).not.toContain(open.issueId);
    expect(await issueService(ctx.db).countUnreadTouchedByUser(companyId, userId)).toBe(0);
  });
});
