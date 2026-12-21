import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { z } from "zod";
import {
  authUsers,
  companies,
  companyMemberships,
  createDb,
  issueThreadInteractions,
  issues,
} from "@paperclipai/db";
import { askUserQuestionsPayloadSchema } from "@paperclipai/shared";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The previous build's read validator accepted a question's customAnswer only
// as { enabled: true }. A stored { enabled: false } makes GET /interactions
// answer 400 after a rollback, so the chat cannot open.
const previousBuildCustomAnswerSchema = z
  .object({
    enabled: z.literal(true),
    label: z.string().max(1000).optional(),
    placeholder: z.string().max(1000).optional(),
  })
  .optional();

function parsesUnderPreviousBuildCustomAnswerShape(payload: unknown): boolean {
  const parsed = askUserQuestionsPayloadSchema.safeParse(payload);
  if (!parsed.success) return false;
  return (parsed.data.questionSet?.questions ?? []).every((question) =>
    previousBuildCustomAnswerSchema.safeParse(question.customAnswer).success,
  );
}

describe("question cards store disabled custom answers safely for rollback", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("question-card-disabled-custom-answer-");
    db = createDb(temporary.connectionString);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID();
    const userId = randomUUID();
    const issueId = randomUUID();
    await db.insert(authUsers).values({
      id: userId,
      name: "Question tester",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Question cards",
      issuePrefix: `QC${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: userId,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalId: userId,
      principalType: "user",
      status: "active",
      membershipRole: "owner",
    });
    const [issue] = await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Choose the release channel",
      status: "in_progress",
      responsibleUserId: userId,
    }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId };
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    return { app, companyId, issueId, userId, issue };
  }

  function disabledCustomAnswerQuestionSet() {
    return {
      schema: "paperclip.question_set.v1",
      questions: [{
        id: "release_channel",
        prompt: "Which release channel?",
        required: true,
        answerMode: "single_select",
        options: [{ id: "stable", label: "Stable" }, { id: "beta", label: "Beta" }],
        customAnswer: { enabled: false, label: "Other channel", placeholder: "Type a channel" },
      }],
    };
  }

  function historicalOpenQuestionPayload() {
    const options = [{ id: "stable", label: "Stable" }, { id: "beta", label: "Beta" }];
    return {
      version: 1,
      questions: [{
        id: "release_channel",
        prompt: "Which release channel?",
        selectionMode: "single",
        required: true,
        options,
      }],
      questionSet: {
        schema: "paperclip.question_set.v1",
        questions: [{
          id: "release_channel",
          prompt: "Which release channel?",
          required: true,
          answerMode: "single_select",
          options,
        }],
      },
    };
  }

  async function storedPayload(interactionId: string) {
    const row = await db
      .select({ payload: issueThreadInteractions.payload })
      .from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, interactionId))
      .then((rows) => rows[0]);
    if (!row) throw new Error(`interaction ${interactionId} was not stored`);
    return row.payload;
  }

  it("drops a disabled customAnswer before storing on create and re-post", async () => {
    const f = await seed();
    const createCard = async () => request(f.app)
      .post(`/api/issues/${f.issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        title: "Release channel",
        continuationPolicy: "none",
        payload: { version: 1, questionSet: disabledCustomAnswerQuestionSet() },
      })
      .expect(201);

    for (const response of [await createCard(), await createCard()]) {
      const payload = await storedPayload(response.body.id);
      expect(askUserQuestionsPayloadSchema.safeParse(payload).success).toBe(true);
      expect(parsesUnderPreviousBuildCustomAnswerShape(payload)).toBe(true);
      const storedQuestion = (payload as {
        questionSet?: { questions?: Array<{ customAnswer?: { enabled?: boolean } }> };
      }).questionSet?.questions?.[0];
      expect(storedQuestion?.customAnswer).not.toEqual(expect.objectContaining({ enabled: false }));
    }
  });

  it("keeps a historical dual-form card open on review and accepts a written answer", async () => {
    const f = await seed();
    const [stored] = await db.insert(issueThreadInteractions).values({
      companyId: f.companyId,
      issueId: f.issueId,
      kind: "ask_user_questions",
      status: "pending",
      continuationPolicy: "none",
      payload: historicalOpenQuestionPayload(),
    }).returning();

    const listed = await request(f.app)
      .get(`/api/issues/${f.issueId}/interactions`)
      .expect(200);
    const card = listed.body.find((item: { id: string }) => item.id === stored.id);
    expect(card).toBeDefined();
    const question = card.payload.questions.find((item: { id: string }) => item.id === "release_channel");
    const canonical = card.payload.questionSet.questions.find((item: { id: string }) => item.id === "release_channel");
    expect(question.allowOther).toBe(true);
    expect(canonical.customAnswer).toEqual({ enabled: true });

    await request(f.app)
      .post(`/api/issues/${f.issueId}/interactions/${stored.id}/respond`)
      .send({ answers: [{ questionId: "release_channel", optionIds: [], otherText: "Canary channel" }] })
      .expect(200);
  });

  it("keeps the stored payload rollback-safe when the card is answered", async () => {
    const f = await seed();
    const created = await request(f.app)
      .post(`/api/issues/${f.issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        title: "Release channel",
        continuationPolicy: "none",
        payload: { version: 1, questionSet: disabledCustomAnswerQuestionSet() },
      })
      .expect(201);

    await request(f.app)
      .post(`/api/issues/${f.issueId}/interactions/${created.body.id}/respond`)
      .send({ answers: [{ questionId: "release_channel", optionIds: ["stable"] }] })
      .expect(200);

    const payload = await storedPayload(created.body.id);
    expect(askUserQuestionsPayloadSchema.safeParse(payload).success).toBe(true);
    expect(parsesUnderPreviousBuildCustomAnswerShape(payload)).toBe(true);
  });
});
