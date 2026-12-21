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
import { askUserQuestionsPayloadSchema as currentAskUserQuestionsPayloadSchema, type AskUserQuestionsPayload } from "@paperclipai/shared";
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

// Copied verbatim from the previous build's validators/text.ts and
// validators/issue.ts so the stored row is proved parseable after a rollback.
function maxStringLength(schema: z.ZodString, max: number) {
  return schema.max(max).refine((value) => value.length <= max, `Must be at most ${max} characters`);
}

export const askUserQuestionsQuestionOptionSchema = z.object({
  id: z.string().trim().min(1).max(160),
  label: z.string().trim().min(1).max(1000),
  description: z.string().trim().max(4000).nullable().optional(),
  freeText: z
    .boolean()
    .optional()
    .describe(
      "When true, selecting this option reveals an inline text field; the typed value is returned as the question's otherText. Use this for a real \"I'll describe it\" choice instead of authoring a dead option that does nothing. At most one free-text option per question.",
    ),
});

export const askUserQuestionsQuestionSchema = z.object({
  id: z.string().trim().min(1).max(160),
  prompt: z.string().trim().min(1).max(4000),
  helpText: z.string().trim().max(4000).nullable().optional(),
  selectionMode: z.enum(["single", "multi"]),
  required: z.boolean().optional(),
  allowOther: z.boolean().optional(),
  options: z.array(askUserQuestionsQuestionOptionSchema).min(1).max(129),
});

const paperclipQuestionOptionSchema = z.object({
  id: maxStringLength(z.string().min(1), 160),
  label: maxStringLength(z.string().min(1), 1000),
  description: maxStringLength(z.string(), 4000).optional(),
  recommended: z.boolean().optional(),
});

const paperclipQuestionSchema = z
  .object({
    id: maxStringLength(z.string().min(1), 160),
    header: maxStringLength(z.string(), 1000).optional(),
    prompt: maxStringLength(z.string().min(1), 4000),
    helpText: maxStringLength(z.string(), 4000).optional(),
    required: z.boolean(),
    answerMode: z.enum(["single_select", "multi_select", "text"]),
    initialText: z.string().refine(value => value.length <= 200000 && Array.from(value).length <= 100000, "initial text exceeds 100000 Unicode code points").optional(),
    options: z.array(paperclipQuestionOptionSchema).max(128).optional(),
    customAnswer: z
      .object({
        enabled: z.boolean(),
        label: maxStringLength(z.string(), 1000).optional(),
        placeholder: maxStringLength(z.string(), 1000).optional(),
      })
      .optional(),
    textValidation: z
      .object({
        minLength: z.number().int().min(0).max(100000).optional(),
        maxLength: z.number().int().min(0).max(100000).optional(),
        pattern: maxStringLength(z.string(), 1000).optional(),
        inputType: z.enum(["text", "number", "integer"]).optional(),
        minimum: z.number().finite().optional(),
        maximum: z.number().finite().optional(),
      })
      .optional(),
  })
  .superRefine((value, ctx) => {
    if (value.initialText !== undefined && value.answerMode !== "text") {
      ctx.addIssue({ code: z.ZodIssueCode.custom, message: "only text questions can define initial text", path: ["initialText"] });
    }
    if (
      value.answerMode === "text" &&
      value.options &&
      value.options.length > 0
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "text questions cannot define options",
        path: ["options"],
      });
    }
    if (
      value.answerMode !== "text" &&
      (!value.options || value.options.length === 0)
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "select questions require options",
        path: ["options"],
      });
    }
    if (value.answerMode === "text" && value.customAnswer) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "text questions cannot define customAnswer",
        path: ["customAnswer"],
      });
    }
    if (
      value.textValidation?.minLength !== undefined &&
      value.textValidation.maxLength !== undefined &&
      value.textValidation.minLength > value.textValidation.maxLength
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "minLength cannot exceed maxLength",
        path: ["textValidation"],
      });
    }
    if (
      value.textValidation?.minimum !== undefined &&
      value.textValidation.maximum !== undefined &&
      value.textValidation.minimum > value.textValidation.maximum
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "minimum cannot exceed maximum",
        path: ["textValidation"],
      });
    }
    if (value.textValidation?.pattern !== undefined) {
      try {
        new RegExp(value.textValidation.pattern);
      } catch {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "pattern must be a valid regular expression",
          path: ["textValidation", "pattern"],
        });
      }
    }
    const optionIds = value.options?.map((option) => option.id) ?? [];
    if (new Set(optionIds).size !== optionIds.length) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "option ids must be unique",
        path: ["options"],
      });
    }
  });

export const paperclipQuestionSetPayloadSchema = z
  .object({
    schema: z.literal("paperclip.question_set.v1"),
    title: maxStringLength(z.string(), 1000).optional(),
    description: maxStringLength(z.string(), 100_000).optional(),
    submitLabel: maxStringLength(z.string(), 200).optional(),
    questions: z.array(paperclipQuestionSchema).min(1).max(64),
  })
  .superRefine((value, ctx) => {
    const questionIds = value.questions.map((question) => question.id);
    if (new Set(questionIds).size !== questionIds.length) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "question ids must be unique",
        path: ["questions"],
      });
    }
  });

const askUserQuestionsPayloadFields = {
  version: z.literal(1),
  title: z.string().trim().max(240).nullable().optional(),
  submitLabel: z.string().trim().max(120).nullable().optional(),
  supersedeOnUserComment: z.boolean().optional(),
  questions: z.array(askUserQuestionsQuestionSchema).min(1).max(64),
  /** Exact canonical presentation retained for a recovered harness request. */
  questionSet: paperclipQuestionSetPayloadSchema.optional(),
  /** Stable correlation for draft handoff from a live runtime request. */
  runtimeRequestId: z.string().trim().min(1).max(255).nullable().optional(),
};

export const askUserQuestionsPayloadSchema = z
  .object(askUserQuestionsPayloadFields)
  .superRefine((value, ctx) => {
    const seenQuestionIds = new Set<string>();
    for (const [questionIndex, question] of value.questions.entries()) {
      if (seenQuestionIds.has(question.id)) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: "Question ids must be unique within one interaction",
          path: ["questions", questionIndex, "id"],
        });
      }
      seenQuestionIds.add(question.id);

      const seenOptionIds = new Set<string>();
      let freeTextOptionCount = 0;
      for (const [optionIndex, option] of question.options.entries()) {
        if (seenOptionIds.has(option.id)) {
          ctx.addIssue({
            code: z.ZodIssueCode.custom,
            message: "Option ids must be unique within one question",
            path: ["questions", questionIndex, "options", optionIndex, "id"],
          });
        }
        seenOptionIds.add(option.id);
        if (option.freeText) {
          freeTextOptionCount += 1;
          if (freeTextOptionCount > 1) {
            ctx.addIssue({
              code: z.ZodIssueCode.custom,
              message: "A question may declare at most one free-text option",
              path: [
                "questions",
                questionIndex,
                "options",
                optionIndex,
                "freeText",
              ],
            });
          }
        }
      }
    }
  });

function parsesUnderPreviousBuildShape(payload: unknown): boolean {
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

  function historicalOpenQuestionPayload(): AskUserQuestionsPayload {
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
      expect(currentAskUserQuestionsPayloadSchema.safeParse(payload).success).toBe(true);
      expect(parsesUnderPreviousBuildShape(payload)).toBe(true);
      const storedQuestion = (payload as {
        questionSet?: { questions?: Array<{ customAnswer?: { enabled?: boolean } }> };
      }).questionSet?.questions?.[0];
      expect(storedQuestion?.customAnswer).not.toEqual(expect.objectContaining({ enabled: false }));
      expect((payload as {
        disabledCustomAnswerStamp?: { stamp: string; questionIds: string[] };
      }).disabledCustomAnswerStamp).toEqual({
        stamp: "paperclip.ask_user_questions.v1.disabled-custom-answer",
        questionIds: ["release_channel"],
      });

      const listed = await request(f.app)
        .get(`/api/issues/${f.issueId}/interactions`)
        .expect(200);
      const card = listed.body.find((item: { id: string }) => item.id === response.body.id);
      expect(card.payload.questions[0].allowOther).toBe(false);
      expect(card.payload.questionSet.questions[0].customAnswer).toEqual({ enabled: false });
      expect(card.payload.disabledCustomAnswerStamp).toBeUndefined();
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
    expect(currentAskUserQuestionsPayloadSchema.safeParse(payload).success).toBe(true);
    expect(parsesUnderPreviousBuildShape(payload)).toBe(true);
  });
});
