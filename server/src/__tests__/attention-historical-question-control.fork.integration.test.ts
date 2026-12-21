import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { beforeAll, describe, expect, it } from "vitest";
import { createDb, issueComments, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import {
  createAttentionServiceHarness,
  describeAttentionEmbeddedPostgres,
} from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("attention feed: historical question control", () => {
  const h = createAttentionServiceHarness();
  let db!: ReturnType<typeof createDb>;
  beforeAll(() => { db = h.db; });

  function app(actor: Record<string, unknown>) {
    const testApp = express();
    testApp.use(express.json());
    testApp.use((req, _res, next) => {
      (req as any).actor = actor;
      next();
    });
    testApp.use("/api", attentionRoutes(db));
    testApp.use(errorHandler);
    return testApp;
  }

  it("keeps an unaddressed historical question and an older addressed card hidden after a later comment", async () => {
    const { companyId, workerId } = await h.seedCompany("AHC");
    const addressee = "addressee-user";
    const otherPerson = "other-commenter";
    const questionCreatedAt = new Date("2026-12-01T10:00:00.000Z");

    const unaddressedIssueId = await h.insertIssue({
      companyId,
      identifier: "AHC-1",
      title: "Unaddressed question",
      status: "in_progress",
      assigneeAgentId: workerId,
    });
    const unaddressedQuestionId = randomUUID();
    await db.insert(issueThreadInteractions).values({
      id: unaddressedQuestionId,
      companyId,
      issueId: unaddressedIssueId,
      kind: "ask_user_questions",
      status: "pending",
      title: "Which option?",
      createdByAgentId: workerId,
      addresseeUserId: null,
      requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only",
      payload: {
        version: 1,
        questions: [{
          id: "option",
          prompt: "Which option should we use?",
          options: [],
          selectionMode: "single",
          required: true,
          allowOther: true,
        }],
      },
      createdAt: questionCreatedAt,
      updatedAt: questionCreatedAt,
    });
    await db.insert(issueComments).values({
      companyId,
      issueId: unaddressedIssueId,
      authorUserId: otherPerson,
      authorType: "user",
      body: "Moving on with the other option.",
      createdAt: new Date(questionCreatedAt.getTime() + 60_000),
    });

    const olderIssueId = await h.insertIssue({
      companyId,
      identifier: "AHC-2",
      title: "Older addressed question",
      status: "in_progress",
      assigneeAgentId: workerId,
    });
    const olderQuestionId = randomUUID();
    await db.insert(issueThreadInteractions).values({
      id: olderQuestionId,
      companyId,
      issueId: olderIssueId,
      kind: "ask_user_questions",
      status: "pending",
      title: "Which shape?",
      createdByAgentId: workerId,
      addresseeUserId: addressee,
      requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only",
      payload: {
        version: 1,
        questions: [{
          id: "shape",
          prompt: "Which shape should we use?",
          options: [],
          selectionMode: "single",
          required: true,
          allowOther: true,
        }],
      },
      createdAt: questionCreatedAt,
      updatedAt: questionCreatedAt,
    });
    await db.insert(issueComments).values({
      companyId,
      issueId: olderIssueId,
      authorUserId: addressee,
      authorType: "user",
      body: "Use the square one.",
      createdAt: new Date(questionCreatedAt.getTime() + 60_000),
    });

    const actor = {
      type: "board",
      source: "session",
      userId: addressee,
      companyIds: [companyId],
    };
    const feed = await request(app(actor))
      .get(`/api/companies/${companyId}/attention?view=all&all=true`)
      .expect(200);
    const questionIds = feed.body.items
      .filter((item: { sourceKind: string; subject: { id: string } }) => item.sourceKind === "issue_thread_interaction")
      .map((item: { sourceKind: string; subject: { id: string } }) => item.subject.id);
    expect(questionIds).not.toContain(unaddressedQuestionId);
    expect(questionIds).not.toContain(olderQuestionId);
  });
});
